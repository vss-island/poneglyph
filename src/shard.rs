//! One shard's logic: a single writer that takes requests in order, with no locks and no threads.
//!
//! [`Shard::step`] handles a batch of inputs, writes their records with one sync, and only then
//! returns the replies and messages. Nothing leaves a shard before the records behind it are on
//! disk, which is the rule that the cross-shard protocol below depends on.
//!
//! # Cross-shard transfers
//!
//! The debit account's shard coordinates.
//!
//! 1. The coordinator checks the debit, logs a hold and sends `Prepare` to the credit shard.
//! 2. The credit shard checks the credit, logs a hold and votes yes, or logs nothing and votes no.
//! 3. The coordinator logs `Committed` or `Aborted`. This is the only decision, and it posts or
//!    releases the debit in the same record. The client gets its answer here.
//! 4. The credit shard receives `Resolve` and logs that it posted or released its hold.
//!
//! After a crash, a coordinator aborts every hold it had not decided. A credit shard asks the
//! coordinator about each hold it still has. The coordinator answers "posted" if its log says so
//! and "aborted" otherwise, so it never has to keep a list of aborted transfers.

use std::collections::{HashMap, HashSet};

use crate::log::{Log, LogError, LogIdentity};
use crate::record::{Attempt, Entry, Lsn, Record};
use crate::state::{Side, State};
use crate::storage::Storage;
use crate::types::{
    Account, AccountBalance, AccountId, LedgerCode, PostedTransfer, Receipt, Reject, ShardId,
    ShardSummary, Transfer, TransferId,
};

#[derive(Clone, Copy, Debug)]
pub(crate) enum Request {
    OpenAccount(Account),
    Transfer(Transfer),
    GetAccount(AccountId),
    GetTransfer(TransferId),
    Summary,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Response {
    AccountOpened(Result<(), Reject>),
    Transferred(Result<Receipt, Reject>),
    Account(Option<AccountBalance>),
    Transfer(Option<PostedTransfer>),
    Summary(ShardSummary),
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum PeerMessage {
    Prepare {
        hold: Lsn,
        transfer: Transfer,
        ledger: LedgerCode,
    },
    Vote {
        hold: Lsn,
        vote: Result<(), Reject>,
    },
    /// The coordinator's decision: the posting time, or `None` if it was aborted.
    Resolve {
        hold: Lsn,
        posted_at: Option<u64>,
    },
    /// Asks the coordinator for a decision that a crash may have hidden from this shard.
    Query {
        hold: Lsn,
        transfer: TransferId,
    },
}

/// `T` says where a reply goes. The shard only stores it and hands it back.
pub(crate) enum Input<T> {
    Client {
        reply_to: T,
        request: Request,
    },
    Peer {
        from: ShardId,
        /// The sender's clock.
        at: u64,
        message: PeerMessage,
    },
    /// Another shard stopped and won't answer until the ledger is reopened.
    PeerStopped(ShardId),
}

#[derive(Debug)]
pub(crate) enum Output<T> {
    Reply {
        to: T,
        response: Response,
    },
    Send {
        to: ShardId,
        at: u64,
        message: PeerMessage,
    },
}

pub(crate) struct Shard<S, T> {
    id: ShardId,
    shard_count: u16,
    log: Log<S>,
    state: State,
    /// Records of the current batch, already applied to `state` but not on disk yet.
    unwritten: Vec<Entry>,
    outputs: Vec<Output<T>>,
    /// Clients waiting for a decision, by the hold it is about.
    waiting: HashMap<Lsn, Vec<T>>,
    stopped_peers: HashSet<ShardId>,
    /// The highest timestamp this shard has used or received.
    clock: u64,
}

impl<S: Storage, T> Shard<S, T> {
    /// Rebuilds the shard from its log. Call [`Self::recover`] before anything else.
    pub fn open(storage: S, identity: &LogIdentity) -> Result<Self, LogError> {
        let mut state = State::new(identity.shard, identity.shard_count);
        let log = Log::open(storage, identity, |lsn, entry| state.apply(lsn, entry))?;
        Ok(Self {
            clock: log.last_at(),
            id: identity.shard,
            shard_count: identity.shard_count,
            log,
            state,
            unwritten: Vec::new(),
            outputs: Vec::new(),
            waiting: HashMap::new(),
            stopped_peers: HashSet::new(),
        })
    }

    /// Starts to finish what a crash interrupted. The outputs ask other shards for decisions.
    pub fn recover(&mut self) -> Result<Vec<Output<T>>, LogError> {
        for hold in self.state.debit_holds().into_keys() {
            self.write(Record::Aborted { hold });
        }
        for (attempt, transfer) in self.state.credit_holds() {
            self.send(
                attempt.coordinator,
                PeerMessage::Query {
                    hold: attempt.lsn,
                    transfer: transfer.id,
                },
            );
        }
        self.flush()
    }

    /// Handles a batch in order. `now` is the wall clock in nanoseconds.
    ///
    /// After an error the shard must be dropped, because `state` is ahead of the disk.
    pub fn step(
        &mut self,
        inputs: impl IntoIterator<Item = Input<T>>,
        now: u64,
    ) -> Result<Vec<Output<T>>, LogError> {
        self.clock = self.clock.max(now);
        for input in inputs {
            match input {
                Input::Client { reply_to, request } => self.on_request(reply_to, request),
                Input::Peer { from, at, message } => {
                    self.clock = self.clock.max(at);
                    self.on_message(from, message);
                }
                Input::PeerStopped(peer) => self.on_peer_stopped(peer),
            }
        }
        self.flush()
    }

    fn flush(&mut self) -> Result<Vec<Output<T>>, LogError> {
        self.log.append(&self.unwritten)?;
        self.unwritten.clear();
        Ok(std::mem::take(&mut self.outputs))
    }

    /// Applies a record and queues it for the next flush. Returns its position and timestamp.
    ///
    /// Timestamps never repeat or go back, even if the wall clock does.
    fn write(&mut self, record: Record) -> (Lsn, u64) {
        self.clock = self.clock.checked_add(1).expect("the clock ran out");
        let entry = Entry {
            at: self.clock,
            record,
        };
        let lsn = self.log.next_lsn() + self.unwritten.len() as u64;
        self.state
            .apply(lsn, &entry)
            .expect("a checked change always applies");
        self.unwritten.push(entry);
        (lsn, entry.at)
    }

    fn reply(&mut self, to: T, response: Response) {
        self.outputs.push(Output::Reply { to, response });
    }

    fn send(&mut self, to: ShardId, message: PeerMessage) {
        let at = self.clock;
        self.outputs.push(Output::Send { to, at, message });
    }

    fn on_request(&mut self, reply_to: T, request: Request) {
        let response = match request {
            Request::OpenAccount(account) => Response::AccountOpened(self.open_account(account)),
            Request::Transfer(transfer) => return self.on_transfer(reply_to, transfer),
            Request::GetAccount(id) => Response::Account(self.state.account(id).copied()),
            Request::GetTransfer(id) => {
                Response::Transfer(self.state.posted(id).map(PostedTransfer::from))
            }
            Request::Summary => Response::Summary(self.state.summary()),
        };
        self.reply(reply_to, response);
    }

    fn open_account(&mut self, account: Account) -> Result<(), Reject> {
        match self.state.account(account.id) {
            Some(existing) if existing.account == account => Ok(()),
            Some(_) => Err(Reject::AccountConflict(account.id)),
            None => {
                self.write(Record::AccountOpened { account });
                Ok(())
            }
        }
    }

    fn on_transfer(&mut self, reply_to: T, transfer: Transfer) {
        if let Some((hold, held)) = self.state.debit_hold_by_id(transfer.id)
            && *held == transfer
        {
            // A retry of a transfer that is still being decided gets the same answer.
            self.waiting.entry(hold).or_default().push(reply_to);
            return;
        }
        match self.start_transfer(transfer) {
            Ok(Started::Done(receipt)) => {
                self.reply(reply_to, Response::Transferred(Ok(receipt)));
            }
            Ok(Started::Held(hold)) => self.waiting.entry(hold).or_default().push(reply_to),
            Err(reject) => self.reply(reply_to, Response::Transferred(Err(reject))),
        }
    }

    fn start_transfer(&mut self, transfer: Transfer) -> Result<Started, Reject> {
        if let Some(posted) = self.state.posted(transfer.id) {
            return if posted.transfer == transfer {
                Ok(Started::Done(Receipt {
                    posted_at: posted.at,
                    duplicate: true,
                }))
            } else {
                Err(Reject::TransferConflict(transfer.id))
            };
        }
        if self.state.debit_hold_by_id(transfer.id).is_some()
            || self.state.credit_hold_by_id(transfer.id).is_some()
        {
            return Err(Reject::TransferConflict(transfer.id));
        }
        if transfer.amount == 0 {
            return Err(Reject::ZeroAmount);
        }
        if transfer.debit == transfer.credit {
            return Err(Reject::SameAccount);
        }
        let credit_shard = transfer.credit.shard(self.shard_count);
        if self.stopped_peers.contains(&credit_shard) {
            return Err(Reject::ShardUnavailable(credit_shard));
        }
        let ledger = self
            .state
            .check_side(transfer.debit, Side::Debit, transfer.amount)?;

        if credit_shard == self.id {
            let credit_ledger =
                self.state
                    .check_side(transfer.credit, Side::Credit, transfer.amount)?;
            if ledger != credit_ledger {
                return Err(Reject::LedgerMismatch);
            }
            let (_, posted_at) = self.write(Record::TransferPosted { transfer });
            return Ok(Started::Done(Receipt {
                posted_at,
                duplicate: false,
            }));
        }

        let (hold, _) = self.write(Record::DebitHeld { transfer });
        self.send(
            credit_shard,
            PeerMessage::Prepare {
                hold,
                transfer,
                ledger,
            },
        );
        Ok(Started::Held(hold))
    }

    fn on_message(&mut self, from: ShardId, message: PeerMessage) {
        match message {
            PeerMessage::Prepare {
                hold,
                transfer,
                ledger,
            } => {
                let attempt = Attempt {
                    coordinator: from,
                    lsn: hold,
                };
                let vote = self.hold_credit(attempt, transfer, ledger);
                self.send(from, PeerMessage::Vote { hold, vote });
            }
            PeerMessage::Vote { hold, vote } => self.decide(hold, vote),
            PeerMessage::Resolve { hold, posted_at } => {
                let attempt = Attempt {
                    coordinator: from,
                    lsn: hold,
                };
                if self.state.credit_hold(attempt).is_some() {
                    self.write(match posted_at {
                        Some(posted_at) => Record::CreditPosted { attempt, posted_at },
                        None => Record::CreditReleased { attempt },
                    });
                }
            }
            PeerMessage::Query { hold, transfer } => {
                if self.state.debit_hold(hold).is_some() {
                    return; // Not decided yet. `decide` sends the outcome when it is known.
                }
                let attempt = Attempt {
                    coordinator: self.id,
                    lsn: hold,
                };
                let posted_at = self
                    .state
                    .posted(transfer)
                    .filter(|p| p.attempt == Some(attempt))
                    .map(|p| p.at);
                self.send(from, PeerMessage::Resolve { hold, posted_at });
            }
        }
    }

    fn hold_credit(
        &mut self,
        attempt: Attempt,
        transfer: Transfer,
        ledger: LedgerCode,
    ) -> Result<(), Reject> {
        if self.state.credit_hold(attempt).is_some() {
            return Ok(());
        }
        // A coordinator only starts another attempt after it has aborted the one before. So an older
        // hold is over, even if the message that says so is still on its way.
        if let Some(held) = self.state.credit_hold_by_id(transfer.id)
            && held.coordinator == attempt.coordinator
            && held.lsn < attempt.lsn
        {
            self.write(Record::CreditReleased { attempt: held });
        }
        // The coordinator only knows the ids it has seen itself, so check this shard's as well.
        let conflict = self.state.posted(transfer.id).is_some()
            || self.state.debit_hold_by_id(transfer.id).is_some()
            || self.state.credit_hold_by_id(transfer.id).is_some();
        if conflict {
            return Err(Reject::TransferConflict(transfer.id));
        }
        let credit_ledger =
            self.state
                .check_side(transfer.credit, Side::Credit, transfer.amount)?;
        if ledger != credit_ledger {
            return Err(Reject::LedgerMismatch);
        }
        self.write(Record::CreditHeld { attempt, transfer });
        Ok(())
    }

    fn decide(&mut self, hold: Lsn, vote: Result<(), Reject>) {
        let Some(transfer) = self.state.debit_hold(hold).copied() else {
            return; // Already decided.
        };
        let result = vote.map(|()| {
            let (_, posted_at) = self.write(Record::Committed { hold });
            Receipt {
                posted_at,
                duplicate: false,
            }
        });
        if result.is_err() {
            self.write(Record::Aborted { hold });
        }
        // A shard that voted no has nothing to release, but one that asked is waiting for this.
        self.send(
            transfer.credit.shard(self.shard_count),
            PeerMessage::Resolve {
                hold,
                posted_at: result.ok().map(|r| r.posted_at),
            },
        );
        for (i, to) in self.waiting.remove(&hold).into_iter().flatten().enumerate() {
            let result = result.map(|r| Receipt {
                duplicate: i > 0,
                ..r
            });
            self.reply(to, Response::Transferred(result));
        }
    }

    /// Calls off undecided transfers with a shard that can't vote any more. If that shard had
    /// already logged a hold, it learns about the abort when it asks after a restart.
    fn on_peer_stopped(&mut self, peer: ShardId) {
        self.stopped_peers.insert(peer);
        for (hold, transfer) in self.state.debit_holds() {
            if transfer.credit.shard(self.shard_count) == peer {
                self.decide(hold, Err(Reject::ShardUnavailable(peer)));
            }
        }
    }

    #[cfg(test)]
    pub fn state(&self) -> &State {
        &self.state
    }
}

/// Finishes everything a crash interrupted, for shards that are all in this process. On failure,
/// also returns the position of the shard that failed.
pub(crate) fn recover_all<S: Storage, T>(
    shards: &mut [Shard<S, T>],
) -> Result<(), (usize, LogError)> {
    let mut inboxes: Vec<Vec<Input<T>>> = shards.iter().map(|_| Vec::new()).collect();
    for (i, shard) in shards.iter_mut().enumerate() {
        let outputs = shard.recover().map_err(|e| (i, e))?;
        post_messages(shard.id, outputs, &mut inboxes);
    }
    // Each shard handles all its messages with one sync per round.
    while inboxes.iter().any(|inbox| !inbox.is_empty()) {
        for (i, shard) in shards.iter_mut().enumerate() {
            let inputs = std::mem::take(&mut inboxes[i]);
            let outputs = shard.step(inputs, 0).map_err(|e| (i, e))?;
            post_messages(shard.id, outputs, &mut inboxes);
        }
    }
    Ok(())
}

fn post_messages<T>(from: ShardId, outputs: Vec<Output<T>>, inboxes: &mut [Vec<Input<T>>]) {
    for output in outputs {
        // No client has asked for anything during recovery, so there are no replies.
        if let Output::Send { to, at, message } = output {
            inboxes[to.0 as usize].push(Input::Peer { from, at, message });
        }
    }
}

enum Started {
    Done(Receipt),
    Held(Lsn),
}
