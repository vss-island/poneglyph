//! One shard's logic: a single writer that takes requests in order, with no locks and no threads.
//!
//! [`Shard::handle`] handles a batch of inputs and writes their records with one sync. Only then does
//! [`Shard::confirm`] return the replies and messages. Nothing leaves a shard before the records behind
//! it are on disk, which is the rule that the protocol below depends on.
//!
//! There are two steps because a shard can have copies one day. Then its records also have to be on
//! other machines before anything leaves it. Until that is certain, they can still be taken back: the
//! shard is dropped, the log is cut, and all is as if the batch had never arrived. [`Shard::recover`]
//! and [`Shard::remind`] have to be confirmed in the same way.
//!
//! # Transactions across shards
//!
//! A write has a part on the shard of every account it changes, and on the shard of its own id. That
//! last one knows whether the id is taken, so ids are unique in the whole database. The shard of the
//! first write's id coordinates.
//!
//! 1. The coordinator checks its part, holds it in memory and sends every other shard its part.
//! 2. Each participant checks its part, logs a hold and votes yes, or logs nothing and votes no.
//! 3. If all votes are yes, the coordinator logs `Decided`, which also makes its own part. That is
//!    the only decision. Otherwise it forgets its hold. The client gets its answer here.
//! 4. Each participant receives `Resolve` and logs that it made or released its part.
//!
//! So a client waits for two disk syncs in a row, one in step 2 and one in step 3.
//!
//! If a shard finds that a write was already made, the coordinator starts again without that write.
//!
//! Two undecided transactions can want the same id, for example when a client sends one twice. A
//! coordinator waits for the other transaction before it holds anything. A participant makes a
//! later attempt wait for an earlier one. It refuses the opposite, and that coordinator then lets
//! go of its holds and starts again as the later one. So nobody waits in a circle. When a hold ends,
//! the parts of other shards that wait for it go before new transactions, so that starting again
//! comes to an end too.
//!
//! Across several shards it may not. Transactions with the same ids and different coordinators can
//! send each other back again and again, if their messages keep arriving in the same order. So one
//! rests after every [`MAX_TRIES`] times that it was sent back. It holds nothing meanwhile, so
//! the others can finish. Each rest has another length, and they get longer.
//!
//! After a crash, a coordinator has forgotten every attempt it had not decided, so those are aborted. A
//! participant asks the coordinator about each hold it still has, and hears "aborted" unless the log
//! says otherwise.
//!
//! That is only right if the coordinator never gives a new attempt the number of a forgotten one. A
//! participant that still holds a part of the old attempt would hear about the new one. So the
//! coordinator logs [`Record::Attempts`] before any message can leave with a number that the last such
//! record doesn't cover. After a restart it starts behind all numbers that this covers.
//!
//! # Lost messages
//!
//! Messages can get lost, arrive twice or overtake each other, and shards can restart one by one.
//! [`Shard::remind`] is called now and then. It sends `Prepare` again to shards that have not voted,
//! and asks again about holds of other shards. Repeats do no harm:
//!
//! - A participant that already holds its part votes yes again.
//! - A `Prepare` that arrives after its attempt has ended makes a new hold only if the attempt was
//!   aborted, because otherwise its writes are there already. The participant then asks about it
//!   like about any other. A row that the attempt made can be gone again, though. So an attempt to
//!   make a row must have started after the last deletion of a row with that key. If it hasn't, it
//!   has to start again, which does nothing if it has ended.
//! - Only the coordinator's log says what the outcome is, and it never changes.
//!
//! # Refusals
//!
//! A client can see money arrive before the account's shard has heard that the transfer was
//! committed. So a write that the shard would refuse for lack of money, or because the account
//! doesn't exist, first waits for the holds of other shards on that account. Only those that were
//! there when the transaction first reached the shard can matter. A coordinator remembers when that
//! was. A participant waits for holds of earlier attempts. If there are later ones, it sends a new
//! transaction back to start again, which puts it after them. It does so only once, so that new
//! holds can't delay an answer forever.
//!
//! # Reads
//!
//! A client can have its answer before a participant has heard the decision. So a read first waits
//! for the holds of other shards that were there when it arrived. That way it sees every transaction
//! that was confirmed before it was sent.
//!
//! A read of several shards has to see the same transactions on all of them. It first asks each one
//! for its clock and takes the highest, so everything that was confirmed before has an earlier time.
//! Then each shard answers as of that time. It moves its own clock there, so that it posts nothing
//! before it any more, and waits for the holds that it had already. [`Record::Ceiling`] keeps that
//! promise over a restart.
//!
//! A read of many rows would hold up everything else, so it pauses after a while and goes on later.
//! What it has not seen yet can change in between, but not what was there at its time: transfers and
//! their order stay as they are, and the state remembers what the last changes of rows replaced.
//!
//! # Backups
//!
//! Every message has the sender's clock, and the receiver moves past it before it writes anything. So
//! if one record is the reason for another, on any shard, it has an earlier timestamp. If all logs are
//! cut at the same time, each of them has the reasons for everything that is in the others. That is
//! what the shards could also have found on their disks after a crash, with all messages lost, and
//! [`Shard::recover`] finishes it. `src/backup.rs` makes use of that, and [`Input::End`] is for it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::log::{Log, LogIdentity, LogPosition, MAX_PAYLOAD};
use crate::pace::Pace;
use crate::record::{Attempt, Entry, Key, Lsn, Record};
use crate::state::{Checked, Hold, Problem, State};
use crate::storage::{Directory, Storage, StorageError};
use crate::types::{
    AccountId, CommitReceipt, Duplicate, LedgerCode, Reject, RowKey, ShardId, Transaction,
    TransferId, Write,
};

/// The most bytes that the writes of one transaction can take. A shard's part must fit in one
/// record, next to a list of up to 65,534 participants.
pub(crate) const MAX_TRANSACTION: usize = MAX_PAYLOAD / 4 * 3;

/// How far ahead of the wall clock the time of a read of the past can be, in nanoseconds. Another
/// shard may have posted something at that time. Anything later counts as the future.
const MAX_CLOCK_DIFFERENCE: u64 = 60 * 1_000_000_000;

/// How far ahead of a read a [`Record::Ceiling`] is, in nanoseconds. So a shard with many reads and
/// no writes makes only one per second. After a restart its clock can be ahead by this much.
const CEILING_MARGIN: u64 = 1_000_000_000;

/// How many attempts one [`Record::Attempts`] covers. A restart skips the rest of them, and there are
/// enough numbers for that.
const ATTEMPTS_AT_ONCE: u64 = if cfg!(test) { 8 } else { 1 << 20 };

/// How often a transaction can be sent back before it rests until a later [`Shard::remind`].
const MAX_TRIES: u32 = 8;

/// How long a read runs before others get their turn. So this is about how long a large query can
/// hold up a transfer on each shard that this touches.
pub(crate) const READING_TIME: Duration = Duration::from_micros(250);

pub(crate) type CommitResult = Result<CommitReceipt, Reject>;

/// A shard's part of a transaction: writes with their index in the whole.
type Part = Vec<(usize, Write)>;

/// Yes if there are no duplicates. Otherwise why the shard can't hold its part.
type Vote = Result<Checked, No>;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) enum No {
    Rejected(usize, Reject),
    /// Something later than this attempt is in its way, so it must start again.
    StartAgain,
}

/// What a coordinator asks another shard to hold.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Prepared {
    /// When the coordinator started the attempt, by its clock.
    prepared_at: u64,
    /// The shard has not voted on this transaction before, in this attempt or an earlier one.
    is_first: bool,
    part: Part,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum PeerMessage {
    Prepare {
        hold: u64,
        prepared: Prepared,
    },
    Vote {
        hold: u64,
        vote: Vote,
    },
    /// The coordinator's decision: the posting time, or `None` if it was aborted.
    Resolve {
        hold: u64,
        posted_at: Option<u64>,
    },
    /// Asks the coordinator for a decision that a crash may have hidden from this shard.
    Query {
        hold: u64,
    },
}

/// What a read looks at, which decides the holds it waits for.
#[derive(Clone, Debug)]
pub(crate) enum Scope {
    Account(AccountId),
    /// An account as it was at a time.
    Past(AccountId, u64),
    Transfer(TransferId),
    Row(RowKey),
    /// Everything on the shard.
    All,
    /// Everything as it was at a time. It must be one that a clock has reached: that of a shard, from
    /// [`Input::Clock`], or that of a machine.
    Snapshot(u64),
    /// An account as it was at such a time.
    AccountSnapshot(AccountId, u64),
    /// The shard as it is right now, including unfinished holds. Waits for nothing.
    Unsettled,
}

/// Looks at a shard's state. Gets an error if it had to wait for a shard that has stopped.
///
/// If it takes longer than its [`Pace`], it returns the rest of its work, which goes on after some
/// requests of others. The state is a later one then, so it must only look at what doesn't change
/// any more, which is everything up to the time of a [`Scope::Snapshot`].
pub(crate) type ReadFn = Box<dyn FnOnce(Result<&State, ShardId>, &Pace) -> Option<Rest> + Send>;

/// What is left of a read that has paused.
pub(crate) struct Rest(pub ReadFn);

/// Gets the end of a shard's log.
pub(crate) type TellEnd = Box<dyn FnOnce(LogPosition) + Send>;

/// Gets the time of a shard.
pub(crate) type TellTime = Box<dyn FnOnce(u64) + Send>;

/// `T` says where a reply goes. The shard only stores it and hands it back.
pub(crate) enum Input<T> {
    /// Must be sent to [`Transaction::coordinator`].
    Commit {
        reply_to: T,
        transaction: Transaction,
    },
    Read {
        scope: Scope,
        run: ReadFn,
    },
    /// Asks for the time of this shard. Whatever was confirmed before is not later.
    Clock(TellTime),
    /// Asks where the log ends once it has every record up to this time. All later records get later
    /// timestamps, also after a restart. The time must be one that the clock of a shard has reached.
    End {
        at: u64,
        tell: TellEnd,
    },
    Peer {
        from: ShardId,
        /// The sender's clock.
        at: u64,
        message: PeerMessage,
    },
    /// Another shard stopped and won't answer until [`Input::PeerStarted`].
    PeerStopped(ShardId),
    /// A shard that had stopped is back.
    PeerStarted(ShardId),
}

#[derive(Debug)]
pub(crate) enum Output<T> {
    Reply {
        to: T,
        result: CommitResult,
    },
    Send {
        to: ShardId,
        at: u64,
        message: PeerMessage,
    },
}

impl Transaction {
    /// Retries go to the same shard as the original, so it can recognise them.
    pub(crate) fn coordinator(&self, shard_count: u16) -> ShardId {
        let first = self.writes.first();
        first.map_or(ShardId(0), |w| w.key().shard(shard_count))
    }
}

pub(crate) struct Shard<S, T> {
    id: ShardId,
    shard_count: u16,
    log: Log<S>,
    state: State,
    /// Records of the current batch, already applied to `state` but not on disk yet.
    unwritten: Vec<Entry>,
    outputs: Vec<Output<T>>,
    /// Transactions that this shard coordinates and has not decided, by the number of their attempt.
    pending: HashMap<u64, Pending<T>>,
    /// Transactions that were sent back too often, with the calls of [`Shard::remind`] until they
    /// start again.
    resting: Vec<(u64, Pending<T>)>,
    /// The number of the next attempt that this shard coordinates.
    next_attempt: u64,
    /// Whether the last batch still waits for [`Shard::confirm`].
    is_unconfirmed: bool,
    /// Reads that run once the batch is confirmed, because they may see its records.
    ready: Vec<ReadFn>,
    /// Reads that fail once the batch is confirmed, because they need a shard that has stopped.
    failed: Vec<(ReadFn, ShardId)>,
    /// Reads that have paused. They take turns.
    paused: VecDeque<Rest>,
    /// How long a read may take before it has to pause for the first time.
    first_pace: fn() -> Pace,
    /// Who wants to know the time, or where the log ends, once the batch is confirmed.
    times: Vec<(TellTime, u64)>,
    ends: Vec<TellEnd>,
    /// What waits for each hold to end.
    waiting: BTreeMap<Attempt, Vec<Waiter<T>>>,
    /// Reads that wait, with the number of holds left.
    waiting_reads: HashMap<u64, (usize, ReadFn)>,
    next_read: u64,
    /// Parts of other shards' attempts that wait.
    waiting_parts: BTreeMap<Attempt, Prepared>,
    /// Attempts that were waiting for a message at the last [`Shard::remind`].
    overdue: BTreeSet<Attempt>,
    stopped_peers: HashSet<ShardId>,
    /// The highest timestamp this shard has used or received.
    clock: u64,
}

enum Waiter<T> {
    /// A key of `waiting_reads`.
    Read(u64),
    /// A key of `waiting_parts`.
    Part(Attempt),
    Commit(Box<Pending<T>>),
}

/// A transaction on its way to a decision.
struct Pending<T> {
    reply_to: T,
    /// The writes that are still to be made.
    writes: Part,
    duplicates: Vec<Duplicate>,
    /// Writes that appear twice in the transaction, with the index of the first one.
    repeated: Vec<(usize, usize)>,
    must_be_new: BTreeSet<usize>,
    votes: Votes,
    /// The shards that have voted in this attempt or an earlier one.
    voted: BTreeSet<ShardId>,
    /// When the transaction was first refused for a reason that a hold may take away. Only holds
    /// that were made up to then can matter.
    in_doubt: Option<u64>,
    /// How often another shard has sent this back to start again.
    sent_back: u32,
}

#[derive(Default)]
struct Votes {
    missing: BTreeSet<ShardId>,
    duplicates: Vec<Duplicate>,
    ledgers: HashMap<usize, LedgerCode>,
    refused: Option<(usize, Reject)>,
    start_again: bool,
}

impl Votes {
    fn add(&mut self, vote: Vote) {
        match vote {
            Ok(checked) => {
                self.duplicates.extend(checked.duplicates);
                for (index, ledger) in checked.ledgers {
                    let other = self.ledgers.insert(index, ledger);
                    if other.is_some_and(|other| other != ledger) {
                        self.refuse(index, Reject::LedgerMismatch);
                    }
                }
            }
            Err(No::Rejected(index, reject)) => self.refuse(index, reject),
            Err(No::StartAgain) => self.start_again = true,
        }
    }

    /// Keeps the first problem in the transaction, so the answer doesn't depend on timing.
    fn refuse(&mut self, index: usize, reject: Reject) {
        if self.refused.is_none_or(|(first, _)| index < first) {
            self.refused = Some((index, reject));
        }
    }
}

/// Whether a shard would refuse a transaction for its size alone.
pub(crate) fn is_too_large(transaction: &Transaction) -> bool {
    let len: usize = transaction.writes.iter().map(Write::encoded_len).sum();
    len > MAX_TRANSACTION
}

impl<T> Pending<T> {
    fn new(reply_to: T, transaction: Transaction) -> Result<Self, (T, Reject)> {
        let mut writes = Vec::new();
        let mut repeated = Vec::new();
        let mut first = HashMap::<Key, usize>::new();
        let mut refused = None;
        if transaction.is_empty() {
            refused = Some(Reject::EmptyTransaction);
        }
        if is_too_large(&transaction) {
            return Err((reply_to, Reject::TransactionTooLarge));
        }
        for (index, write) in transaction.writes.iter().enumerate() {
            if let Some(earlier) = first.get(&write.key()) {
                if transaction.must_be_new.contains(&index) {
                    refused = refused.or(Some(Reject::AlreadyExists(index)));
                } else if match (&transaction.writes[*earlier], write) {
                    (Write::ChangeRow { .. }, _) | (_, Write::ChangeRow { .. }) => false,
                    (_, Write::InsertRow { .. }) => true,
                    (earlier, write) => earlier == write,
                } {
                    repeated.push((index, *earlier));
                } else {
                    refused = refused.or(Some(match write {
                        Write::OpenAccount(a) => Reject::AccountConflict(a.id),
                        Write::Transfer(t) => Reject::TransferConflict(t.id),
                        _ => Reject::AlreadyExists(index),
                    }));
                }
                continue;
            }
            if let Write::Transfer(t) = write {
                if t.amount == 0 {
                    refused = refused.or(Some(Reject::ZeroAmount));
                } else if t.debit == t.credit {
                    refused = refused.or(Some(Reject::SameAccount));
                }
            }
            first.insert(write.key(), index);
            writes.push((index, write.clone()));
        }
        if let Some(reject) = refused {
            return Err((reply_to, reject));
        }
        Ok(Self {
            reply_to,
            writes,
            duplicates: Vec::new(),
            repeated,
            must_be_new: transaction.must_be_new,
            votes: Votes::default(),
            voted: BTreeSet::new(),
            in_doubt: None,
            sent_back: 0,
        })
    }

    /// The writes that each shard has a part in.
    fn parts(&self, shard_count: u16) -> BTreeMap<ShardId, Part> {
        let mut parts = BTreeMap::<ShardId, Part>::new();
        for (index, write) in &self.writes {
            let shards: BTreeSet<_> = write.shards(shard_count).collect();
            for shard in shards {
                let part = parts.entry(shard).or_default();
                part.push((*index, write.clone()));
            }
        }
        parts
    }

    /// Leaves out writes that were already made, unless they had to be new.
    fn leave_out(&mut self, duplicates: Vec<Duplicate>) -> Result<(), Reject> {
        let mut indexes = duplicates.iter().map(|d| d.index);
        if let Some(index) = indexes.find(|i| self.must_be_new.contains(i)) {
            return Err(Reject::AlreadyExists(index));
        }
        let known: HashSet<usize> = self.duplicates.iter().map(|d| d.index).collect();
        let mut new: BTreeMap<usize, Duplicate> =
            duplicates.into_iter().map(|d| (d.index, d)).collect();
        new.retain(|index, _| !known.contains(index));
        self.writes.retain(|(index, _)| !new.contains_key(index));
        self.duplicates.extend(new.into_values());
        Ok(())
    }

    fn receipt(&self, committed_at: Option<u64>) -> CommitReceipt {
        let mut duplicates = self.duplicates.clone();
        let latest = duplicates.iter().map(|d| d.posted_at).max();
        let posted_at = committed_at.or(latest).unwrap_or(0);
        let times: HashMap<usize, u64> =
            duplicates.iter().map(|d| (d.index, d.posted_at)).collect();
        duplicates.extend(self.repeated.iter().map(|&(index, first)| Duplicate {
            index,
            posted_at: times.get(&first).copied().unwrap_or(posted_at),
        }));
        duplicates.sort_by_key(|d| d.index);
        CommitReceipt {
            posted_at,
            duplicates,
        }
    }
}

impl<S: Storage, T> Shard<S, T> {
    /// Opens the shard's store in `directory`, and replays the part of the log that it doesn't have.
    /// Call [`Self::recover`] before anything else.
    ///
    /// About `memory` bytes of new data are kept in memory before they go to the store.
    pub fn open(
        storage: S,
        directory: Box<dyn Directory>,
        identity: &LogIdentity,
        memory: usize,
    ) -> Result<Self, StorageError> {
        let (mut state, position) = State::open(directory, identity, memory)?;
        let log = Log::open(storage, identity, position, &mut state)?;
        Ok(Self::new(log, state, identity))
    }

    /// `state` must be exactly what the log has. Call [`Self::recover`] before anything else.
    pub fn new(log: Log<S>, state: State, identity: &LogIdentity) -> Self {
        Self {
            clock: log.position().last_at.max(state.ceiling()),
            // In logs of older versions, the number of an attempt is the position of a record.
            next_attempt: state.attempts().max(log.position().next_lsn),
            id: identity.shard,
            shard_count: identity.shard_count,
            log,
            state,
            unwritten: Vec::new(),
            outputs: Vec::new(),
            pending: HashMap::new(),
            resting: Vec::new(),
            is_unconfirmed: false,
            ready: Vec::new(),
            failed: Vec::new(),
            paused: VecDeque::new(),
            first_pace: || Pace::time(READING_TIME),
            times: Vec::new(),
            ends: Vec::new(),
            waiting: BTreeMap::new(),
            waiting_reads: HashMap::new(),
            next_read: 0,
            waiting_parts: BTreeMap::new(),
            overdue: BTreeSet::new(),
            stopped_peers: HashSet::new(),
        }
    }

    /// Where the log writes to.
    pub fn storage_mut(&mut self) -> &mut S {
        self.log.storage_mut()
    }

    /// Sets the epoch with which this node has the shard. See [`Log::set_epoch`].
    pub fn set_epoch(&mut self, epoch: u64) -> Result<(), StorageError> {
        self.log.set_epoch(epoch)
    }

    /// Starts to finish what a crash interrupted. [`Self::confirm`] then returns messages that tell
    /// other shards about aborts, and ask them for decisions.
    pub fn recover(&mut self) -> Result<(), StorageError> {
        let holds: Vec<Attempt> = self.state.holds().into_keys().collect();
        for attempt in holds {
            if attempt.coordinator == self.id {
                // Only older versions logged these.
                let participants = self.participants(attempt.number);
                let hold = attempt.number;
                self.write(Record::Aborted { hold })?;
                self.resolve(hold, participants, None);
            } else {
                let hold = attempt.number;
                self.send(attempt.coordinator, PeerMessage::Query { hold });
            }
        }
        self.flush()
    }

    /// Handles a batch, and confirms it at once.
    pub fn step(
        &mut self,
        inputs: impl IntoIterator<Item = Input<T>>,
        now: u64,
    ) -> Result<Vec<Output<T>>, StorageError> {
        self.handle(inputs, now)?;
        Ok(self.confirm())
    }

    /// Handles a batch in order, and writes its records. `now` is the wall clock in nanoseconds. Must
    /// be followed by [`Self::confirm`] before anything else.
    ///
    /// After an error the shard must be dropped, because `state` is ahead of the disk.
    pub fn handle(
        &mut self,
        inputs: impl IntoIterator<Item = Input<T>>,
        now: u64,
    ) -> Result<(), StorageError> {
        assert!(!self.is_unconfirmed, "one batch at a time");
        self.clock = self.clock.max(now);
        for input in inputs {
            match input {
                Input::Commit {
                    reply_to,
                    transaction,
                } => {
                    self.clock = self.clock.max(transaction.after);
                    match Pending::new(reply_to, transaction) {
                        Ok(pending) => self.start(pending)?,
                        Err((to, reject)) => self.reply(to, Err(reject)),
                    }
                }
                Input::Read { scope, run } => self.on_read(scope, run, now)?,
                Input::Clock(tell) => self.times.push((tell, self.clock)),
                Input::End { at, tell } => {
                    self.close(at)?;
                    self.ends.push(tell);
                }
                Input::Peer { from, at, message } => {
                    self.clock = self.clock.max(at);
                    self.on_message(from, message)?;
                }
                Input::PeerStopped(peer) => self.on_peer_stopped(peer)?,
                Input::PeerStarted(peer) => {
                    self.stopped_peers.remove(&peer);
                    let holds: Vec<Attempt> = self.state.holds().into_keys().collect();
                    for attempt in holds {
                        if attempt.coordinator == peer {
                            let hold = attempt.number;
                            self.send(peer, PeerMessage::Query { hold });
                        }
                    }
                }
            }
        }
        self.flush()
    }

    /// Lets the store write what has come in. Call this after each [`Self::confirm`], when the outputs
    /// are on their way. The store can't take anything back.
    pub fn maintain(&mut self) -> Result<(), StorageError> {
        assert!(!self.is_unconfirmed, "it may be taken back");
        self.state.maintain(self.log.position())
    }

    /// Whether there is work that can be done while no requests are waiting.
    pub fn has_work(&self) -> bool {
        self.state.has_work()
    }

    /// Does a small piece of that work.
    pub fn work(&mut self) -> Result<(), StorageError> {
        self.state.work()
    }

    fn flush(&mut self) -> Result<(), StorageError> {
        self.log.append(&self.unwritten)?;
        self.unwritten.clear();
        self.is_unconfirmed = true;
        Ok(())
    }

    /// Must be called when nothing can take back the last batch any more. Answers the reads in it, and
    /// returns what the shard has to say.
    pub fn confirm(&mut self) -> Vec<Output<T>> {
        self.is_unconfirmed = false;
        for (tell, time) in std::mem::take(&mut self.times) {
            tell(time);
        }
        for tell in std::mem::take(&mut self.ends) {
            tell(self.log.position());
        }
        for (read, stopped) in std::mem::take(&mut self.failed) {
            read(Err(stopped), &Pace::to_the_end());
        }
        for read in std::mem::take(&mut self.ready) {
            self.read(read, &(self.first_pace)());
        }
        std::mem::take(&mut self.outputs)
    }

    fn read(&mut self, read: ReadFn, pace: &Pace) {
        // A read changes nothing, so if one panics, the shard is still good. The caller sees that its
        // answer never comes.
        match catch_unwind(AssertUnwindSafe(|| read(Ok(&self.state), pace))) {
            Ok(rest) => self.paused.extend(rest),
            // The reads of the simulation check what they see, and that must fail the test.
            Err(panic) if cfg!(test) => resume_unwind(panic),
            Err(_) => {}
        }
    }

    /// Whether a read has paused.
    pub fn is_reading(&self) -> bool {
        !self.paused.is_empty()
    }

    /// Whether a transaction rests until a later [`Self::remind`].
    #[cfg(test)]
    pub fn is_resting(&self) -> bool {
        !self.resting.is_empty()
    }

    /// Goes on with the read that has paused for the longest time.
    pub fn read_on(&mut self, pace: &Pace) {
        assert!(!self.is_unconfirmed, "it may be taken back");
        if let Some(Rest(read)) = self.paused.pop_front() {
            self.read(read, pace);
        }
    }

    /// Lets each read pause after so many rows, so that a simulation can be repeated.
    #[cfg(test)]
    pub fn set_first_pace(&mut self, pace: fn() -> Pace) {
        self.first_pace = pace;
    }

    /// Applies a record and queues it for the next flush. Returns its position and timestamp.
    ///
    /// Timestamps never repeat or go back, even if the wall clock does.
    fn write(&mut self, record: Record) -> Result<(Lsn, u64), StorageError> {
        self.clock = self.clock.checked_add(1).expect("the clock ran out");
        let at = self.clock;
        let entry = Entry { at, record };
        let lsn = self.log.position().next_lsn + self.unwritten.len() as u64;
        self.state.apply(lsn, &entry)?;
        self.unwritten.push(entry);
        Ok((lsn, at))
    }

    fn reply(&mut self, to: T, result: CommitResult) {
        self.outputs.push(Output::Reply { to, result });
    }

    fn send(&mut self, to: ShardId, message: PeerMessage) {
        let at = self.clock;
        self.outputs.push(Output::Send { to, at, message });
    }

    fn own(&self, number: u64) -> Attempt {
        Attempt {
            coordinator: self.id,
            number,
        }
    }

    /// Holds this shard's part of a new attempt. Returns its number and the time when it started.
    fn hold_own(
        &mut self,
        participants: Vec<ShardId>,
        writes: Vec<Write>,
    ) -> Result<(u64, u64), StorageError> {
        let number = self.next_attempt;
        self.next_attempt += 1;
        if number >= self.state.attempts() {
            // Messages about the attempt wait for the next flush, and so for this.
            let until = number + ATTEMPTS_AT_ONCE;
            self.write(Record::Attempts { until })?;
        }
        self.clock = self.clock.checked_add(1).expect("the clock ran out");
        let now = self.clock;
        let hold = Hold {
            participants,
            prepared_at: now,
            held_at: now,
            writes,
            is_logged: false,
        };
        self.state.hold_own(number, hold)?;
        Ok((number, now))
    }

    /// Checks this shard's part and asks the others to check theirs.
    fn start(&mut self, mut pending: Pending<T>) -> Result<(), StorageError> {
        let (own_part, others, checked) = loop {
            let mut parts = pending.parts(self.shard_count);
            let own_part = parts.remove(&self.id).unwrap_or_default();
            let wait_for = match self.state.check(&own_part)? {
                Ok(checked) if checked.duplicates.is_empty() => break (own_part, parts, checked),
                Ok(checked) => {
                    if let Err(reject) = pending.leave_out(checked.duplicates) {
                        self.finish(pending, Err(reject));
                        return Ok(());
                    }
                    continue;
                }
                Err(Problem::Rejected(_, reject)) => {
                    let in_doubt = *pending.in_doubt.get_or_insert(self.clock);
                    let holds = self.holds_behind(reject);
                    let was_there =
                        |a: &Attempt| self.state.hold(*a).expect("it is open").held_at <= in_doubt;
                    let Some(hold) = holds.into_iter().rev().find(was_there) else {
                        self.finish(pending, Err(reject));
                        return Ok(());
                    };
                    hold
                }
                Err(Problem::HeldBy(other)) => other,
            };
            let coordinator = wait_for.coordinator;
            if self.stopped_peers.contains(&coordinator) {
                let reject = Reject::ShardUnavailable(coordinator);
                self.finish(pending, Err(reject));
                return Ok(());
            }
            let waiters = self.waiting.entry(wait_for).or_default();
            waiters.push(Waiter::Commit(Box::new(pending)));
            return Ok(());
        };
        if pending.writes.is_empty() {
            self.finish(pending, Ok(None));
            return Ok(());
        }
        let writes = own_part.into_iter().map(|(_, w)| w).collect();
        if others.is_empty() {
            let (_, posted_at) = self.write(Record::Applied { writes })?;
            self.finish(pending, Ok(Some(posted_at)));
            return Ok(());
        }
        if let Some(stopped) = others.keys().find(|s| self.stopped_peers.contains(s)) {
            let reject = Reject::ShardUnavailable(*stopped);
            self.finish(pending, Err(reject));
            return Ok(());
        }
        pending.votes = Votes {
            missing: others.keys().copied().collect(),
            ..Votes::default()
        };
        pending.votes.add(Ok(checked));
        let participants = others.keys().copied().collect();
        let (hold, prepared_at) = self.hold_own(participants, writes)?;
        for (shard, part) in others {
            let prepared = Prepared {
                prepared_at,
                is_first: !pending.voted.contains(&shard),
                part,
            };
            self.send(shard, PeerMessage::Prepare { hold, prepared });
        }
        self.pending.insert(hold, pending);
        Ok(())
    }

    /// Answers the client. `Ok` holds the time of the commit, or `None` if nothing was left to do.
    fn finish(&mut self, pending: Pending<T>, result: Result<Option<u64>, Reject>) {
        let result = result.map(|at| pending.receipt(at));
        self.reply(pending.reply_to, result);
    }

    fn on_message(&mut self, from: ShardId, message: PeerMessage) -> Result<(), StorageError> {
        match message {
            PeerMessage::Prepare { hold, prepared } => {
                let attempt = Attempt {
                    coordinator: from,
                    number: hold,
                };
                self.hold_part(attempt, prepared)?;
            }
            PeerMessage::Vote { hold, vote } => {
                let Some(pending) = self.pending.get_mut(&hold) else {
                    return Ok(()); // Already decided. If the shard missed that, it will ask.
                };
                pending.voted.insert(from);
                if pending.votes.missing.remove(&from) {
                    pending.votes.add(vote);
                    if pending.votes.missing.is_empty() {
                        self.decide(hold)?;
                    }
                }
            }
            PeerMessage::Resolve { hold, posted_at } => {
                let attempt = Attempt {
                    coordinator: from,
                    number: hold,
                };
                self.waiting_parts.remove(&attempt);
                if self.state.hold(attempt).is_some() {
                    self.write(match posted_at {
                        Some(posted_at) => Record::Posted { attempt, posted_at },
                        None => Record::Released { attempt },
                    })?;
                    self.wake(attempt)?;
                }
            }
            PeerMessage::Query { hold } => {
                if self.state.hold(self.own(hold)).is_some() {
                    return Ok(()); // Not decided yet. `decide` sends the outcome when it is known.
                }
                let posted_at = self.state.committed(hold)?;
                self.send(from, PeerMessage::Resolve { hold, posted_at });
            }
        }
        Ok(())
    }

    /// Holds this shard's part and votes, now or after an earlier attempt has ended.
    fn hold_part(&mut self, attempt: Attempt, prepared: Prepared) -> Result<(), StorageError> {
        if self.waiting_parts.contains_key(&attempt) {
            return Ok(()); // This is a repeat.
        }
        let vote = if self.state.hold(attempt).is_some() {
            Ok(Checked {
                duplicates: Vec::new(),
                ledgers: self.state.ledgers(&prepared.part),
            })
        } else {
            match self.state.check(&prepared.part)? {
                // The attempt may have been posted long ago, and its rows deleted since. The next
                // one will be later than that.
                Ok(checked)
                    if checked.duplicates.is_empty()
                        && self
                            .state
                            .may_be_deleted_since(&prepared.part, prepared.prepared_at) =>
                {
                    Err(No::StartAgain)
                }
                Ok(checked) => {
                    if checked.duplicates.is_empty() {
                        self.write(Record::Held {
                            attempt,
                            prepared_at: prepared.prepared_at,
                            writes: prepared.part.into_iter().map(|(_, w)| w).collect(),
                        })?;
                    }
                    Ok(checked)
                }
                Err(problem) => match self.wait_or_refuse(attempt, &prepared, problem) {
                    Ok(other) => {
                        let waiters = self.waiting.entry(other).or_default();
                        waiters.push(Waiter::Part(attempt));
                        self.waiting_parts.insert(attempt, prepared);
                        return Ok(());
                    }
                    Err(no) => Err(no),
                },
            }
        };
        let hold = attempt.number;
        self.send(attempt.coordinator, PeerMessage::Vote { hold, vote });
        Ok(())
    }

    /// What to do about a part that can't be held now: the attempt to wait for, or the vote.
    fn wait_or_refuse(
        &self,
        attempt: Attempt,
        prepared: &Prepared,
        problem: Problem,
    ) -> Result<Attempt, No> {
        let is_earlier = |other: &Attempt| {
            let held = self.state.hold(*other).expect("it is open");
            (held.prepared_at, other.coordinator) < (prepared.prepared_at, attempt.coordinator)
        };
        let holds = match problem {
            Problem::HeldBy(other) => vec![other],
            Problem::Rejected(index, reject) => {
                let mut holds = self.holds_behind(reject);
                holds.retain(|other| prepared.is_first || is_earlier(other));
                if holds.is_empty() {
                    return Err(No::Rejected(index, reject));
                }
                holds
            }
        };
        let mut coordinators = holds.iter().map(|other| other.coordinator);
        if let Some(stopped) = coordinators.find(|c| self.stopped_peers.contains(c)) {
            return Err(No::Rejected(0, Reject::ShardUnavailable(stopped)));
        }
        // If all are later, this shard's clock is past them, so the next attempt will be too.
        let earlier = holds.into_iter().rev().find(is_earlier);
        earlier.ok_or(No::StartAgain)
    }

    /// Holds of other shards whose end may take away the reason for a refusal, oldest first.
    ///
    /// Wait for the newest one that matters. By then the others have usually ended too. Checking
    /// again after each of them would block the shard for minutes if a busy account has thousands
    /// of holds and as many payments that it can't make.
    fn holds_behind(&self, reject: Reject) -> Vec<Attempt> {
        match reject {
            Reject::AccountNotFound(id)
            | Reject::LimitExceeded(id)
            | Reject::BalanceOverflow(id) => self.unsettled(Scope::Account(id)),
            _ => Vec::new(),
        }
    }

    /// Sends messages again that may have been lost. Call this now and then while
    /// [`Self::is_waiting`]. It only does something about what was already waiting at the last call.
    /// It also starts transactions again that have rested for long enough. `now` is the wall clock in
    /// nanoseconds.
    ///
    /// That can write records, so this must be followed by [`Self::confirm`], which returns the messages.
    /// After an error the shard must be dropped, as after one of [`Self::handle`].
    pub fn remind(&mut self, now: u64) -> Result<(), StorageError> {
        assert!(!self.is_unconfirmed, "one batch at a time");
        // Without this, what starts again would get the time of the last request before its rest.
        self.clock = self.clock.max(now);
        let undecided = self.pending.keys().map(|hold| self.own(*hold));
        let holds = self.state.holds();
        let foreign = holds.into_keys().filter(|a| a.coordinator != self.id);
        let waiting: BTreeSet<Attempt> = undecided.chain(foreign).collect();
        let overdue = std::mem::replace(&mut self.overdue, waiting);
        for attempt in &overdue & &self.overdue {
            let hold = attempt.number;
            if attempt.coordinator != self.id {
                self.send(attempt.coordinator, PeerMessage::Query { hold });
                continue;
            }
            let prepared_at = self.state.hold(attempt).expect("undecided").prepared_at;
            let pending = &self.pending[&hold];
            let mut parts = pending.parts(self.shard_count);
            parts.retain(|shard, _| pending.votes.missing.contains(shard));
            let voted = pending.voted.clone();
            for (shard, part) in parts {
                let prepared = Prepared {
                    prepared_at,
                    is_first: !voted.contains(&shard),
                    part,
                };
                self.send(shard, PeerMessage::Prepare { hold, prepared });
            }
        }
        for (left, pending) in std::mem::take(&mut self.resting) {
            if left > 1 {
                self.resting.push((left - 1, pending));
            } else {
                self.start(pending)?;
            }
        }
        self.flush()
    }

    /// Whether this shard waits for a message from another one, or for [`Self::remind`].
    pub fn is_waiting(&self) -> bool {
        self.state.has_holds() || !self.resting.is_empty()
    }

    /// Ends an attempt once every vote is in, or once a missing vote can't come any more.
    fn decide(&mut self, hold: u64) -> Result<(), StorageError> {
        let mut pending = self.pending.remove(&hold).expect("it was not decided yet");
        let votes = std::mem::take(&mut pending.votes);
        if votes.start_again || !votes.duplicates.is_empty() {
            // Other problems may go away with the duplicates, so they don't count yet.
            self.abort(hold)?;
            pending.sent_back += u32::from(votes.start_again);
            match pending.leave_out(votes.duplicates) {
                Ok(()) if votes.start_again && pending.sent_back.is_multiple_of(MAX_TRIES) => {
                    let time = self.resting_time(hold, pending.sent_back / MAX_TRIES);
                    self.resting.push((time, pending));
                }
                Ok(()) => self.start(pending)?,
                Err(reject) => self.finish(pending, Err(reject)),
            }
        } else if let Some((_, reject)) = votes.refused {
            self.abort(hold)?;
            self.finish(pending, Err(reject));
        } else {
            let own = self.own_hold(hold);
            let (participants, writes) = (own.participants.clone(), own.writes.clone());
            let (_, at) = self.write(Record::Decided {
                attempt: hold,
                writes,
            })?;
            self.resolve(hold, participants, Some(at));
            self.wake(self.own(hold))?;
            self.finish(pending, Ok(Some(at)));
        }
        Ok(())
    }

    /// How many calls of [`Self::remind`] a transaction waits for after its last attempt. The number
    /// looks random, but a simulation can be repeated. Its limit doubles with every rest, up to 32.
    fn resting_time(&self, attempt: u64, rests: u32) -> u64 {
        let mut hasher = DefaultHasher::new();
        (self.id.0, attempt).hash(&mut hasher);
        1 + hasher.finish() % (1 << rests.min(5))
    }

    /// Calls off an attempt. That needs no record, because after a restart it is called off anyway.
    fn abort(&mut self, hold: u64) -> Result<(), StorageError> {
        let participants = self.participants(hold);
        self.state.release_own(hold)?;
        self.resolve(hold, participants, None);
        self.wake(self.own(hold))
    }

    fn own_hold(&self, number: u64) -> &Hold {
        let hold = self.state.hold(self.own(number));
        hold.expect("it was not decided yet")
    }

    fn participants(&self, number: u64) -> Vec<ShardId> {
        self.own_hold(number).participants.clone()
    }

    fn resolve(&mut self, hold: u64, participants: Vec<ShardId>, posted_at: Option<u64>) {
        for shard in participants {
            self.send(shard, PeerMessage::Resolve { hold, posted_at });
        }
    }

    /// Calls off undecided transactions with a shard that can't vote any more, and whatever waits
    /// for its decisions. If that shard had already logged a hold, it asks about it after a restart.
    fn on_peer_stopped(&mut self, peer: ShardId) -> Result<(), StorageError> {
        self.stopped_peers.insert(peer);
        self.waiting_parts.retain(|a, _| a.coordinator != peer);
        let mut undecided: Vec<u64> = self
            .pending
            .iter()
            .filter(|(_, p)| p.votes.missing.contains(&peer))
            .map(|(hold, _)| *hold)
            .collect();
        undecided.sort();
        for hold in undecided {
            if let Some(pending) = self.pending.get_mut(&hold) {
                pending.votes = Votes::default();
                pending.votes.refuse(0, Reject::ShardUnavailable(peer));
                self.decide(hold)?;
            }
        }
        let blocked: Vec<Attempt> = self
            .waiting
            .keys()
            .filter(|a| a.coordinator == peer)
            .copied()
            .collect();
        let unavailable = Reject::ShardUnavailable(peer);
        let waiters: Vec<_> = blocked
            .iter()
            .flat_map(|a| self.waiting.remove(a))
            .flatten()
            .collect();
        for waiter in waiters {
            match waiter {
                Waiter::Read(id) => {
                    if let Some((_, read)) = self.waiting_reads.remove(&id) {
                        self.failed.push((read, peer));
                    }
                }
                Waiter::Part(attempt) => {
                    if self.waiting_parts.remove(&attempt).is_some() {
                        let vote = Err(No::Rejected(0, unavailable));
                        let hold = attempt.number;
                        self.send(attempt.coordinator, PeerMessage::Vote { hold, vote });
                    }
                }
                Waiter::Commit(pending) => self.finish(*pending, Err(unavailable)),
            }
        }
        Ok(())
    }

    /// Carries on with whatever waited for a hold that has just ended.
    ///
    /// Parts go first, in the order of their attempts, because those already hold something on other
    /// shards. If a waiting commit took the key instead, it would be the later attempt and send the
    /// part back to start again. Two shards could do that to each other forever.
    fn wake(&mut self, ended: Attempt) -> Result<(), StorageError> {
        let mut waiters = self.waiting.remove(&ended).unwrap_or_default();
        waiters.sort_by_key(|waiter| match waiter {
            Waiter::Read(_) => (0, None),
            Waiter::Part(attempt) => {
                let prepared_at = self.waiting_parts.get(attempt).map(|p| p.prepared_at);
                (1, Some((prepared_at, attempt.coordinator)))
            }
            Waiter::Commit(_) => (2, None),
        });
        for waiter in waiters {
            match waiter {
                Waiter::Read(id) => {
                    // It is gone if it failed because of another hold.
                    if let Some((left, _)) = self.waiting_reads.get_mut(&id) {
                        *left -= 1;
                        if *left == 0 {
                            let (_, read) = self.waiting_reads.remove(&id).expect("just seen");
                            self.ready.push(read);
                        }
                    }
                }
                Waiter::Part(attempt) => {
                    // It is gone if its coordinator has called it off.
                    if let Some(prepared) = self.waiting_parts.remove(&attempt) {
                        self.hold_part(attempt, prepared)?;
                    }
                }
                Waiter::Commit(pending) => self.start(*pending)?,
            }
        }
        Ok(())
    }

    fn on_read(&mut self, scope: Scope, run: ReadFn, now: u64) -> Result<(), StorageError> {
        match scope {
            // Compared with the wall clock, so that many reads can't push this shard ahead step by
            // step. If that was set back, times up to this shard's clock are still in the past.
            Scope::Past(_, at)
                if at <= self.clock || at.saturating_sub(now) <= MAX_CLOCK_DIFFERENCE =>
            {
                self.close(at)?;
            }
            Scope::Snapshot(at) | Scope::AccountSnapshot(_, at) => self.close(at)?,
            _ => {}
        }
        let holds = self.unsettled(scope);
        if let Some(stopped) = holds
            .iter()
            .find(|a| self.stopped_peers.contains(&a.coordinator))
        {
            self.failed.push((run, stopped.coordinator));
            return Ok(());
        }
        if holds.is_empty() {
            self.ready.push(run);
            return Ok(());
        }
        let id = self.next_read;
        self.next_read += 1;
        self.waiting_reads.insert(id, (holds.len(), run));
        for attempt in holds {
            let waiters = self.waiting.entry(attempt).or_default();
            waiters.push(Waiter::Read(id));
        }
        Ok(())
    }

    /// Makes sure that nothing is posted up to `at` any more, except by the holds that are here now.
    fn close(&mut self, at: u64) -> Result<(), StorageError> {
        self.clock = self.clock.max(at);
        if at > self.log.position().last_at.max(self.state.ceiling()) {
            let until = at.saturating_add(CEILING_MARGIN);
            self.write(Record::Ceiling { until })?;
        }
        Ok(())
    }

    /// Holds whose outcome may already be known to a client, but not to this shard.
    fn unsettled(&self, scope: Scope) -> Vec<Attempt> {
        if let Scope::Past(_, at) | Scope::Snapshot(at) | Scope::AccountSnapshot(_, at) = scope {
            let mut holds = self.unsettled(match scope {
                Scope::Past(id, _) | Scope::AccountSnapshot(id, _) => Scope::Account(id),
                _ => Scope::All,
            });
            // The others can only be posted later than `at`.
            holds.retain(|a| self.state.hold(*a).is_some_and(|hold| hold.held_at < at));
            return holds;
        }
        let of_key = |key| self.state.holder(&key).into_iter().collect();
        let holds: Vec<Attempt> = match scope {
            Scope::Unsettled
            | Scope::Past(..)
            | Scope::Snapshot(_)
            | Scope::AccountSnapshot(..) => Vec::new(),
            Scope::All => self.state.holds().into_keys().collect(),
            Scope::Transfer(id) => of_key(Key::Transfer(id)),
            Scope::Row(key) => of_key(Key::Row(key)),
            Scope::Account(id) => match self.state.account(id) {
                None => of_key(Key::Account(id)),
                Some(_) => self.state.holds_of(id).collect(),
            },
        };
        // This shard answers clients about its own decisions only after it has made them.
        holds
            .into_iter()
            .filter(|a| a.coordinator != self.id)
            .collect()
    }

    pub fn id(&self) -> ShardId {
        self.id
    }

    /// The end of the log.
    pub fn position(&self) -> LogPosition {
        self.log.position()
    }

    #[cfg(test)]
    pub fn state(&self) -> &State {
        &self.state
    }

    /// The number of reads that wait for a hold.
    #[cfg(test)]
    pub fn waiting_reads(&self) -> usize {
        self.waiting_reads.len()
    }
}

/// Finishes everything a crash interrupted between these shards. Messages to others are lost, and
/// have to be sent again later. On failure, also returns the shard that failed.
pub(crate) fn recover_all<S: Storage, T>(
    shards: &mut [Shard<S, T>],
) -> Result<(), (ShardId, StorageError)> {
    let mut inboxes: BTreeMap<ShardId, Vec<Input<T>>> =
        shards.iter().map(|s| (s.id, Vec::new())).collect();
    for shard in shards.iter_mut() {
        shard.recover().map_err(|e| (shard.id, e))?;
        post_messages(shard.id, shard.confirm(), &mut inboxes);
    }
    // Each shard handles all its messages with one sync per round.
    while inboxes.values().any(|inbox| !inbox.is_empty()) {
        for shard in shards.iter_mut() {
            let id = shard.id;
            let inputs = inboxes.insert(id, Vec::new()).unwrap_or_default();
            let outputs = shard.step(inputs, 0).map_err(|e| (id, e))?;
            shard.maintain().map_err(|e| (id, e))?;
            post_messages(id, outputs, &mut inboxes);
        }
    }
    Ok(())
}

fn post_messages<T>(
    from: ShardId,
    outputs: Vec<Output<T>>,
    inboxes: &mut BTreeMap<ShardId, Vec<Input<T>>>,
) {
    for output in outputs {
        // No client has asked for anything during recovery, so there are no replies.
        if let Output::Send { to, at, message } = output
            && let Some(inbox) = inboxes.get_mut(&to)
        {
            inbox.push(Input::Peer { from, at, message });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::{MemDirectory, MemDisk};
    use crate::types::{Account, BalanceLimit};

    /// The number and the time of the attempt that the outputs ask the other shard to hold.
    fn attempt(outputs: &[Output<()>]) -> Option<(u64, u64)> {
        outputs.iter().find_map(|output| match output {
            Output::Send {
                message: PeerMessage::Prepare { hold, prepared },
                ..
            } => Some((*hold, prepared.prepared_at)),
            _ => None,
        })
    }

    #[test]
    fn a_transaction_that_has_rested_starts_again_at_the_present_time() {
        let identity = LogIdentity {
            database: 1,
            shard: ShardId(0),
            shard_count: 2,
        };
        let mut disk = MemDisk::default();
        Log::create(&mut disk, &identity).unwrap();
        let directory = Box::new(MemDirectory::default());
        let mut shard = Shard::<_, ()>::open(disk, directory, &identity, 1 << 20).unwrap();
        let mut transaction = Transaction::new();
        for id in [0, 1].map(|s| AccountId(1 << 16).on_shard(ShardId(s))) {
            transaction.open_account(Account {
                id,
                ledger: LedgerCode(1),
                limit: BalanceLimit::None,
            });
        }
        let commit = Input::Commit {
            reply_to: (),
            transaction,
        };
        let mut outputs = shard.step([commit], 1_000).unwrap();
        for _ in 0..MAX_TRIES {
            assert!(!shard.is_resting());
            let (hold, _) = attempt(&outputs).expect("it starts again at once");
            let vote = Input::Peer {
                from: ShardId(1),
                at: 1_000,
                message: PeerMessage::Vote {
                    hold,
                    vote: Err(No::StartAgain),
                },
            };
            outputs = shard.step([vote], 1_000).unwrap();
        }
        assert!(shard.is_resting() && shard.is_waiting());
        assert_eq!(attempt(&outputs), None);
        // Nothing else happens during the rest, but the time goes on.
        let now = 1_000_000;
        let started = (0..2).find_map(|_| {
            shard.remind(now).unwrap();
            attempt(&shard.confirm())
        });
        let (_, prepared_at) = started.expect("the first rest is two calls at most");
        assert!(prepared_at >= now);
        assert!(!shard.is_resting());
    }

    #[test]
    fn reads_of_the_past_do_not_push_the_clock_ahead() {
        let identity = LogIdentity {
            database: 1,
            shard: ShardId(0),
            shard_count: 1,
        };
        let mut disk = MemDisk::default();
        Log::create(&mut disk, &identity).unwrap();
        let directory = Box::new(MemDirectory::default());
        let mut shard = Shard::<_, ()>::open(disk, directory, &identity, 1 << 20).unwrap();
        let now = 1_000 * MAX_CLOCK_DIFFERENCE;
        for _ in 0..10 {
            let read = Input::Read {
                scope: Scope::Past(AccountId(1), shard.clock.max(now) + MAX_CLOCK_DIFFERENCE),
                run: Box::new(|_, _| None),
            };
            shard.step([read], now).unwrap();
        }
        // The record of the ceiling takes one more.
        assert!(shard.clock <= now + MAX_CLOCK_DIFFERENCE + 1);
    }
}
