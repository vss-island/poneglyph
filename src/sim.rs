//! Crash tests on a simulated disk.
//!
//! The simulation runs several shards on one thread with a seeded random schedule. It stops all of
//! them in the middle of a random disk operation, then loses or damages whatever was not synced.
//! That covers power loss, which killing a real process can't. A failure prints its seed.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::rc::Rc;

use crate::log::{Log, LogError, LogIdentity};
use crate::record::{Attempt, Record};
use crate::shard::{Input, Output, PeerMessage, Request, Response, Shard};
use crate::storage::Storage;
use crate::types::*;

#[derive(Default)]
struct Disk {
    bytes: Vec<u8>,
    synced: usize,
    /// Shared by every disk of a machine: how many more writes and syncs succeed.
    fuse: Option<Rc<RefCell<u64>>>,
}

impl Disk {
    fn burn(&self) -> bool {
        let Some(fuse) = &self.fuse else { return false };
        let mut left = fuse.borrow_mut();
        *left = left.saturating_sub(1);
        *left == 0
    }
}

#[derive(Clone, Default)]
pub(crate) struct MemDisk(Rc<RefCell<Disk>>);

impl MemDisk {
    pub fn with_bytes(bytes: Vec<u8>) -> Self {
        let synced = bytes.len();
        Self(Rc::new(RefCell::new(Disk {
            bytes,
            synced,
            fuse: None,
        })))
    }

    pub fn bytes(&self) -> Vec<u8> {
        self.0.borrow().bytes.clone()
    }

    /// Keeps a random part of the unsynced bytes and may damage it.
    fn lose_power(&self, rng: &mut Rng) {
        let mut disk = self.0.borrow_mut();
        let synced = disk.synced;
        let unsynced = disk.bytes.len() - synced;
        let keep = match rng.below(3) {
            0 => 0,
            1 => unsynced,
            _ => rng.below(unsynced as u64 + 1) as usize,
        };
        disk.bytes.truncate(synced + keep);
        if keep > 0 && rng.below(3) == 0 {
            let from = synced + rng.below(keep as u64) as usize;
            disk.bytes[from..].fill(0);
        }
        disk.synced = disk.bytes.len();
    }
}

impl Storage for MemDisk {
    fn len(&mut self) -> io::Result<u64> {
        Ok(self.0.borrow().bytes.len() as u64)
    }

    fn read_exact_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let offset = offset as usize;
        buf.copy_from_slice(&self.0.borrow().bytes[offset..offset + buf.len()]);
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut disk = self.0.borrow_mut();
        disk.bytes.extend(bytes);
        if disk.burn() {
            return Err(io::Error::other("crash during write"));
        }
        Ok(())
    }

    fn sync(&mut self) -> io::Result<()> {
        let mut disk = self.0.borrow_mut();
        if disk.burn() {
            return Err(io::Error::other("crash during sync"));
        }
        disk.synced = disk.bytes.len();
        Ok(())
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        let mut disk = self.0.borrow_mut();
        disk.bytes.truncate(len as usize);
        disk.synced = disk.synced.min(len as usize);
        Ok(())
    }
}

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Tokens index `Cluster::sent`.
type Token = usize;

/// Accounts are made with `on_shard`, so their last 16 bits are the shard itself.
fn shard_of(id: AccountId) -> ShardId {
    id.shard(u16::MAX)
}

struct Cluster {
    rng: Rng,
    now: u64,
    disks: Vec<MemDisk>,
    shards: Vec<Shard<MemDisk, Token>>,
    inboxes: Vec<VecDeque<Input<Token>>>,
    recovered: Vec<bool>,
    sent: Vec<Transfer>,
    unanswered: HashMap<Token, Transfer>,
    /// Transfers that a client was told are final, with the time it was given.
    acknowledged: HashMap<(ShardId, TransferId), (Transfer, u64)>,
    rejected: usize,
    crashes: usize,
}

const ACCOUNTS_PER_SHARD: u128 = 4;

fn account(shard: usize, local: u128) -> AccountId {
    AccountId(local << 16).on_shard(ShardId(shard as u16))
}

impl Cluster {
    fn identity(&self, shard: usize) -> LogIdentity {
        LogIdentity {
            database: 7,
            shard: ShardId(shard as u16),
            shard_count: self.disks.len() as u16,
        }
    }

    fn new(seed: u64, shard_count: usize) -> Self {
        let mut c = Self {
            rng: Rng(seed),
            now: 1_000,
            disks: (0..shard_count).map(|_| MemDisk::default()).collect(),
            shards: Vec::new(),
            inboxes: Vec::new(),
            recovered: Vec::new(),
            sent: Vec::new(),
            unanswered: HashMap::new(),
            acknowledged: HashMap::new(),
            rejected: 0,
            crashes: 0,
        };
        for i in 0..shard_count {
            Log::<MemDisk>::create(&mut c.disks[i].clone(), &c.identity(i)).unwrap();
        }
        c.start().unwrap();
        for (i, shard) in c.shards.iter_mut().enumerate() {
            for local in 0..ACCOUNTS_PER_SHARD {
                // The first account of a shard funds the others.
                let limit = match local {
                    0 => BalanceLimit::None,
                    3 => BalanceLimit::CreditsWithinDebits,
                    _ => BalanceLimit::DebitsWithinCredits,
                };
                let request = Request::OpenAccount(Account {
                    id: account(i, local),
                    ledger: LedgerCode(1),
                    limit,
                });
                let input = Input::Client {
                    reply_to: usize::MAX,
                    request,
                };
                shard.step([input], 0).unwrap();
            }
        }
        c
    }

    /// Opens every shard. Each one recovers when it first runs, so requests and messages can reach
    /// a shard while another still has holds from before the crash. In one process `Ledger::open`
    /// prevents that, but separate machines will restart at different times.
    fn start(&mut self) -> Result<(), LogError> {
        self.shards.clear();
        self.inboxes = self.disks.iter().map(|_| VecDeque::new()).collect();
        for i in 0..self.disks.len() {
            let shard = Shard::open(self.disks[i].clone(), &self.identity(i))?;
            self.shards.push(shard);
        }
        self.recovered = vec![false; self.shards.len()];
        Ok(())
    }

    fn deliver(&mut self, from: usize, outputs: Vec<Output<Token>>) {
        for output in outputs {
            match output {
                Output::Send { to, at, message } => {
                    self.inboxes[to.0 as usize].push_back(Input::Peer {
                        from: ShardId(from as u16),
                        at,
                        message,
                    });
                }
                Output::Reply { to, response } => {
                    let transfer = self.unanswered.remove(&to).expect("one reply per request");
                    match response {
                        Response::Transferred(Ok(receipt)) => {
                            let key = (shard_of(transfer.debit), transfer.id);
                            let entry = (transfer, receipt.posted_at);
                            let first = self.acknowledged.entry(key).or_insert(entry);
                            assert_eq!(*first, entry, "a retry got a different answer");
                        }
                        Response::Transferred(Err(e)) => {
                            let key = (shard_of(transfer.debit), transfer.id);
                            let earlier = self.acknowledged.get(&key);
                            assert!(
                                earlier.is_none_or(|(t, _)| *t != transfer),
                                "a posted transfer was rejected: {e}"
                            );
                            self.rejected += 1;
                        }
                        other => panic!("{other:?}"),
                    }
                }
            }
        }
    }

    fn submit(&mut self, transfer: Transfer) {
        let token = self.sent.len();
        self.sent.push(transfer);
        self.unanswered.insert(token, transfer);
        self.inboxes[shard_of(transfer.debit).0 as usize].push_back(Input::Client {
            reply_to: token,
            request: Request::Transfer(transfer),
        });
    }

    fn random_transfer(&mut self) -> Transfer {
        let shards = self.disks.len() as u64;
        if !self.sent.is_empty() && self.rng.below(4) == 0 {
            // A client that lost its answer sends the same transfer again.
            let i = self.rng.below(self.sent.len() as u64) as usize;
            return self.sent[i];
        }
        // Reusing an id for a different transfer is a client's mistake that must do no harm.
        let id = if self.rng.below(20) == 0 {
            self.rng.below(self.sent.len() as u64 + 1)
        } else {
            1_000_000 + self.sent.len() as u64
        };
        let mut pick = || {
            // One account id in 60 or so does not exist.
            let local = self.rng.below(60);
            let local = if local == 59 {
                99
            } else {
                u128::from(local) % ACCOUNTS_PER_SHARD
            };
            account(self.rng.below(shards) as usize, local)
        };
        Transfer {
            debit: pick(),
            credit: pick(),
            id: TransferId(u128::from(id)),
            amount: u128::from(self.rng.below(100)),
        }
    }

    /// Lets one shard handle part of its inbox.
    fn step(&mut self, shard: usize, limit: u64) -> Result<(), LogError> {
        if !self.recovered[shard] {
            let outputs = self.shards[shard].recover()?;
            self.recovered[shard] = true;
            self.deliver(shard, outputs);
        }
        let available = self.inboxes[shard].len();
        let n = available.min(1 + self.rng.below(limit) as usize);
        let inputs: Vec<_> = self.inboxes[shard].drain(..n).collect();
        // Wall clocks sometimes go back, and each shard's is off by a different amount.
        self.now = self.now + self.rng.below(50) - 10;
        let outputs = self.shards[shard].step(inputs, self.now + 5_000 * shard as u64)?;
        self.check_limits(shard);
        self.deliver(shard, outputs);
        Ok(())
    }

    fn check_limits(&self, shard: usize) {
        for a in self.shards[shard].state().accounts() {
            let within = match a.account.limit {
                BalanceLimit::None => true,
                BalanceLimit::DebitsWithinCredits => {
                    a.debits_posted + a.debits_pending <= a.credits_posted
                }
                BalanceLimit::CreditsWithinDebits => {
                    a.credits_posted + a.credits_pending <= a.debits_posted
                }
            };
            assert!(within, "{a:?}");
        }
    }

    fn crash(&mut self) {
        self.crashes += 1;
        self.unanswered.clear();
        if self.rng.below(3) == 0 {
            // Only the process died. The next one sees unsynced bytes that can still be lost.
            return;
        }
        for disk in &self.disks {
            disk.lose_power(&mut self.rng);
        }
    }

    fn set_fuse(&mut self, operations: Option<u64>) {
        let fuse = operations.map(|n| Rc::new(RefCell::new(n)));
        for disk in &self.disks {
            disk.0.borrow_mut().fuse = fuse.clone();
        }
    }

    /// Runs random traffic until the fuse stops the machine.
    fn run_until_crash(&mut self) {
        let operations = 1 + self.rng.below(120);
        self.set_fuse(Some(operations));
        let mut result = self.start();
        while result.is_ok() {
            if self.rng.below(2) == 0 {
                let transfer = self.random_transfer();
                self.submit(transfer);
            } else {
                let shard = self.rng.below(self.shards.len() as u64) as usize;
                result = self.step(shard, 6);
            }
        }
        assert!(matches!(result, Err(LogError::Io(_))), "{:?}", result.err());
        self.crash();
        self.set_fuse(None);
    }

    fn drain(&mut self) {
        for shard in 0..self.shards.len() {
            self.step(shard, 64).unwrap();
        }
        while let Some(shard) = self.inboxes.iter().position(|i| !i.is_empty()) {
            self.step(shard, 64).unwrap();
        }
    }

    /// A cross-shard transfer must become final after both of its holds, or a consistent read
    /// between them could miss it.
    fn check_timestamps(&self) {
        let mut held = HashMap::<Attempt, u64>::new();
        let mut posted = Vec::new();
        for (i, disk) in self.disks.iter().enumerate() {
            let own = |lsn| Attempt {
                coordinator: ShardId(i as u16),
                lsn,
            };
            let mut note_hold = |attempt, at: u64| {
                let latest = held.entry(attempt).or_default();
                *latest = at.max(*latest);
            };
            Log::open(
                MemDisk::with_bytes(disk.bytes()),
                &self.identity(i),
                |lsn, e| {
                    match e.record {
                        Record::DebitHeld { .. } => note_hold(own(lsn), e.at),
                        Record::CreditHeld { attempt, .. } => note_hold(attempt, e.at),
                        Record::Committed { hold } => posted.push((own(hold), e.at)),
                        Record::CreditPosted { attempt, posted_at } => {
                            assert!(e.at > posted_at);
                            posted.push((attempt, posted_at));
                        }
                        _ => {}
                    }
                    Ok(())
                },
            )
            .unwrap();
        }
        for (attempt, at) in posted {
            assert!(
                at > held[&attempt],
                "{attempt:?} became final before a hold"
            );
        }
    }

    /// Checks a cluster with no work left against the transfers alone.
    fn check_settled(&self) {
        assert!(self.unanswered.is_empty(), "a client never got its answer");

        // Collect the transfers, with the shards that have each one.
        let mut posted = BTreeMap::<(ShardId, TransferId), (Transfer, u64, Vec<ShardId>)>::new();
        for (i, shard) in self.shards.iter().enumerate() {
            assert_eq!(shard.state().summary().pending_holds, 0, "a hold was left");
            for p in shard.state().all_posted() {
                let entry = posted
                    .entry((shard_of(p.transfer.debit), p.transfer.id))
                    .or_insert((p.transfer, p.at, Vec::new()));
                assert_eq!(
                    (entry.0, entry.1),
                    (p.transfer, p.at),
                    "the shards disagree"
                );
                entry.2.push(ShardId(i as u16));
                assert!(self.sent.contains(&p.transfer), "nobody sent {p:?}");
            }
        }
        self.check_timestamps();
        let mut expected = HashMap::<AccountId, (u128, u128)>::new();
        for (transfer, _, on) in posted.values() {
            let mut sides = vec![shard_of(transfer.debit), shard_of(transfer.credit)];
            sides.sort();
            sides.dedup();
            assert_eq!(*on, sides, "{transfer:?} is only half posted");
            expected.entry(transfer.debit).or_default().0 += transfer.amount;
            expected.entry(transfer.credit).or_default().1 += transfer.amount;
        }
        for (key, (transfer, at)) in &self.acknowledged {
            let found = posted.get(key).map(|p| (p.0, p.1));
            assert_eq!(found, Some((*transfer, *at)), "an answer was taken back");
        }
        for shard in &self.shards {
            for a in shard.state().accounts() {
                let want = expected.get(&a.account.id).copied().unwrap_or_default();
                assert_eq!((a.debits_posted, a.credits_posted), want, "{a:?}");
                assert_eq!((a.debits_pending, a.credits_pending), (0, 0));
            }
        }
    }
}

#[test]
fn random_crashes_never_lose_or_repeat_a_transfer() {
    let (mut acknowledged, mut cross_shard, mut rejected, mut crashes) = (0, 0, 0, 0);
    for seed in 0..400 {
        let shards = 1 + seed as usize % 4;
        println!("seed {seed}"); // Shown only if the test fails.
        let mut c = Cluster::new(seed, shards);
        for _ in 0..12 {
            c.run_until_crash();
            if c.rng.below(3) == 0 {
                c.start().unwrap();
                c.drain();
                c.check_settled();
            }
        }
        c.start().unwrap();
        for _ in 0..50 {
            let transfer = c.random_transfer();
            c.submit(transfer);
        }
        c.drain();
        c.check_settled();

        // Reading the log again must give exactly the state that the live shards built.
        for (i, live) in c.shards.iter().enumerate() {
            let reopened =
                Shard::<_, Token>::open(MemDisk::with_bytes(c.disks[i].bytes()), &c.identity(i))
                    .unwrap();
            assert_eq!(reopened.state(), live.state());
        }
        acknowledged += c.acknowledged.len();
        cross_shard += c
            .acknowledged
            .values()
            .filter(|(t, _)| shard_of(t.debit) != shard_of(t.credit))
            .count();
        rejected += c.rejected;
        crashes += c.crashes;
    }
    println!("{crashes} crashes, {acknowledged} transfers, {cross_shard} cross-shard");
    // Guards against a change that quietly stops the simulation from testing anything.
    assert!(crashes >= 4_000 && cross_shard > 10_000 && rejected > 1_000);
}

/// Crashes one cross-shard transfer at every disk operation, with every mix of what survives.
#[test]
fn a_cross_shard_transfer_is_whole_after_a_crash_at_any_point() {
    let transfer = Transfer {
        id: TransferId(1),
        debit: account(0, 0),
        credit: account(1, 1),
        amount: 10,
    };
    let (mut posted, mut dropped) = (0, 0);
    // Four records are written, each with a write and a sync, so the ninth never fails.
    for operation in 1..=9 {
        for seed in 0..50 {
            let mut c = Cluster::new(seed, 2);
            c.set_fuse(Some(operation));
            c.submit(transfer);
            let mut result = Ok(());
            while result.is_ok()
                && let Some(shard) = c.inboxes.iter().position(|i| !i.is_empty())
            {
                result = c.step(shard, 1);
            }
            assert_eq!(result.is_err(), operation <= 8);
            c.crash();
            c.set_fuse(None);
            c.start().unwrap();
            c.drain();
            c.check_settled();
            match c.shards[0].state().posted(transfer.id) {
                Some(_) => posted += 1,
                None => dropped += 1,
            }
            // Whatever happened, sending it again leaves it posted exactly once.
            c.submit(transfer);
            c.drain();
            c.check_settled();
            assert_eq!(
                c.shards[1]
                    .state()
                    .account(transfer.credit)
                    .unwrap()
                    .credits_posted,
                10
            );
        }
    }
    assert!(posted > 0 && dropped > 0);
}

/// The same id used from two shards must not let one transfer's abort release the other's hold.
#[test]
fn an_abort_only_releases_its_own_hold() {
    let mut c = Cluster::new(1, 3);
    let id = TransferId(5);
    let send = |from: usize| Transfer {
        id,
        debit: account(from, 0),
        credit: account(1, 1),
        amount: 10,
    };
    c.submit(send(0));
    c.submit(send(2));
    c.step(0, 1).unwrap(); // Both coordinators hold their debit.
    c.step(2, 1).unwrap();
    c.drain();
    c.check_settled();
    assert_eq!((c.acknowledged.len(), c.rejected), (1, 1));
}

/// A shard that stops must not leave clients of other shards waiting.
#[test]
fn a_stopped_peer_calls_off_undecided_transfers() {
    let mut c = Cluster::new(1, 2);
    let transfer = Transfer {
        id: TransferId(1),
        debit: account(0, 0),
        credit: account(1, 1),
        amount: 10,
    };
    c.submit(transfer);
    c.step(0, 1).unwrap();
    // Shard 1 logs its hold, then stops before its vote is sent.
    let prepare = c.inboxes[1].pop_front().unwrap();
    assert!(matches!(
        prepare,
        Input::Peer {
            message: PeerMessage::Prepare { .. },
            ..
        }
    ));
    c.shards[1].step([prepare], 0).unwrap();
    c.inboxes[0].push_back(Input::PeerStopped(ShardId(1)));
    c.submit(Transfer {
        id: TransferId(2),
        ..transfer
    });
    while !c.inboxes[0].is_empty() {
        c.step(0, 1).unwrap();
    }
    c.inboxes[1].clear(); // Nobody reads its mail.
    assert_eq!(c.rejected, 2);
    // After a restart, shard 1 asks about its hold and releases it.
    assert_eq!(c.shards[1].state().summary().pending_holds, 1);
    c.start().unwrap();
    c.drain();
    c.check_settled();
}

/// A late question about an aborted attempt must not be answered with a later attempt's success.
#[test]
fn a_question_about_an_old_attempt_gets_its_own_answer() {
    let mut c = Cluster::new(1, 2);
    let missing = account(1, 50);
    let transfer = Transfer {
        id: TransferId(1),
        debit: account(0, 0),
        credit: missing,
        amount: 10,
    };
    let first_hold = ACCOUNTS_PER_SHARD as u64 + 1;
    c.submit(transfer);
    c.drain();
    assert_eq!(c.rejected, 1);

    let request = Request::OpenAccount(Account {
        id: missing,
        ledger: LedgerCode(1),
        limit: BalanceLimit::None,
    });
    let input = Input::Client {
        reply_to: usize::MAX,
        request,
    };
    c.shards[1].step([input], 0).unwrap();
    c.submit(transfer);
    c.drain();
    c.check_settled();
    assert_eq!(c.acknowledged.len(), 1);

    let second_hold = first_hold + 2; // After the first attempt's hold and abort.
    for (hold, posted) in [(first_hold, false), (second_hold, true)] {
        let question = Input::Peer {
            from: ShardId(1),
            at: 0,
            message: PeerMessage::Query {
                hold,
                transfer: transfer.id,
            },
        };
        let outputs = c.shards[0].step([question], 0).unwrap();
        let [
            Output::Send {
                message: PeerMessage::Resolve { posted_at, .. },
                ..
            },
        ] = outputs.as_slice()
        else {
            panic!("{outputs:?}");
        };
        assert_eq!(posted_at.is_some(), posted);
    }
}

/// A retry can overtake the message that ends the attempt before it. The old hold must not count
/// against the account a second time.
#[test]
fn a_retry_replaces_the_hold_of_an_aborted_attempt() {
    let mut c = Cluster::new(1, 2);
    let limited = account(1, 3);
    c.submit(Transfer {
        id: TransferId(1),
        debit: limited,
        credit: account(1, 0),
        amount: 10,
    });
    c.drain();
    // This uses up all that `limited` can receive.
    let transfer = Transfer {
        id: TransferId(2),
        debit: account(0, 0),
        credit: limited,
        amount: 10,
    };
    c.submit(transfer);
    c.step(0, 1).unwrap();
    c.step(1, 1).unwrap(); // Shard 1 holds the credit, and then both shards restart.
    c.unanswered.clear();
    c.start().unwrap();
    assert_eq!(c.shards[1].state().summary().pending_holds, 1);

    c.submit(transfer);
    c.step(0, 1).unwrap(); // Shard 0 aborts, and prepares again before shard 1 has asked.
    c.drain();
    c.check_settled();
    assert_eq!((c.acknowledged.len(), c.rejected), (2, 0));
}

/// A shard that asks about an undecided attempt must hear about an abort too.
#[test]
fn a_shard_that_asked_hears_about_an_abort() {
    let mut c = Cluster::new(1, 2);
    c.submit(Transfer {
        id: TransferId(1),
        debit: account(0, 0),
        credit: account(1, 1),
        amount: 10,
    });
    c.step(0, 1).unwrap();
    let hold = ACCOUNTS_PER_SHARD as u64 + 1;
    let question = Input::Peer {
        from: ShardId(1),
        at: 0,
        message: PeerMessage::Query {
            hold,
            transfer: TransferId(1),
        },
    };
    assert!(c.shards[0].step([question], 0).unwrap().is_empty());
    let outputs = c.shards[0]
        .step([Input::PeerStopped(ShardId(1))], 0)
        .unwrap();
    assert!(outputs.iter().any(|o| matches!(
        o,
        Output::Send {
            to: ShardId(1),
            message: PeerMessage::Resolve {
                posted_at: None,
                ..
            },
            ..
        }
    )));
}
