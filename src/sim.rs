//! Crash tests on a simulated disk.
//!
//! The simulation runs several shards on one thread with a seeded random schedule. It stops all of
//! them in the middle of a random disk operation, then loses or damages whatever was not synced.
//! That covers power loss, which killing a real process can't. A failure prints its seed.

mod copies;
mod cuts;
mod network;
mod rows;

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::actor::read_scan;
use crate::log::{Log, LogIdentity};
use crate::pace::Pace;
use crate::question::Answer;
use crate::record::{Attempt, Entry, Record};
use crate::shard::{Input, Output, PeerMessage, Scope, Shard};
use crate::sql::select::{Running, Scan};
use crate::sql::value::Value;
use crate::state::State;
use crate::storage::{Directory, Storage, StorageError, StoredFile};
use crate::store::Direction;
use crate::types::*;

mod faults;

type Fuse = Option<Arc<Countdown>>;

/// What fails when a [`Countdown`] ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    /// Everything, because the machine stops.
    Crash,
    /// One read
    Read,
    /// One change of a file or of the directory, or one sync
    Write,
    /// All new data, but syncs still work.
    FullDisk,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    Read,
    Write,
    Truncate,
    Sync,
}

struct Countdown {
    fault: Fault,
    /// How many operations are left until the first one that fails. Only those count that can fail.
    left: AtomicU64,
}

impl Countdown {
    fn new(fault: Fault, operations: u64) -> Fuse {
        let left = AtomicU64::new(operations);
        Some(Arc::new(Self { fault, left }))
    }

    fn has_ended(&self) -> bool {
        self.left.load(Ordering::Relaxed) == 0
    }
}

/// Counts one operation, and fails if its time has come.
fn burn(fuse: &Fuse, operation: Operation) -> io::Result<()> {
    let Some(fuse) = fuse else {
        return Ok(());
    };
    let counts = match fuse.fault {
        Fault::Crash | Fault::Write => operation != Operation::Read,
        Fault::Read => operation == Operation::Read,
        Fault::FullDisk => operation == Operation::Write,
    };
    let left = fuse.left.load(Ordering::Relaxed);
    let only_once = matches!(fuse.fault, Fault::Read | Fault::Write);
    if !counts || left == 0 && only_once {
        return Ok(());
    }
    fuse.left.store(left.saturating_sub(1), Ordering::Relaxed);
    if left > 1 {
        return Ok(());
    }
    Err(match fuse.fault {
        Fault::FullDisk => io::ErrorKind::StorageFull.into(),
        fault => io::Error::other(format!("{fault:?}")),
    })
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Default)]
struct Disk {
    bytes: Vec<u8>,
    synced: usize,
    /// What a failed sync did not write. The operating system forgets that these bytes are not on
    /// disk, so later syncs succeed without them. Reads still find them, until the power is lost.
    /// As on ext4, writing them again doesn't help. Only cutting them off does.
    forgotten: Range<usize>,
    /// Shared by every disk of a machine.
    fuse: Fuse,
}

#[derive(Clone, Default)]
pub(crate) struct MemDisk(Arc<Mutex<Disk>>);

impl MemDisk {
    pub fn with_bytes(bytes: Vec<u8>) -> Self {
        let synced = bytes.len();
        Self(Arc::new(Mutex::new(Disk {
            bytes,
            synced,
            ..Disk::default()
        })))
    }

    pub fn bytes(&self) -> Vec<u8> {
        lock(&self.0).bytes.clone()
    }

    /// Keeps a random part of the unsynced bytes and may damage it.
    fn lose_power(&self, rng: &mut Rng) {
        let mut disk = lock(&self.0);
        let forgotten = std::mem::take(&mut disk.forgotten);
        if rng.below(4) > 0 {
            disk.bytes[forgotten].fill(0);
        }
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

    /// Takes back what was written, although it was synced.
    fn cut(&self, len: usize) {
        let mut disk = lock(&self.0);
        disk.bytes.truncate(len);
        disk.synced = len;
        disk.forgotten = 0..0;
    }
}

impl Storage for MemDisk {
    fn len(&self) -> io::Result<u64> {
        Ok(lock(&self.0).bytes.len() as u64)
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let disk = lock(&self.0);
        burn(&disk.fuse, Operation::Read)?;
        let offset = offset as usize;
        buf.copy_from_slice(&disk.bytes[offset..offset + buf.len()]);
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut disk = lock(&self.0);
        let result = burn(&disk.fuse, Operation::Write);
        let written = match &disk.fuse {
            // A part of it still fits. How much is as good as random.
            Some(fuse) if result.is_err() && fuse.fault != Fault::Crash => {
                crc32fast::hash(bytes) as usize % (bytes.len() + 1)
            }
            _ => bytes.len(),
        };
        disk.bytes.extend(&bytes[..written]);
        result
    }

    fn rewrite(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let disk = lock(&self.0);
        assert_eq!(disk.bytes[offset as usize..][..bytes.len()], *bytes);
        burn(&disk.fuse, Operation::Write)
    }

    fn sync(&mut self) -> io::Result<()> {
        let mut disk = lock(&self.0);
        let result = burn(&disk.fuse, Operation::Sync);
        if result.is_err() {
            if disk.fuse.as_ref().is_some_and(|f| f.fault == Fault::Crash) {
                return result;
            }
            let start = match disk.forgotten.is_empty() {
                true => disk.synced,
                false => disk.forgotten.start.min(disk.synced),
            };
            disk.forgotten = start..disk.bytes.len();
        }
        disk.synced = disk.bytes.len();
        result
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        let mut disk = lock(&self.0);
        burn(&disk.fuse, Operation::Truncate)?;
        disk.bytes.truncate(len as usize);
        disk.synced = disk.synced.min(len as usize);
        disk.forgotten.end = disk.forgotten.end.min(len as usize);
        disk.forgotten.start = disk.forgotten.start.min(len as usize);
        Ok(())
    }
}

type Files = BTreeMap<String, MemDisk>;

#[derive(Clone)]
enum Change {
    Put(String, MemDisk),
    Rename(String, String),
    Remove(String),
}

impl Change {
    /// Does nothing and returns false if a file that it needs is missing.
    fn apply(self, files: &mut Files) -> bool {
        match self {
            Self::Put(name, file) => {
                files.insert(name, file);
                true
            }
            Self::Rename(from, to) => match files.remove(&from) {
                Some(file) => {
                    files.insert(to, file);
                    true
                }
                None => false,
            },
            Self::Remove(name) => files.remove(&name).is_some(),
        }
    }
}

#[derive(Default)]
struct Names {
    files: Files,
    /// The files at the last sync, and the changes since then.
    synced: Files,
    unsynced: Vec<Change>,
    fuse: Fuse,
}

/// A directory in memory. A crash can undo any of the changes since the last sync, and keep others
/// that were made later.
#[derive(Clone, Default)]
pub(crate) struct MemDirectory(Arc<Mutex<Names>>);

impl MemDirectory {
    fn change(&self, change: Change) -> io::Result<()> {
        let mut names = lock(&self.0);
        burn(&names.fuse, Operation::Write)?;
        names.unsynced.push(change.clone());
        if change.apply(&mut names.files) {
            Ok(())
        } else {
            Err(io::ErrorKind::NotFound.into())
        }
    }

    fn lose_power(&self, rng: &mut Rng) {
        let mut names = lock(&self.0);
        let names = &mut *names;
        names.files = names.synced.clone();
        let kept_of_four = rng.below(5);
        for change in names.unsynced.drain(..) {
            if rng.below(4) < kept_of_four {
                change.apply(&mut names.files);
            }
        }
        names.synced = names.files.clone();
        for file in names.files.values() {
            file.lose_power(rng);
        }
    }

    fn set_fuse(&self, fuse: &Fuse) {
        let mut names = lock(&self.0);
        names.fuse = fuse.clone();
        for file in names.files.values() {
            lock(&file.0).fuse = fuse.clone();
        }
    }

    /// Lets this many operations succeed. For tests of the store alone.
    pub fn fail_after(&self, operations: Option<u64>) {
        self.set_fuse(&operations.and_then(|n| Countdown::new(Fault::Crash, n)));
    }

    pub fn lose_power_with(&self, seed: u64) {
        self.lose_power(&mut Rng(seed));
    }

    /// The content of all files.
    pub fn contents(&self) -> BTreeMap<String, Vec<u8>> {
        let names = lock(&self.0);
        let files = names.files.iter().map(|(n, f)| (n.clone(), f.bytes()));
        files.collect()
    }

    pub fn with_contents(contents: BTreeMap<String, Vec<u8>>) -> Self {
        let files = contents.into_iter();
        let files = files.map(|(name, bytes)| (name, MemDisk::with_bytes(bytes)));
        let files: Files = files.collect();
        Self(Arc::new(Mutex::new(Names {
            synced: files.clone(),
            files,
            ..Names::default()
        })))
    }
}

impl Directory for MemDirectory {
    fn list(&self) -> io::Result<Vec<String>> {
        Ok(lock(&self.0).files.keys().cloned().collect())
    }

    fn create(&self, name: &str) -> io::Result<StoredFile> {
        let file = MemDisk::default();
        lock(&file.0).fuse = lock(&self.0).fuse.clone();
        self.change(Change::Put(name.into(), file.clone()))?;
        Ok(Box::new(file))
    }

    fn open(&self, name: &str) -> io::Result<StoredFile> {
        let file = lock(&self.0).files.get(name).cloned();
        Ok(Box::new(file.ok_or(io::ErrorKind::NotFound)?))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.change(Change::Rename(from.into(), to.into()))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.change(Change::Remove(name.into()))
    }

    fn sync(&self) -> io::Result<()> {
        let mut names = lock(&self.0);
        burn(&names.fuse, Operation::Sync)?;
        names.synced = names.files.clone();
        names.unsynced.clear();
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

/// Accounts and transfer ids are made with `on_shard`, so their last 16 bits are the shard itself.
fn shard_of(id: AccountId) -> ShardId {
    id.shard(u16::MAX)
}

fn transfer_id(shard: usize, local: u128) -> TransferId {
    TransferId(account(shard, local).0)
}

fn one(transfer: Transfer) -> Transaction {
    let mut transaction = Transaction::new();
    transaction.transfer(transfer);
    transaction
}

fn transfers(transaction: &Transaction) -> impl Iterator<Item = &Transfer> {
    transaction.writes.iter().filter_map(|w| match w {
        Write::Transfer(t) => Some(t),
        _ => None,
    })
}

/// What a read returned, or `None` if the disk failed. No other error is possible.
fn unless_failed<T>(result: Result<T, StorageError>) -> Option<T> {
    match result {
        Ok(found) => Some(found),
        Err(StorageError::Io(_)) => None,
        Err(e) => panic!("{e}"),
    }
}

struct Cluster {
    rng: Rng,
    now: u64,
    disks: Vec<MemDisk>,
    /// The directories of the shards' stores.
    directories: Vec<MemDirectory>,
    /// The shards write to their stores whenever they have taken in this much.
    memory: usize,
    shards: Vec<Shard<MemDisk, Token>>,
    inboxes: Vec<VecDeque<Input<Token>>>,
    recovered: Vec<bool>,
    /// Goes up when a shard is replaced.
    epochs: Vec<u64>,
    sent: Vec<Transaction>,
    unanswered: HashMap<Token, Transaction>,
    answers: HashMap<Token, Result<CommitReceipt, Reject>>,
    /// Transfers that a client was told are final, with the time it was given.
    acknowledged: HashMap<TransferId, (Transfer, u64)>,
    rejected: usize,
    /// Reads that ran and saw everything they should.
    reads: Arc<AtomicUsize>,
    /// What reads of the past have returned. It must stay true.
    past: Arc<Mutex<Vec<(AccountId, u64, Totals)>>>,
    crashes: usize,
}

const ACCOUNTS_PER_SHARD: u128 = 4;

fn account(shard: usize, local: u128) -> AccountId {
    AccountId(local << 16).on_shard(ShardId(shard as u16))
}

fn open_account(id: AccountId, limit: BalanceLimit) -> Input<Token> {
    let mut transaction = Transaction::new();
    transaction.open_account(Account {
        id,
        ledger: LedgerCode(1),
        limit,
    });
    Input::Commit {
        reply_to: usize::MAX,
        transaction,
    }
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
        // Enough that nothing is written to a store.
        Self::with_memory(seed, shard_count, 1 << 20)
    }

    fn with_memory(seed: u64, shard_count: usize, memory: usize) -> Self {
        let mut c = Self {
            rng: Rng(seed),
            now: 1_000,
            disks: (0..shard_count).map(|_| MemDisk::default()).collect(),
            directories: (0..shard_count).map(|_| MemDirectory::default()).collect(),
            memory,
            shards: Vec::new(),
            inboxes: Vec::new(),
            recovered: Vec::new(),
            epochs: vec![1; shard_count],
            sent: Vec::new(),
            unanswered: HashMap::new(),
            answers: HashMap::new(),
            acknowledged: HashMap::new(),
            rejected: 0,
            reads: Arc::default(),
            past: Arc::default(),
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
                let input = open_account(account(i, local), limit);
                shard.step([input], 0).unwrap();
            }
        }
        c
    }

    fn open(&self, i: usize) -> Result<Shard<MemDisk, Token>, StorageError> {
        let mut shard = Shard::open(
            self.disks[i].clone(),
            Box::new(self.directories[i].clone()),
            &self.identity(i),
            self.memory,
        )?;
        shard.set_epoch(self.epochs[i])?;
        shard.set_first_pace(|| Pace::rows(1));
        Ok(shard)
    }

    /// Opens every shard. Each one recovers when it first runs, so requests and messages can reach
    /// a shard while another still has holds from before the crash. In one process `Ledger::open`
    /// prevents that, but separate machines will restart at different times.
    fn start(&mut self) -> Result<(), StorageError> {
        self.shards.clear();
        self.inboxes = self.disks.iter().map(|_| VecDeque::new()).collect();
        for i in 0..self.disks.len() {
            let shard = self.open(i)?;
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
                Output::Reply { to, result } => {
                    let sent = self.unanswered.remove(&to).expect("one reply per request");
                    self.answers.insert(to, result.clone());
                    self.on_reply(&sent, result);
                }
            }
        }
    }

    fn on_reply(&mut self, sent: &Transaction, result: Result<CommitReceipt, Reject>) {
        let receipt = match result {
            Ok(receipt) => receipt,
            // Says nothing about an earlier request with the same transfers or changes.
            Err(Reject::ShardUnavailable(_) | Reject::RowChanged(_) | Reject::AlreadyExists(_)) => {
                self.rejected += 1;
                return;
            }
            Err(e) => {
                let known = transfers(sent)
                    .filter(|t| self.acknowledged.get(&t.id).is_some_and(|(a, _)| a == *t));
                assert!(
                    known.count() < transfers(sent).count(),
                    "a posted transaction was rejected: {e}"
                );
                self.rejected += 1;
                return;
            }
        };
        let earlier: HashMap<_, _> = receipt
            .duplicates
            .iter()
            .map(|d| (d.index, d.posted_at))
            .collect();
        for (index, write) in sent.writes.iter().enumerate() {
            if let Write::Transfer(t) = write {
                let at = earlier.get(&index).copied();
                let entry = (*t, at.unwrap_or(receipt.posted_at));
                let first = self.acknowledged.entry(t.id).or_insert(entry);
                assert_eq!(*first, entry, "a retry got a different answer");
            }
        }
    }

    fn submit(&mut self, transaction: Transaction) {
        let token = self.sent.len();
        self.sent.push(transaction.clone());
        self.unanswered.insert(token, transaction.clone());
        let shard = transaction.coordinator(self.disks.len() as u16);
        self.inboxes[shard.0 as usize].push_back(Input::Commit {
            reply_to: token,
            transaction,
        });
    }

    /// Asks for an account or a transfer. The answer must include everything confirmed so far.
    fn submit_read(&mut self) {
        let known: BTreeMap<_, _> = self.acknowledged.iter().collect();
        if known.is_empty() {
            return;
        }
        let i = self.rng.below(known.len() as u64) as usize;
        let transfer = known.into_values().nth(i).unwrap().0;
        let reads = Arc::clone(&self.reads);
        if self.rng.below(2) == 0 {
            self.inboxes[shard_of(AccountId(transfer.id.0)).0 as usize].push_back(Input::Read {
                scope: Scope::Transfer(transfer.id),
                run: Box::new(move |state: Result<&State, ShardId>, _: &Pace| {
                    let Ok(state) = state else { return None }; // It needed a shard that has stopped.
                    let found = unless_failed(state.transfer(transfer.id))?;
                    assert_eq!(found.unwrap().transfer, transfer, "a read missed it");
                    reads.fetch_add(1, Ordering::Relaxed);
                    None
                }),
            });
            return;
        }
        let id = transfer.credit;
        if self.rng.below(2) == 0 {
            // Another transaction may still be on its way to the same account.
            let at = self.acknowledged[&transfer.id].1;
            let past = Arc::clone(&self.past);
            self.inboxes[shard_of(id).0 as usize].push_back(Input::Read {
                scope: Scope::Past(id, at),
                run: Box::new(move |state: Result<&State, ShardId>, _: &Pace| {
                    let Ok(state) = state else { return None }; // It needed a shard that has stopped.
                    let totals = unless_failed(state.totals_at(id, at))?;
                    lock(&past).push((id, at, totals.unwrap()));
                    reads.fetch_add(1, Ordering::Relaxed);
                    None
                }),
            });
            return;
        }
        let confirmed: u128 = self
            .acknowledged
            .values()
            .filter(|(t, _)| t.credit == id)
            .map(|(t, _)| t.amount)
            .sum();
        self.inboxes[shard_of(id).0 as usize].push_back(Input::Read {
            scope: Scope::Account(id),
            run: Box::new(move |state: Result<&State, ShardId>, _: &Pace| {
                let Ok(state) = state else { return None }; // It needed a shard that has stopped.
                let a = state.account(id).unwrap();
                assert!(a.credits_posted >= confirmed, "a read missed a transfer");
                reads.fetch_add(1, Ordering::Relaxed);
                None
            }),
        });
    }

    fn random_transaction(&mut self) -> Transaction {
        if !self.sent.is_empty() && self.rng.below(4) == 0 {
            // A client that lost its answer sends the same transaction again.
            let i = self.rng.below(self.sent.len() as u64) as usize;
            return self.sent[i].clone();
        }
        let mut transaction = Transaction::new();
        let shards = self.disks.len() as u64;
        let unique = 1_000 + 10 * self.sent.len() as u128;
        if self.rng.below(5) == 0 {
            // Opens an account, funds it and spends some of that, all at once.
            let shard = self.rng.below(shards) as usize;
            let new = account(shard, unique);
            transaction.open_account(Account {
                id: new,
                ledger: LedgerCode(1),
                limit: BalanceLimit::DebitsWithinCredits,
            });
            let mut transfer = self.random_transfer(unique);
            (transfer.credit, transfer.amount) = (new, 50);
            transaction.transfer(transfer);
            let mut transfer = self.random_transfer(unique + 1);
            // Sometimes that is more than it has.
            (transfer.debit, transfer.amount) = (new, 20 + self.rng.below(40) as u128);
            transaction.transfer(transfer);
        }
        for n in 0..self.rng.below(3) + u64::from(transaction.is_empty()) {
            let transfer = self.random_transfer(unique + 2 + u128::from(n));
            transaction.transfer(transfer);
        }
        if self.rng.below(3) == 0 {
            let key = RowKey {
                table: 0,
                place: self.rng.below(shards) as u16,
                key: unique.to_le_bytes().into(),
            };
            let value = Arc::from(*b"order");
            // The first write decides which shard coordinates.
            let at = self.rng.below(2) as usize * transaction.len();
            let row = Write::InsertRow { key, value };
            transaction.writes.insert(at, row);
        }
        transaction
    }

    fn random_transfer(&mut self, unique: u128) -> Transfer {
        let shards = self.disks.len() as u64;
        // Reusing an id for a different transfer is a client's mistake that must do no harm.
        let reused = if self.rng.below(20) == 0 && !self.sent.is_empty() {
            let i = self.rng.below(self.sent.len() as u64) as usize;
            transfers(&self.sent[i]).next().map(|t| t.id)
        } else {
            None
        };
        let id_shard = self.rng.below(shards) as usize;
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
            id: reused.unwrap_or(transfer_id(id_shard, unique)),
            amount: u128::from(self.rng.below(100)),
        }
    }

    /// Lets one shard handle part of its inbox.
    fn step(&mut self, shard: usize, limit: u64) -> Result<(), StorageError> {
        if !self.recovered[shard] {
            self.shards[shard].recover()?;
            let outputs = self.shards[shard].confirm();
            self.recovered[shard] = true;
            self.deliver(shard, outputs);
        }
        self.handle(shard, limit)?;
        let outputs = self.shards[shard].confirm();
        self.check_limits(shard);
        self.deliver(shard, outputs);
        self.shards[shard].maintain()?;
        while self.shards[shard].has_work() && self.rng.below(3) == 0 {
            self.shards[shard].work()?;
        }
        while self.shards[shard].is_reading() && self.rng.below(3) > 0 {
            self.shards[shard].read_on(&Pace::rows(1 + self.rng.below(3) as u32));
        }
        Ok(())
    }

    /// Lets one shard handle part of its inbox, but doesn't confirm that.
    fn handle(&mut self, shard: usize, limit: u64) -> Result<(), StorageError> {
        let available = self.inboxes[shard].len();
        let n = available.min(1 + self.rng.below(limit) as usize);
        let inputs: Vec<_> = self.inboxes[shard].drain(..n).collect();
        // Wall clocks sometimes go back, and each shard's is off by a different amount.
        self.now = self.now + self.rng.below(50) - 10;
        self.shards[shard].handle(inputs, self.now + 5_000 * shard as u64)
    }

    fn check_limits(&self, shard: usize) {
        for a in self.shards[shard].state().accounts() {
            let within = match a.account.limit {
                BalanceLimit::None => true,
                BalanceLimit::DebitsWithinCredits => a.debits_posted <= a.credits_posted,
                BalanceLimit::CreditsWithinDebits => a.credits_posted <= a.debits_posted,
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
        for (disk, directory) in self.disks.iter().zip(&self.directories) {
            disk.lose_power(&mut self.rng);
            directory.lose_power(&mut self.rng);
        }
    }

    fn set_fuse(&mut self, operations: Option<u64>) {
        let fuse = operations.and_then(|n| Countdown::new(Fault::Crash, n));
        for shard in 0..self.disks.len() {
            self.set_shard_fuse(shard, &fuse);
        }
    }

    fn set_shard_fuse(&self, shard: usize, fuse: &Fuse) {
        lock(&self.disks[shard].0).fuse = fuse.clone();
        self.directories[shard].set_fuse(fuse);
    }

    /// Runs random traffic until the fuse stops the machine.
    fn run_until_crash(&mut self) {
        let operations = 1 + self.rng.below(120);
        self.set_fuse(Some(operations));
        let mut result = self.start();
        while result.is_ok() {
            match self.rng.below(5) {
                0 | 1 => {
                    let transaction = self.random_transaction();
                    self.submit(transaction);
                }
                2 => self.submit_read(),
                _ => {
                    let shard = self.rng.below(self.shards.len() as u64) as usize;
                    result = self.step(shard, 6);
                }
            }
        }
        assert!(
            matches!(result, Err(StorageError::Io(_))),
            "{:?}",
            result.err()
        );
        self.crash();
        self.set_fuse(None);
    }

    fn drain(&mut self) {
        for shard in 0..self.shards.len() {
            self.step(shard, 64).unwrap();
        }
        loop {
            while let Some(shard) = self.inboxes.iter().position(|i| !i.is_empty()) {
                self.step(shard, 64).unwrap();
            }
            if !self.shards.iter().any(|s| s.is_resting()) {
                break;
            }
            for shard in 0..self.shards.len() {
                self.remind(shard).unwrap();
            }
        }
        for shard in &mut self.shards {
            while shard.is_reading() {
                shard.read_on(&Pace::to_the_end());
            }
        }
    }

    /// A transaction across shards must become final after all of its holds, or a consistent read
    /// between them could miss it.
    fn check_timestamps(&self) {
        let mut held = HashMap::<Attempt, u64>::new();
        let mut posted = Vec::new();
        for (i, disk) in self.disks.iter().enumerate() {
            let own = |number| Attempt {
                coordinator: ShardId(i as u16),
                number,
            };
            let mut note_hold = |attempt, at: u64| {
                let latest = held.entry(attempt).or_default();
                *latest = at.max(*latest);
            };
            Log::open(
                MemDisk::with_bytes(disk.bytes()),
                &self.identity(i),
                None,
                &mut |_, e: &Entry| match e.record {
                    Record::Held { attempt, .. } => note_hold(attempt, e.at),
                    Record::Decided { attempt, .. } => posted.push((own(attempt), e.at)),
                    Record::Posted { attempt, posted_at } => {
                        assert!(e.at > posted_at);
                        posted.push((attempt, posted_at));
                    }
                    _ => {}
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

    /// Checks a cluster with no work left against the transactions alone.
    fn check_settled(&self) {
        assert!(self.unanswered.is_empty(), "a client never got its answer");

        // Collect the transfers, with the shards that have each one.
        let mut posted = BTreeMap::<TransferId, (Transfer, u64, BTreeSet<ShardId>)>::new();
        for (i, shard) in self.shards.iter().enumerate() {
            assert_eq!(shard.state().summary().pending_holds, 0, "a hold was left");
            for p in shard.state().transfers(None).unwrap().map(Result::unwrap) {
                let entry = posted.entry(p.transfer.id).or_insert((
                    p.transfer,
                    p.posted_at,
                    BTreeSet::new(),
                ));
                assert_eq!(
                    (entry.0, entry.1),
                    (p.transfer, p.posted_at),
                    "the shards disagree"
                );
                entry.2.insert(ShardId(i as u16));
            }
        }
        self.check_timestamps();
        let mut expected = HashMap::<AccountId, (u128, u128)>::new();
        for (transfer, _, on) in posted.values() {
            let parts = [transfer.debit, transfer.credit, AccountId(transfer.id.0)];
            assert_eq!(
                *on,
                parts.map(shard_of).into(),
                "{transfer:?} is only partly posted"
            );
            expected.entry(transfer.debit).or_default().0 += transfer.amount;
            expected.entry(transfer.credit).or_default().1 += transfer.amount;
        }
        self.check_whole(&posted);
        for (id, (transfer, at)) in &self.acknowledged {
            let found = posted.get(id).map(|p| (p.0, p.1));
            assert_eq!(found, Some((*transfer, *at)), "an answer was taken back");
        }
        for shard in &self.shards {
            for a in shard.state().accounts() {
                let want = expected.get(&a.account.id).copied().unwrap_or_default();
                assert_eq!((a.debits_posted, a.credits_posted), want, "{a:?}");
                assert_eq!((a.debits_pending, a.credits_pending), (0, 0));
            }
        }
        self.check_histories(&posted);
    }

    /// Compares each account's history with a sorted list of all transfers.
    fn check_histories(&self, posted: &BTreeMap<TransferId, (Transfer, u64, BTreeSet<ShardId>)>) {
        let mut expected = BTreeMap::<AccountId, Vec<PostedTransfer>>::new();
        for (transfer, posted_at, _) in posted.values() {
            for id in [transfer.debit, transfer.credit] {
                expected.entry(id).or_default().push(PostedTransfer {
                    transfer: *transfer,
                    posted_at: *posted_at,
                });
            }
        }
        let mut totals_at = BTreeMap::<(AccountId, u64), Totals>::new();
        for shard in &self.shards {
            let state = shard.state();
            for a in state.accounts() {
                let id = a.account.id;
                let read = |first, last, direction| -> Vec<_> {
                    let history = state.history(id, first, last, direction);
                    history.map(Result::unwrap).collect()
                };
                let all = read(0, u64::MAX, Direction::Ascending);
                let mut totals = Totals::default();
                for entry in &all {
                    let t = &entry.transfer.transfer;
                    totals.debits_posted += if t.debit == id { t.amount } else { 0 };
                    totals.credits_posted += if t.credit == id { t.amount } else { 0 };
                    assert_eq!(entry.totals, totals, "wrong totals in the history of {id}");
                    totals_at.insert((id, entry.transfer.posted_at), totals);
                }
                let mut found: Vec<_> = all.iter().map(|e| e.transfer).collect();
                assert!(found.is_sorted_by_key(|t| t.posted_at));
                let mut want = expected.remove(&id).unwrap_or_default();
                let key = |t: &PostedTransfer| (t.posted_at, t.transfer.id);
                found.sort_by_key(key);
                want.sort_by_key(key);
                assert_eq!(found, want, "the history of {id} is wrong");

                // Any part of it, in both directions.
                if let (Some(a), Some(b)) = (all.get(all.len() / 3), all.get(all.len() / 2)) {
                    let (first, last) = (a.transfer.posted_at, b.transfer.posted_at);
                    let mut part = all.clone();
                    part.retain(|e| (first..=last).contains(&e.transfer.posted_at));
                    assert_eq!(read(first, last, Direction::Ascending), part);
                    part.reverse();
                    assert_eq!(read(first, last, Direction::Descending), part);
                    let before = state.totals_at(id, first - 1).unwrap();
                    let earlier = totals_at.range((id, 0)..(id, first)).next_back();
                    let want = (a_opened(state, id) < first)
                        .then(|| earlier.map(|(_, t)| *t).unwrap_or_default());
                    assert_eq!(before, want);
                }
            }
        }
        assert!(expected.is_empty());
        for (id, at, totals) in lock(&self.past).iter() {
            assert_eq!(totals_at[&(*id, *at)], *totals, "the past of {id} changed");
        }
    }
}

fn a_opened(state: &State, id: AccountId) -> u64 {
    state.account(id).unwrap().opened_at
}

impl Cluster {
    /// Every transaction must be posted as a whole or not at all.
    fn check_whole(&self, posted: &BTreeMap<TransferId, (Transfer, u64, BTreeSet<ShardId>)>) {
        let mut users = HashMap::<TransferId, Vec<&Transaction>>::new();
        for transaction in &self.sent {
            for t in transfers(transaction) {
                let users = users.entry(t.id).or_default();
                if !users.contains(&transaction) {
                    users.push(transaction);
                }
            }
        }
        for (transfer, ..) in posted.values() {
            let sent = users[&transfer.id]
                .iter()
                .any(|u| transfers(u).any(|t| t == transfer));
            assert!(sent, "nobody sent {transfer:?}");
        }
        for transaction in &self.sent {
            // If an id is also in another transaction, that one may have posted its transfer.
            if transfers(transaction).any(|t| users[&t.id].len() > 1) {
                continue;
            }
            let times: BTreeSet<Option<u64>> = transfers(transaction)
                .map(|t| posted.get(&t.id).map(|p| p.1))
                .collect();
            assert!(times.len() <= 1, "{transaction:?} is only partly posted");
            if times.is_empty() {
                continue; // It has no transfers to compare with.
            }
            for write in &transaction.writes {
                let made_at = match write {
                    Write::OpenAccount(a) => {
                        let shard = &self.shards[shard_of(a.id).0 as usize];
                        shard.state().account(a.id).map(|a| a.opened_at)
                    }
                    Write::InsertRow { key, .. } => {
                        let shard = &self.shards[key.place as usize];
                        shard.state().row(key).unwrap().map(|r| r.posted_at)
                    }
                    _ => continue,
                };
                assert_eq!(BTreeSet::from([made_at]), times, "{transaction:?}");
            }
        }
    }
}

/// The seeds to try. Follows the same variables as `tests/common`.
fn seeds(count: u64) -> Range<u64> {
    let number = |name| std::env::var(name).ok().map(|n| n.parse::<u64>().unwrap());
    let first = number("PONEGLYPH_TEST_SEED").unwrap_or(0);
    first..first + count * number("PONEGLYPH_TEST_SCALE").unwrap_or(1)
}

#[test]
fn random_crashes_never_lose_or_repeat_a_transfer() {
    let (mut acknowledged, mut cross_shard, mut rejected, mut crashes) = (0, 0, 0, 0);
    let (mut several, mut reads, mut rows, mut runs) = (0, 0, 0, 0);
    for seed in seeds(400) {
        let shards = 1 + seed as usize % 4;
        println!("seed {seed}"); // Shown only if the test fails.
        // From a few transfers to a few hundred.
        let mut c = Cluster::with_memory(seed, shards, 500 << (seed % 8));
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
            let transaction = c.random_transaction();
            c.submit(transaction);
            c.submit_read();
        }
        c.drain();
        c.check_settled();
        c.check_cuts();

        // Opening the store, or making it again from the log, must give exactly the state that the
        // live shards built.
        for (i, live) in c.shards.iter().enumerate() {
            let files = c.directories[i].contents();
            runs = runs.max(files.keys().filter(|n| n.ends_with(".run")).count());
            for files in [files, BTreeMap::new()] {
                let log = MemDisk::with_bytes(c.disks[i].bytes());
                let directory = Box::new(MemDirectory::with_contents(files));
                let reopened =
                    Shard::<_, Token>::open(log, directory, &c.identity(i), c.memory).unwrap();
                assert!(reopened.state().contents() == live.state().contents());
            }
        }
        acknowledged += c.acknowledged.len();
        cross_shard += c
            .acknowledged
            .values()
            .filter(|(t, _)| shard_of(t.debit) != shard_of(t.credit))
            .count();
        rejected += c.rejected;
        crashes += c.crashes;
        reads += c.reads.load(Ordering::Relaxed);
        let states = c.shards.iter().map(|s| s.state());
        rows += states
            .map(|s| {
                s.rows(0, &RowRange::default(), Direction::Ascending)
                    .unwrap()
                    .count()
            })
            .sum::<usize>();
        several += c
            .sent
            .iter()
            .filter(|t| t.len() > 1 && transfers(t).all(|t| c.acknowledged.contains_key(&t.id)))
            .count();
    }
    println!("{crashes} crashes, {acknowledged} transfers, {cross_shard} cross-shard");
    println!("{several} transactions with several writes, {rejected} rejected, {reads} reads");
    println!("{rows} rows, up to {runs} runs");
    // Guards against a change that quietly stops the simulation from testing anything.
    assert!(crashes >= 4_000 && cross_shard > 10_000 && rejected > 1_000);
    assert!(several > 5_000 && reads > 5_000 && rows > 2_000 && runs > 5);
}

/// Crashes one cross-shard transfer at every disk operation, with every mix of what survives.
#[test]
fn a_cross_shard_transfer_is_whole_after_a_crash_at_any_point() {
    let transfer = Transfer {
        id: transfer_id(0, 1),
        debit: account(0, 0),
        credit: account(1, 1),
        amount: 10,
    };
    // Three records are written, each with a write and a sync. The first attempt after a restart also
    // needs a record for its number.
    let operations = [(true, 8), (false, 6)];
    let cases = operations.map(|(is_first, last)| (1..=last + 1).map(move |o| (is_first, last, o)));
    let (mut posted, mut dropped) = (0, 0);
    for (is_first, last, operation) in cases.into_iter().flatten() {
        for seed in 0..50 {
            let mut c = Cluster::new(seed, 2);
            if !is_first {
                c.submit(one(Transfer {
                    id: transfer_id(0, 2),
                    credit: account(1, 2),
                    ..transfer
                }));
                c.drain();
            }
            c.set_fuse(Some(operation));
            c.submit(one(transfer));
            let mut result = Ok(());
            while result.is_ok()
                && let Some(shard) = c.inboxes.iter().position(|i| !i.is_empty())
            {
                result = c.step(shard, 1);
            }
            assert_eq!(result.is_err(), operation <= last);
            c.crash();
            c.set_fuse(None);
            c.start().unwrap();
            c.drain();
            c.check_settled();
            match c.shards[0].state().transfer(transfer.id).unwrap() {
                Some(_) => posted += 1,
                None => dropped += 1,
            }
            // Whatever happened, sending it again leaves it posted exactly once.
            c.submit(one(transfer));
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

/// Two transactions that share ids can each hold what the other needs. They must not both post, and
/// neither may be left half done or waiting.
#[test]
fn transactions_that_share_ids_do_not_mix() {
    for seed in 0..50 {
        let mut c = Cluster::new(seed, 3);
        let transfer = |id, amount| Transfer {
            id,
            debit: account(2, 0),
            credit: account(1, 1),
            amount,
        };
        let ids = [transfer_id(0, 5), transfer_id(1, 5)];
        for (amount, ids) in [(10, ids), (20, [ids[1], ids[0]])] {
            let mut transaction = Transaction::new();
            for id in ids {
                transaction.transfer(transfer(id, amount));
            }
            c.submit(transaction);
        }
        c.step(0, 1).unwrap(); // Both coordinators hold their own part.
        c.step(1, 1).unwrap();
        while c.inboxes.iter().any(|i| !i.is_empty()) {
            let shard = c.rng.below(3) as usize;
            c.step(shard, 1).unwrap();
        }
        c.check_settled();
        assert_eq!((c.acknowledged.len(), c.rejected), (2, 1));
        // Sent again, both get the same answer as before.
        for i in 0..2 {
            let again = c.sent[i].clone();
            c.submit(again);
        }
        c.drain();
        c.check_settled();
        assert_eq!((c.acknowledged.len(), c.rejected), (2, 2));
    }
}

/// A transaction can include changes that were already made by another one.
#[test]
fn duplicates_are_left_out_and_the_rest_posts() {
    let mut c = Cluster::new(1, 3);
    // The debit account can only pay for the first transfer once.
    let wallet = account(1, 1);
    let fund = Transfer {
        id: transfer_id(1, 1),
        debit: account(1, 0),
        credit: wallet,
        amount: 10,
    };
    let spend = |id| Transfer {
        id,
        debit: wallet,
        credit: account(2, 0),
        amount: 10,
    };
    c.submit(one(fund));
    c.drain();
    c.submit(one(spend(transfer_id(2, 2))));
    c.drain();
    let (first, second) = (transfer_id(0, 3), transfer_id(0, 4));
    let mut transaction = one(Transfer {
        id: first,
        debit: account(0, 0),
        credit: wallet,
        amount: 10,
    });
    transaction.transfer(spend(transfer_id(2, 2)));
    transaction.transfer(spend(second));
    c.submit(transaction);
    c.drain();
    c.check_settled();
    assert_eq!((c.acknowledged.len(), c.rejected), (4, 0));
    let times = [transfer_id(2, 2), first, second].map(|id| c.acknowledged[&id].1);
    assert!(times[0] < times[1] && times[1] == times[2]);
}

/// A shard that stops must not leave clients of other shards waiting.
#[test]
fn a_stopped_peer_calls_off_undecided_transfers() {
    let mut c = Cluster::new(1, 2);
    let transfer = Transfer {
        id: transfer_id(0, 1),
        debit: account(0, 0),
        credit: account(1, 1),
        amount: 10,
    };
    c.submit(one(transfer));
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
    c.submit(one(Transfer {
        id: transfer_id(0, 2),
        ..transfer
    }));
    while !c.inboxes[0].is_empty() {
        c.step(0, 1).unwrap();
    }
    c.inboxes[1].clear(); // Nobody reads its mail.
    assert_eq!(c.rejected, 2);
    // Shard 0 can't settle this hold, so a read that needs to know must fail instead of waiting.
    let result = Arc::new(std::sync::Mutex::new(Vec::new()));
    for scope in [
        Scope::Account(transfer.credit),
        Scope::Transfer(transfer.id),
        Scope::Unsettled,
    ] {
        let result = Arc::clone(&result);
        let run = Box::new(move |state: Result<&State, ShardId>, _: &Pace| {
            result.lock().unwrap().push(state.err());
            None
        });
        c.shards[1].step([Input::Read { scope, run }], 0).unwrap();
    }
    assert!(result.lock().unwrap().is_empty() || result.lock().unwrap().len() == 1);
    let stopped = Input::PeerStopped(ShardId(0));
    c.shards[1].step([stopped], 0).unwrap();
    let mut seen = result.lock().unwrap().clone();
    seen.sort();
    assert_eq!(seen, [None, Some(ShardId(0)), Some(ShardId(0))]);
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
        id: transfer_id(0, 1),
        debit: account(0, 0),
        credit: missing,
        amount: 10,
    };
    c.submit(one(transfer));
    c.drain();
    assert_eq!(c.rejected, 1);

    let input = open_account(missing, BalanceLimit::None);
    c.shards[1].step([input], 0).unwrap();
    c.submit(one(transfer));
    c.drain();
    c.check_settled();
    assert_eq!(c.acknowledged.len(), 1);

    for (hold, posted) in [(1, false), (2, true)] {
        let question = Input::Peer {
            from: ShardId(1),
            at: 0,
            message: PeerMessage::Query { hold },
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

/// The coordinator's log says nothing about an attempt that it had not decided. After a restart, no
/// other attempt may get its number, because a participant can still hold a part of it.
#[test]
fn a_forgotten_attempt_is_not_mistaken_for_a_later_one() {
    let transfer = |local, amount| Transfer {
        id: transfer_id(0, local),
        debit: account(0, 0),
        credit: account(1, local % 3),
        amount,
    };
    // How many attempts there were before, some of them in an earlier run.
    for before in 0..2 * 8 + 2 {
        let mut c = Cluster::new(before as u64, 2);
        for local in 0..before {
            c.submit(one(transfer(100 + local, 1)));
            c.drain();
            if local == 3 {
                c.start().unwrap();
                c.drain();
            }
        }
        c.submit(one(transfer(1, 1_000)));
        c.step(0, 1).unwrap();
        c.step(1, 1).unwrap(); // Shard 1 holds its part, and then the vote gets lost.
        assert_eq!(c.shards[1].state().summary().pending_holds, 1);
        c.unanswered.clear();
        c.crash();
        c.start().unwrap();
        c.recovered[1] = true; // It asks later.

        c.submit(one(transfer(2, 10)));
        c.drain();
        assert!(c.acknowledged.contains_key(&transfer_id(0, 2)));
        c.settle();
        c.check_settled();
        let forgotten = c.shards[1].state().transfer(transfer_id(0, 1)).unwrap();
        assert_eq!(forgotten, None);
    }
}

/// Older versions logged the coordinator's hold, and named the attempt after the record's position.
#[test]
fn a_hold_in_the_log_of_an_older_version_is_called_off() {
    let mut c = Cluster::new(1, 2);
    let transfer = Transfer {
        id: transfer_id(0, 1),
        debit: account(0, 0),
        credit: account(1, 1),
        amount: 10,
    };
    let end = c.shards[0].position();
    let hold = end.next_lsn;
    let mut log = Log::open(
        c.disks[0].clone(),
        &c.identity(0),
        Some(end),
        &mut |_, _: &Entry| {},
    )
    .unwrap();
    let writes = vec![Write::Transfer(transfer)];
    let entry = |at, record| Entry { at, record };
    log.append(&[entry(
        5_000,
        Record::Prepared {
            participants: vec![ShardId(1)],
            writes: writes.clone(),
        },
    )])
    .unwrap();
    let attempt = Attempt {
        coordinator: ShardId(0),
        number: hold,
    };
    let held = Record::Held {
        attempt,
        prepared_at: 5_000,
        writes,
    };
    let end = c.shards[1].position();
    let mut log = Log::open(
        c.disks[1].clone(),
        &c.identity(1),
        Some(end),
        &mut |_, _: &Entry| {},
    )
    .unwrap();
    log.append(&[entry(5_001, held)]).unwrap();

    c.start().unwrap();
    for shard in &c.shards {
        assert_eq!(shard.state().summary().pending_holds, 1);
    }
    c.drain();
    for shard in &c.shards {
        assert_eq!(shard.state().summary().pending_holds, 0);
        assert_eq!(shard.state().transfer(transfer.id).unwrap(), None);
    }
    // A new attempt has another number.
    c.submit(one(transfer));
    c.drain();
    c.check_settled();
    assert_eq!(c.shards[0].state().committed(hold).unwrap(), None);
    assert_eq!(c.acknowledged.len(), 1);
}

/// A retry can overtake the message that ends the attempt before it. The old hold must not count
/// against the account a second time.
#[test]
fn a_retry_replaces_the_hold_of_an_aborted_attempt() {
    let mut c = Cluster::new(1, 2);
    let limited = account(1, 3);
    c.submit(one(Transfer {
        id: transfer_id(1, 1),
        debit: limited,
        credit: account(1, 0),
        amount: 10,
    }));
    c.drain();
    // This uses up all that `limited` can receive.
    let transfer = Transfer {
        id: transfer_id(0, 2),
        debit: account(0, 0),
        credit: limited,
        amount: 10,
    };
    c.submit(one(transfer));
    c.step(0, 1).unwrap();
    c.step(1, 1).unwrap(); // Shard 1 holds the credit, and then both shards restart.
    c.unanswered.clear();
    c.start().unwrap();
    assert_eq!(c.shards[1].state().summary().pending_holds, 1);

    c.submit(one(transfer));
    c.step(0, 1).unwrap(); // Shard 0 aborts, and prepares again before shard 1 has asked.
    c.drain();
    c.check_settled();
    assert_eq!((c.acknowledged.len(), c.rejected), (2, 0));
}

/// A shard that asks about an undecided attempt must hear about an abort too.
#[test]
fn a_shard_that_asked_hears_about_an_abort() {
    let mut c = Cluster::new(1, 2);
    c.submit(one(Transfer {
        id: transfer_id(0, 1),
        debit: account(0, 0),
        credit: account(1, 1),
        amount: 10,
    }));
    c.step(0, 1).unwrap();
    let hold = 1;
    let question = Input::Peer {
        from: ShardId(1),
        at: 0,
        message: PeerMessage::Query { hold },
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

/// An attempt that was called off while it waited must not hold anything when its turn comes.
#[test]
fn a_part_that_waits_is_dropped_when_its_attempt_ends() {
    let mut c = Cluster::new(1, 4);
    let shared = transfer_id(1, 9);
    for coordinator in [0, 3] {
        // Shard 3 has the later clock.
        let mut transaction = Transaction::new();
        for id in [transfer_id(coordinator, 5), shared] {
            transaction.transfer(Transfer {
                id,
                debit: account(coordinator, 0),
                credit: account(2, 0),
                amount: 10,
            });
        }
        c.submit(transaction);
        c.step(coordinator, 1).unwrap();
    }
    c.step(1, 2).unwrap();
    while !c.inboxes[1].is_empty() {
        c.step(1, 2).unwrap(); // Holds the shared id for one, and the other waits.
    }
    assert_eq!(c.shards[1].state().summary().pending_holds, 1);
    c.inboxes[2].clear();
    // Shard 2 stops before it votes, so both are called off, the one that waits first.
    for coordinator in [3, 0] {
        c.inboxes[coordinator].push_back(Input::PeerStopped(ShardId(2)));
        while !c.inboxes[coordinator].is_empty() {
            c.step(coordinator, 1).unwrap();
        }
    }
    while !c.inboxes[1].is_empty() {
        c.step(1, 1).unwrap();
    }
    assert_eq!(c.rejected, 2);
    assert_eq!(c.shards[1].state().summary().pending_holds, 0);
}

impl Cluster {
    /// Transactions that mostly want the same few transfer ids, in any order and combination.
    fn contended_transaction(&mut self) -> Transaction {
        let shards = self.disks.len();
        let mut transaction = Transaction::new();
        for _ in 0..1 + self.rng.below(4) {
            let n = self.rng.below(6) as usize;
            transaction.transfer(Transfer {
                id: transfer_id(n % shards, 500 + n as u128),
                debit: account((n + 1) % shards, 0),
                credit: account((n / 2) % shards, 1),
                // Sometimes another transfer with the same id, of which only one can win.
                amount: 10 + u128::from(self.rng.below(8) == 0),
            });
        }
        if self.rng.below(3) == 0 {
            let transfer = self.random_transfer(1_000 + 10 * self.sent.len() as u128);
            transaction.transfer(transfer);
        }
        transaction
    }

    /// Tells the others that a shard has stopped, and forgets the clients that only it could answer.
    fn stop(&mut self, stopped: usize) {
        let stopped = ShardId(stopped as u16);
        for inbox in &mut self.inboxes {
            inbox.push_back(Input::PeerStopped(stopped));
        }
        let shard_count = self.disks.len() as u16;
        self.unanswered
            .retain(|_, t| t.coordinator(shard_count) != stopped);
    }
}

/// Transactions that share ids send each other back to the start. That must come to an end.
#[test]
fn contended_ids_do_not_keep_transactions_going_in_circles() {
    for seed in 0..300 {
        println!("seed {seed}"); // Shown only if the test fails.
        let mut c = Cluster::new(seed, 2 + seed as usize % 6);
        for _ in 0..100 {
            let transaction = c.contended_transaction();
            c.submit(transaction);
        }
        let mut steps = 0;
        while c.inboxes.iter().any(|i| !i.is_empty()) {
            let shard = c.rng.below(c.shards.len() as u64) as usize;
            c.step(shard, 3).unwrap();
            steps += 1;
            assert!(steps < 20_000, "the shards never finish");
        }
        c.drain();
        c.check_settled();
    }
}

/// If everything happens in a regular order, a few of them can send each other back forever, unless
/// they rest.
#[test]
fn a_regular_order_does_not_keep_them_going_in_circles_either() {
    let mut rested = 0;
    for seed in seeds(20_000) {
        let mut c = Cluster::new(seed, 2 + seed as usize % 3);
        for _ in 0..3 + seed % 4 {
            let transaction = c.contended_transaction();
            c.submit(transaction);
        }
        for _ in 0..c.rng.below(30) {
            let shard = c.rng.below(c.shards.len() as u64) as usize;
            c.step(shard, 3).unwrap();
        }
        let mut steps = 0;
        while let Some(shard) = c.inboxes.iter().position(|i| !i.is_empty()) {
            c.step(shard, 64).unwrap();
            steps += 1;
            assert!(steps < 5_000, "seed {seed}: the shards never finish");
        }
        rested += usize::from(c.shards.iter().any(|s| s.is_resting()));
        c.drain();
        c.check_settled();
    }
    // Guards against a change that quietly stops this from testing anything.
    println!("transactions rested in {rested} runs");
    assert!(rested > 0);
}

/// One shard fails at a random disk operation while the others carry on. No client of theirs may be
/// left waiting, and everything must be whole after a restart.
#[test]
fn a_shard_that_stops_at_any_time_hangs_nobody() {
    let (mut stops, mut posted) = (0, 0);
    for seed in 0..500 {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 2 + seed as usize % 3;
        let mut c = Cluster::new(seed, shards);
        let failing = c.rng.below(shards as u64) as usize;
        let operations = 1 + c.rng.below(40);
        c.set_shard_fuse(failing, &Countdown::new(Fault::Crash, operations));
        let answered = Arc::new(AtomicUsize::new(0));
        let (mut asked, mut stopped) = (0, false);
        let mut steps = 0;
        loop {
            steps += 1;
            assert!(steps < 20_000, "the shards never finish");
            let live = |i: usize| !(stopped && i == failing);
            let is_done = |i: usize| c.inboxes[i].is_empty() && !c.shards[i].is_resting();
            if steps > 250 && (0..shards).all(|i| !live(i) || is_done(i)) {
                break;
            }
            let shard = c.rng.below(shards as u64) as usize;
            if !live(shard) {
                continue;
            }
            match c.rng.below(6) {
                0 | 1 if steps <= 250 => {
                    let transaction = match c.rng.below(3) {
                        0 => c.random_transaction(),
                        _ => c.contended_transaction(),
                    };
                    let coordinator = transaction.coordinator(shards as u16);
                    if live(coordinator.0 as usize) {
                        c.submit(transaction);
                    }
                }
                2 if steps <= 250 && shard != failing => {
                    let local = c.rng.below(ACCOUNTS_PER_SHARD as u64);
                    let answered = Arc::clone(&answered);
                    asked += 1;
                    c.inboxes[shard].push_back(Input::Read {
                        scope: Scope::Account(account(shard, local.into())),
                        run: Box::new(move |_, _| {
                            answered.fetch_add(1, Ordering::Relaxed);
                            None
                        }),
                    });
                }
                _ => {
                    let result = if c.inboxes[shard].is_empty() {
                        c.remind(shard)
                    } else {
                        c.step(shard, 4)
                    };
                    if result.is_err() {
                        assert_eq!(shard, failing);
                        stopped = true;
                        c.stop(failing);
                    }
                }
            }
        }
        assert!(c.unanswered.is_empty(), "a client never got its answer");
        assert_eq!(answered.load(Ordering::Relaxed), asked, "a read never ran");

        c.set_shard_fuse(failing, &None);
        c.disks[failing].lose_power(&mut c.rng);
        c.directories[failing].lose_power(&mut c.rng);
        c.start().unwrap();
        c.drain();
        c.check_settled();
        stops += usize::from(stopped);
        posted += c.acknowledged.len();
    }
    // Guards against a change that quietly stops this from testing anything.
    println!("{stops} stopped, {posted} transfers");
    assert!(stops > 400 && posted > 3_000);
}
