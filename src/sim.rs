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

use crate::log::{Log, LogIdentity};
use crate::numbers::{
    AttemptNumber, Epoch, Lsn, RowPlace, ShardCount, StepNumber, TableNumber, Time,
};
use crate::pace::Pace;
use crate::question::Ask;
use crate::record::{Attempt, Entry, Key, LoggedWrite, Record};
use crate::shard::{Input, Output, PeerMessage, Scope, Shard};
use crate::sql::catalog::{decode_row, encode_row};
use crate::sql::change::Step;
use crate::sql::select::{ReadAt, Running, Scan};
use crate::sql::value::Value;
use crate::state::{Row, State};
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
    /// What was in places that were written again since the last sync, newest last.
    replaced: Vec<(usize, Vec<u8>)>,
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
        while let Some((offset, old)) = disk.replaced.pop() {
            if rng.below(2) == 0 {
                disk.bytes[offset..][..old.len()].copy_from_slice(&old);
            }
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

    /// Damages the file behind the back of the program.
    fn damage(&self, change: impl FnOnce(&mut Vec<u8>)) {
        let mut disk = lock(&self.0);
        change(&mut disk.bytes);
        disk.synced = disk.bytes.len();
        disk.replaced.clear();
    }

    /// Takes back what was written, although it was synced.
    pub fn cut(&self, len: usize) {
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
        let mut disk = lock(&self.0);
        burn(&disk.fuse, Operation::Write)?;
        let place = offset as usize..offset as usize + bytes.len();
        if disk.bytes[place.clone()] != *bytes {
            let old = disk.bytes[place.clone()].to_vec();
            disk.replaced.push((place.start, old));
            disk.bytes[place].copy_from_slice(bytes);
        }
        Ok(())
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
        disk.replaced.clear();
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

    /// The files, which others can still change.
    fn files(&self) -> Files {
        lock(&self.0).files.clone()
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
pub(crate) struct Rng(pub u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Tokens index `Cluster::sent`.
type Token = usize;

/// Rows that are only made, never changed.
pub(crate) const ROWS: TableNumber = TableNumber::new(0);
/// One row for each account, which every payment replaces.
const BALANCES: TableNumber = TableNumber::new(1);
/// One row for each payment and account.
const ENTRIES: TableNumber = TableNumber::new(2);
/// Rows that a [`network::Payer`] moves around.
const WALLETS: TableNumber = TableNumber::new(3);

/// Whole numbers, as they are in a row.
fn numbers(numbers: &[i64]) -> Arc<[u8]> {
    let values: Vec<_> = numbers.iter().map(|n| Value::Int(*n)).collect();
    encode_row(&values)
}

fn to_numbers(value: &[u8], count: usize) -> Vec<i64> {
    int_values(&decode_row(value, count).unwrap())
}

fn int_values(values: &[Value]) -> Vec<i64> {
    let ints = values.iter().map(|value| match value {
        Value::Int(n) => *n,
        other => panic!("{other:?} is not a whole number"),
    });
    ints.collect()
}

pub(crate) fn row_key(shard: usize, local: u64) -> RowKey {
    RowKey {
        table: ROWS,
        place: RowPlace::new(shard as u16),
        key: local.to_be_bytes().into(),
    }
}

/// Makes a row. Its value says which one it is, so that a scan can tell.
pub(crate) fn insert(shard: usize, local: u64, n: i64) -> Write {
    Write::InsertRow {
        key: row_key(shard, local),
        value: numbers(&[shard as i64, local as i64, n]),
    }
}

pub(crate) fn all_of(writes: impl Into<Vec<Write>>) -> Transaction {
    Transaction {
        writes: writes.into(),
        ..Transaction::new()
    }
}

/// The same, but each of the rows must be new.
fn all_new(writes: impl Into<Vec<Write>>) -> Transaction {
    let mut transaction = all_of(writes);
    transaction.must_be_new = (0..transaction.len()).collect();
    transaction
}

/// The rows that a transaction makes in the tables where they stay as they are.
fn made(transaction: &Transaction) -> impl Iterator<Item = (usize, &RowKey, &Arc<[u8]>)> {
    let writes = transaction.writes.iter().enumerate();
    writes.filter_map(|(index, write)| match write {
        Write::InsertRow { key, value } if [ROWS, ENTRIES].contains(&key.table) => {
            Some((index, key, value))
        }
        _ => None,
    })
}

/// A shard, and a number on that shard.
type Account = (usize, u64);

fn balance_key((shard, local): Account) -> RowKey {
    RowKey {
        table: BALANCES,
        ..row_key(shard, local)
    }
}

/// What an account has, and how many payments it was part of.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Balance {
    amount: i64,
    payments: i64,
}

impl Balance {
    fn store(self, (shard, local): Account) -> Arc<[u8]> {
        numbers(&[shard as i64, local as i64, self.amount, self.payments])
    }

    fn load(row: &[i64]) -> (Account, Self) {
        let [shard, local, amount, payments] = *row else {
            panic!("{row:?} is not a balance");
        };
        ((shard as usize, local as u64), Self { amount, payments })
    }
}

/// The rows of a table that a shard has, by key.
fn rows_of(state: &State, table: TableNumber) -> BTreeMap<Arc<[u8]>, Row> {
    let all = RowRange::default();
    let rows = state.rows(table, &all, Direction::Ascending);
    rows.unwrap().map(Result::unwrap).collect()
}

/// What the entries on a shard add up to that were posted up to a time, by account.
fn totals_at(state: &State, at: Time) -> BTreeMap<Account, Balance> {
    let mut totals = BTreeMap::<Account, Balance>::new();
    for row in rows_of(state, ENTRIES).values() {
        let [shard, local, _, amount] = to_numbers(&row.value, 4)[..] else {
            unreachable!("there are four")
        };
        if row.posted_at <= at {
            let total = totals.entry((shard as usize, local as u64)).or_default();
            total.amount += amount;
            total.payments += 1;
        }
    }
    totals
}

/// The balances that a shard has now, with the times when they were written.
fn balances(state: &State) -> BTreeMap<Account, (Time, Balance)> {
    let rows = rows_of(state, BALANCES);
    let balances = rows.values().map(|row| {
        let (account, balance) = Balance::load(&to_numbers(&row.value, 4));
        (account, (row.posted_at, balance))
    });
    balances.collect()
}

/// What a read returned, or `None` if the disk failed. No other error is possible, unless the test damages files.
fn unless_failed<T>(result: Result<T, StorageError>, is_damaging: bool) -> Option<T> {
    match result {
        Ok(found) => Some(found),
        Err(StorageError::Io(_)) => None,
        Err(StorageError::CorruptStore { .. }) if is_damaging => None,
        Err(e) => panic!("{e}"),
    }
}

struct Cluster {
    rng: Rng,
    now: Time,
    disks: Vec<MemDisk>,
    /// The directories of the shards' stores.
    directories: Vec<MemDirectory>,
    /// The shards write to their stores whenever they have taken in this much.
    memory: usize,
    shards: Vec<Shard<MemDisk, Token>>,
    inboxes: Vec<VecDeque<Input<Token>>>,
    recovered: Vec<bool>,
    /// Goes up when a shard is replaced.
    epochs: Vec<Epoch>,
    sent: Vec<Transaction>,
    unanswered: HashMap<Token, Transaction>,
    answers: HashMap<Token, Result<CommitReceipt, Reject>>,
    /// Rows that a client was told are there for good, with the time it was given.
    acknowledged: BTreeMap<RowKey, Time>,
    /// The newest balances that the clients know, with the times when they were written.
    known: Arc<Mutex<BTreeMap<Account, (Time, Balance)>>>,
    payments: usize,
    rejected: usize,
    /// Reads that ran and saw everything they should.
    reads: Arc<AtomicUsize>,
    /// What reads of the past have returned. It must stay true.
    past: Arc<Mutex<Vec<(Account, Time, Balance)>>>,
    crashes: usize,
    /// Whether the test damages files. Then a read can fail because of that.
    is_damaging: bool,
}

const ACCOUNTS_PER_SHARD: u64 = 4;

impl Cluster {
    fn shard_count(&self) -> ShardCount {
        ShardCount::new(self.disks.len() as u16).unwrap()
    }

    fn identity(&self, shard: usize) -> LogIdentity {
        LogIdentity {
            database: 7,
            shard: ShardId(shard as u16),
            shard_count: self.shard_count(),
        }
    }

    fn new(seed: u64, shard_count: usize) -> Self {
        // Enough that nothing is written to a store.
        Self::with_memory(seed, shard_count, 1 << 20)
    }

    fn with_memory(seed: u64, shard_count: usize, memory: usize) -> Self {
        let mut c = Self {
            rng: Rng(seed),
            now: Time::new(1_000),
            disks: (0..shard_count).map(|_| MemDisk::default()).collect(),
            directories: (0..shard_count).map(|_| MemDirectory::default()).collect(),
            memory,
            shards: Vec::new(),
            inboxes: Vec::new(),
            recovered: Vec::new(),
            epochs: vec![Epoch::FIRST; shard_count],
            sent: Vec::new(),
            unanswered: HashMap::new(),
            answers: HashMap::new(),
            acknowledged: BTreeMap::new(),
            known: Arc::default(),
            payments: 0,
            rejected: 0,
            reads: Arc::default(),
            past: Arc::default(),
            crashes: 0,
            is_damaging: false,
        };
        for i in 0..shard_count {
            Log::<MemDisk>::create(&mut c.disks[i].clone(), &c.identity(i)).unwrap();
        }
        c.start().unwrap();
        for (i, shard) in c.shards.iter_mut().enumerate() {
            let open = |local| Write::InsertRow {
                key: balance_key((i, local)),
                value: Balance::default().store((i, local)),
            };
            let input = Input::Commit {
                reply_to: usize::MAX,
                transaction: all_of((0..ACCOUNTS_PER_SHARD).map(open).collect::<Vec<_>>()),
            };
            shard.step([input], Time::ZERO).unwrap();
            lock(&c.known).extend(balances(shard.state()));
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
            Err(e) => {
                let is_right = match e {
                    Reject::ShardUnavailable(_) => true,
                    Reject::RowChanged(i) => match &sent.writes[i] {
                        Write::ChangeRow { expected, .. } => expected.is_some(),
                        // Nothing can keep a payment from adding to a balance.
                        Write::Update { key, .. } => key.table != BALANCES,
                        Write::Unchanged { .. } => true,
                        _ => false,
                    },
                    Reject::AlreadyExists(i) => match &sent.writes[i] {
                        Write::ChangeRow { expected, .. } => expected.is_none(),
                        _ => sent.must_be_new.contains(&i),
                    },
                    _ => false,
                };
                assert!(is_right, "{e} is no reason to refuse {sent:?}");
                self.rejected += 1;
                return;
            }
        };
        let earlier: HashMap<_, _> = receipt
            .duplicates
            .iter()
            .map(|d| (d.index, d.posted_at))
            .collect();
        for (index, key, _) in made(sent) {
            let at = earlier.get(&index).copied().unwrap_or(receipt.posted_at);
            let first = self.acknowledged.entry(key.clone()).or_insert(at);
            assert_eq!(*first, at, "a retry got a different answer");
        }
        let updates = sent.writes.iter();
        self.payments += updates
            .filter(|w| matches!(w, Write::Update { .. }))
            .count();
        for write in &sent.writes {
            if let Write::ChangeRow { key, value, .. } = write
                && key.table == BALANCES
            {
                let row = to_numbers(value.as_ref().unwrap(), 4);
                learn(&self.known, receipt.posted_at, &row);
                self.payments += 1;
            }
        }
    }

    fn submit(&mut self, transaction: Transaction) {
        let token = self.sent.len();
        self.sent.push(transaction.clone());
        self.unanswered.insert(token, transaction.clone());
        let shard = transaction.coordinator(self.shard_count());
        self.inboxes[shard.0 as usize].push_back(Input::Commit {
            reply_to: token,
            transaction,
        });
    }

    /// Asks for a row. The answer must include everything confirmed so far.
    fn submit_read(&mut self) {
        let (reads, is_damaging) = (Arc::clone(&self.reads), self.is_damaging);
        if self.rng.below(2) == 0 {
            if self.acknowledged.is_empty() {
                return;
            }
            let i = self.rng.below(self.acknowledged.len() as u64) as usize;
            let (key, at) = self.acknowledged.iter().nth(i).unwrap();
            let (key, at) = (key.clone(), *at);
            self.inboxes[usize::from(key.place.get())].push_back(Input::Read {
                scope: Scope::Row(key.clone()),
                run: Box::new(move |state: Result<&State, ShardId>, _: &Pace| {
                    let Ok(state) = state else { return None }; // It needed a shard that has stopped.
                    let found = unless_failed(state.row(&key), is_damaging)?;
                    assert_eq!(
                        found.map(|r| r.posted_at),
                        Some(at),
                        "a read missed {key:?}"
                    );
                    reads.fetch_add(1, Ordering::Relaxed);
                    None
                }),
            });
            return;
        }
        let account = self.random_account();
        self.ask_for_balance(account);
    }

    /// Reads a balance as it is now, or as it was at the last change that a client knows of.
    fn ask_for_balance(&mut self, account: Account) {
        let (reads, is_damaging) = (Arc::clone(&self.reads), self.is_damaging);
        let key = balance_key(account);
        let (at, balance) = lock(&self.known)[&account];
        if self.rng.below(3) == 0 {
            // Another transaction may still be on its way to the same account.
            let past = Arc::clone(&self.past);
            self.inboxes[account.0].push_back(Input::Read {
                scope: Scope::Snapshot(at),
                run: Box::new(move |state: Result<&State, ShardId>, _: &Pace| {
                    let Ok(state) = state else { return None }; // It needed a shard that has stopped.
                    if !state.has_rows_at(at) {
                        return None; // It has been too long.
                    }
                    let row =
                        unless_failed(state.row_at(&key, at), is_damaging)?.expect("it was there");
                    let (_, found) = Balance::load(&to_numbers(&row.value, 4));
                    assert_eq!((row.posted_at, found), (at, balance));
                    lock(&past).push((account, at, found));
                    reads.fetch_add(1, Ordering::Relaxed);
                    None
                }),
            });
            return;
        }
        let known = Arc::clone(&self.known);
        self.inboxes[account.0].push_back(Input::Read {
            scope: Scope::Row(key.clone()),
            run: Box::new(move |state: Result<&State, ShardId>, _: &Pace| {
                let Ok(state) = state else { return None }; // It needed a shard that has stopped.
                let now = state.latest_time(Some(&key));
                if !state.has_rows_at(now) {
                    return None; // Too much has changed since.
                }
                let row = unless_failed(state.row_at(&key, now), is_damaging)?;
                let row = row.expect("accounts stay");
                let found = to_numbers(&row.value, 4);
                assert!(row.posted_at >= at, "a read missed a payment");
                assert!(Balance::load(&found).1.payments >= balance.payments);
                learn(&known, row.posted_at, &found);
                reads.fetch_add(1, Ordering::Relaxed);
                None
            }),
        });
    }

    fn random_shard(&mut self) -> usize {
        self.rng.below(self.disks.len() as u64) as usize
    }

    fn random_account(&mut self) -> Account {
        (self.random_shard(), self.rng.below(ACCOUNTS_PER_SHARD))
    }

    fn random_transaction(&mut self) -> Transaction {
        if !self.sent.is_empty() && self.rng.below(4) == 0 {
            // A client that lost its answer sends the same transaction again.
            let i = self.rng.below(self.sent.len() as u64) as usize;
            // Some rows get deleted, and must not come back like this.
            let is_other = |w: &Write| matches!(w.key(), Key::Row(key) if key.table > ENTRIES);
            if !self.sent[i].writes.iter().any(is_other) {
                return self.sent[i].clone();
            }
        }
        let unique = 1_000 + 10 * self.sent.len() as u64;
        if self.rng.below(5) < 2 {
            return self.random_payment(unique);
        }
        let rows = 1 + self.rng.below(4);
        let writes: Vec<_> = (0..rows).map(|n| self.random_row(unique + n)).collect();
        match self.rng.below(3) {
            0 => all_new(writes),
            _ => all_of(writes),
        }
    }

    /// Makes a row, which mostly has a new key.
    fn random_row(&mut self, unique: u64) -> Write {
        let n = self.rng.below(100) as i64;
        if self.rng.below(20) == 0 && !self.sent.is_empty() {
            // Somebody else may have used the key for another row.
            let i = self.rng.below(self.sent.len() as u64) as usize;
            let key = made(&self.sent[i]).map(|(_, key, _)| key);
            if let Some(key) = key.into_iter().find(|key| key.table == ROWS) {
                let local = u64::from_be_bytes((*key.key).try_into().unwrap());
                return insert(key.place.get().into(), local, n);
            }
        }
        insert(self.random_shard(), unique, n)
    }

    /// Moves an amount between two accounts, from the balances that the clients know. It makes a row
    /// for the payment and an entry for each account.
    fn random_payment(&mut self, id: u64) -> Transaction {
        let (from, mut to) = (self.random_account(), self.random_account());
        if from == to {
            to.1 = (to.1 + 1) % ACCOUNTS_PER_SHARD;
        }
        let amount = self.rng.below(100) as i64;
        let mut writes = vec![insert(self.random_shard(), id, amount)];
        let mut steps = Steps::new();
        for (account, amount) in [(from, -amount), (to, amount)] {
            let (at, mut balance) = lock(&self.known)[&account];
            balance.amount += amount;
            balance.payments += 1;
            let key = balance_key(account);
            writes.push(if self.rng.below(2) == 0 {
                // The shard works this out from what is there, which doesn't have to be what the client knows.
                let step = Step::adding(4, &[(2, amount), (3, 1)], (3, 0));
                let number = steps.len() as u32;
                steps.insert(StepNumber::new(number), Arc::new(step));
                Write::Update {
                    key,
                    steps: vec![StepNumber::new(number)],
                    otherwise: None,
                }
            } else {
                Write::ChangeRow {
                    key,
                    expected: Some(at),
                    value: Some(balance.store(account)),
                }
            });
            let (shard, local) = account;
            writes.push(Write::InsertRow {
                key: RowKey {
                    table: ENTRIES,
                    place: RowPlace::new(shard as u16),
                    key: [local.to_be_bytes(), id.to_be_bytes()].concat().into(),
                },
                value: numbers(&[shard as i64, local as i64, id as i64, amount]),
            });
        }
        // The first write decides which shard coordinates.
        let first = self.rng.below(writes.len() as u64) as usize;
        writes.rotate_left(first);
        let mut transaction = all_of(writes);
        // If the client sends this again, only its new rows show that it was made already.
        let has_updates = !steps.is_empty();
        transaction.steps = steps;
        if has_updates || self.rng.below(2) == 0 {
            let new = made(&transaction).map(|(index, ..)| index).collect();
            transaction.must_be_new = new;
        }
        transaction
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
        let mut held = HashMap::<Attempt, Time>::new();
        let mut posted = Vec::new();
        for (i, disk) in self.disks.iter().enumerate() {
            let own = |number| Attempt {
                coordinator: ShardId(i as u16),
                number,
            };
            let mut note_hold = |attempt, at: Time| {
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
        let mut found = BTreeMap::<RowKey, Row>::new();
        for (i, shard) in self.shards.iter().enumerate() {
            assert!(!shard.state().has_holds(), "a hold was left");
            for table in [ROWS, ENTRIES] {
                let rows = rows_of(shard.state(), table).into_iter();
                found.extend(rows.map(|(key, row)| {
                    let place = i as u16;
                    (
                        RowKey {
                            table,
                            place: RowPlace::new(place),
                            key,
                        },
                        row,
                    )
                }));
            }
        }
        self.check_timestamps();
        for (key, at) in &self.acknowledged {
            let posted_at = found.get(key).map(|row| row.posted_at);
            assert_eq!(
                posted_at,
                Some(*at),
                "an answer about {key:?} was taken back"
            );
        }
        self.check_whole(&found);
        self.check_balances();
        self.check_wallets(&self.shards, Time::MAX);
    }

    /// The money of each [`network::Payer`] must be in exactly one place on these shards, which have
    /// everything up to a time. Otherwise a payment was made only in part, or got lost.
    fn check_wallets(&self, shards: &[Shard<MemDisk, Token>], until: Time) {
        let mut next = HashMap::<&RowKey, &RowKey>::new();
        let (mut starts, mut confirmed) = (BTreeSet::new(), BTreeSet::new());
        for (token, transaction) in self.sent.iter().enumerate() {
            let (mut from, mut to) = (None, None);
            for write in &transaction.writes {
                if let Write::ChangeRow { key, value, .. } = write
                    && key.table == WALLETS
                {
                    *(if value.is_some() { &mut to } else { &mut from }) = Some(key);
                }
            }
            let Some(to) = to else { continue };
            match from {
                Some(from) => assert!(next.insert(from, to).is_none_or(|other| other == to)),
                None => _ = starts.insert(to),
            }
            if let Some(Ok(receipt)) = self.answers.get(&token)
                && receipt.posted_at <= until
            {
                confirmed.insert(to);
            }
        }
        for start in starts {
            let wallets = std::iter::successors(Some(start), |key| next.get(key).copied());
            let wallets: Vec<_> = wallets.collect();
            let mut found = wallets.clone();
            found.retain(|key| {
                let state = shards[usize::from(key.place.get())].state();
                state.row(key).unwrap().is_some()
            });
            assert!(
                found.len() <= 1,
                "the same money is in {found:?} at {until}"
            );
            // The money can only have moved on from the last one that the client knows of.
            if let Some(last) = wallets.iter().rposition(|key| confirmed.contains(key)) {
                let is_there = found.iter().any(|key| wallets[last..].contains(key));
                assert!(
                    is_there,
                    "the money in {:?} is gone at {until}",
                    wallets[last]
                );
            }
        }
    }

    /// Each balance must be what its entries add up to. So no payment was lost, made twice or made only
    /// in part.
    fn check_balances(&self) {
        let mut sum = 0;
        for (i, shard) in self.shards.iter().enumerate() {
            let mut totals = totals_at(shard.state(), Time::MAX);
            let balances = balances(shard.state());
            assert_eq!(balances.len() as u64, ACCOUNTS_PER_SHARD);
            for (account, (at, balance)) in balances {
                assert_eq!(account.0, i);
                let total = totals.remove(&account).unwrap_or_default();
                assert_eq!(balance, total, "the balance of {account:?} is wrong");
                assert!(at >= lock(&self.known)[&account].0);
                sum += balance.amount;
            }
            assert!(totals.is_empty(), "nobody has these entries: {totals:?}");
        }
        assert_eq!(sum, 0, "a payment has only one side");
        for (account, at, balance) in lock(&self.past).iter() {
            let totals = totals_at(self.shards[account.0].state(), *at);
            let total = totals.get(account).copied().unwrap_or_default();
            assert_eq!(total, *balance, "the past of {account:?} changed");
        }
    }

    /// Every transaction must be made as a whole or not at all.
    fn check_whole(&self, found: &BTreeMap<RowKey, Row>) {
        // Who wants to make each row, and with which values. The same transaction counts once.
        let mut different = Vec::<(&Transaction, Vec<Token>)>::new();
        let mut users = HashMap::<&RowKey, BTreeSet<usize>>::new();
        for (token, transaction) in self.sent.iter().enumerate() {
            let Some((_, first, _)) = made(transaction).next() else {
                continue;
            };
            let mut known = users.get(first).into_iter().flatten().copied();
            if let Some(i) = known.find(|i| different[*i].0 == transaction) {
                different[i].1.push(token);
                continue;
            }
            for (_, key, _) in made(transaction) {
                users.entry(key).or_default().insert(different.len());
            }
            different.push((transaction, vec![token]));
        }
        for (key, row) in found {
            let mut users = users[key].iter().flat_map(|i| made(different[*i].0));
            assert!(
                users.any(|(_, k, value)| (k, value) == (key, &row.value)),
                "nobody sent {key:?} like this"
            );
        }
        for (transaction, tokens) in different {
            let answers = || tokens.iter().map(|token| self.answers.get(token));
            for receipt in answers().flatten().flatten() {
                for (index, key, value) in made(transaction) {
                    if !receipt.duplicates.iter().any(|d| d.index == index) {
                        assert_eq!(found[key].value, *value, "{key:?} has another value");
                    }
                }
            }
            // If a key is also in another transaction, that one may have made the row.
            let own = made(transaction).filter(|(_, key, _)| users[key].len() == 1);
            let times = own.map(|(_, key, _)| found.get(key).map(|r| r.posted_at));
            let times: BTreeSet<Option<Time>> = times.collect();
            if times.is_empty() {
                continue;
            }
            assert_eq!(times.len(), 1, "{transaction:?} is only partly made");
            if answers().all(|a| matches!(a, Some(Err(_)))) {
                assert!(times.contains(&None), "it was refused: {transaction:?}");
            }
        }
    }
}

/// Remembers a balance, unless a newer one is known.
fn learn(known: &Mutex<BTreeMap<Account, (Time, Balance)>>, at: Time, row: &[i64]) {
    let (account, balance) = Balance::load(row);
    let mut known = lock(known);
    if known.get(&account).is_none_or(|(newest, _)| *newest < at) {
        known.insert(account, (at, balance));
    }
}

/// The seeds to try. Follows the same variables as `tests/common`.
fn seeds(count: u64) -> Range<u64> {
    let number = |name| std::env::var(name).ok().map(|n| n.parse::<u64>().unwrap());
    let first = number("PONEGLYPH_TEST_SEED").unwrap_or(0);
    first..first + count * number("PONEGLYPH_TEST_SCALE").unwrap_or(1)
}

#[test]
fn random_crashes_never_lose_or_repeat_a_change() {
    let (mut acknowledged, mut payments, mut rejected, mut crashes) = (0, 0, 0, 0);
    let (mut cross_shard, mut reads, mut runs) = (0, 0, 0);
    for seed in seeds(400) {
        let shards = 1 + seed as usize % 4;
        println!("seed {seed}"); // Shown only if the test fails.
        // From a few rows to a few hundred.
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
        cross_shard += (0..c.sent.len())
            .filter(|token| matches!(c.answers.get(token), Some(Ok(_))))
            .map(|token| c.sent[token].writes.iter())
            .filter(|w| w.clone().any(|a| w.clone().any(|b| place(a) != place(b))))
            .count();
        payments += c.payments / 2;
        rejected += c.rejected;
        crashes += c.crashes;
        reads += c.reads.load(Ordering::Relaxed);
    }
    println!("{crashes} crashes, {acknowledged} rows, {payments} payments, {rejected} refused");
    println!("{cross_shard} transactions across shards, {reads} reads, up to {runs} runs");
    // Guards against a change that quietly stops the simulation from testing anything.
    assert!(crashes >= 4_000 && cross_shard > 5_000 && rejected > 1_000);
    assert!(acknowledged > 20_000 && payments > 2_000 && reads > 5_000 && runs > 5);
}

fn place(write: &Write) -> ShardId {
    write.key().shard(ShardCount::new(u16::MAX).unwrap())
}

/// Crashes one transaction across shards at every disk operation, with every mix of what survives.
#[test]
fn a_transaction_is_whole_after_a_crash_at_any_point() {
    let transaction = |local| all_of([insert(0, local, 10), insert(1, local, 10)]);
    // Three records are written, each with a write and a sync. The first attempt after a restart also
    // needs a record for its number.
    let operations = [(true, 8), (false, 6)];
    let cases = operations.map(|(is_first, last)| (1..=last + 1).map(move |o| (is_first, last, o)));
    let (mut posted, mut dropped) = (0, 0);
    for (is_first, last, operation) in cases.into_iter().flatten() {
        for seed in 0..50 {
            let mut c = Cluster::new(seed, 2);
            if !is_first {
                c.submit(transaction(2));
                c.drain();
            }
            c.set_fuse(Some(operation));
            c.submit(transaction(1));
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
            match c.shards[0].state().row(&row_key(0, 1)).unwrap() {
                Some(_) => posted += 1,
                None => dropped += 1,
            }
            // Whatever happened, sending it again leaves it made exactly once.
            c.submit(transaction(1));
            c.drain();
            c.check_settled();
            assert!(c.acknowledged.contains_key(&row_key(1, 1)));
        }
    }
    assert!(posted > 0 && dropped > 0);
}

/// Two transactions that share keys can each hold what the other needs. They must not both be made, and
/// neither may be left half done or waiting.
#[test]
fn transactions_that_share_keys_do_not_mix() {
    for seed in 0..50 {
        let mut c = Cluster::new(seed, 3);
        for (n, shards) in [(10, [0, 1]), (20, [1, 0])] {
            let shared = shards.map(|shard| insert(shard, 5, n));
            let mut writes = shared.to_vec();
            writes.push(insert(2, n as u64, n));
            c.submit(all_new(writes));
        }
        c.step(0, 1).unwrap(); // Both coordinators hold their own part.
        c.step(1, 1).unwrap();
        while c.inboxes.iter().any(|i| !i.is_empty()) {
            let shard = c.rng.below(3) as usize;
            c.step(shard, 1).unwrap();
        }
        c.check_settled();
        assert_eq!((c.acknowledged.len(), c.rejected), (3, 1));
        // Sent again, neither is made.
        for i in 0..2 {
            let again = c.sent[i].clone();
            c.submit(again);
        }
        c.drain();
        c.check_settled();
        assert_eq!((c.acknowledged.len(), c.rejected), (3, 3));
    }
}

/// A transaction can include rows that were already made by another one.
#[test]
fn duplicates_are_left_out_and_the_rest_is_made() {
    let mut c = Cluster::new(1, 3);
    c.submit(all_of([insert(2, 2, 10)]));
    c.drain();
    c.submit(all_of([
        insert(0, 3, 10),
        insert(2, 2, 20),
        insert(0, 4, 10),
    ]));
    c.drain();
    c.check_settled();
    assert_eq!((c.acknowledged.len(), c.rejected), (3, 0));
    let times = [(2, 2), (0, 3), (0, 4)].map(|(s, n)| c.acknowledged[&row_key(s, n)]);
    assert!(times[0] < times[1] && times[1] == times[2]);
}

/// A shard that stops must not leave clients of other shards waiting.
#[test]
fn a_stopped_peer_calls_off_undecided_transactions() {
    let mut c = Cluster::new(1, 2);
    let transaction = |local| all_of([insert(0, local, 10), insert(1, local, 10)]);
    c.submit(transaction(1));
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
    c.shards[1].step([prepare], Time::ZERO).unwrap();
    c.inboxes[0].push_back(Input::PeerStopped(ShardId(1)));
    c.submit(transaction(2));
    while !c.inboxes[0].is_empty() {
        c.step(0, 1).unwrap();
    }
    c.inboxes[1].clear(); // Nobody reads its mail.
    assert_eq!(c.rejected, 2);
    // Shard 0 can't settle this hold, so a read that needs to know must fail instead of waiting.
    let result = Arc::new(Mutex::new(Vec::new()));
    for scope in [Scope::Row(row_key(1, 1)), Scope::All, Scope::Unsettled] {
        let result = Arc::clone(&result);
        let run = Box::new(move |state: Result<&State, ShardId>, _: &Pace| {
            lock(&result).push(state.err());
            None
        });
        c.shards[1]
            .step([Input::Read { scope, run }], Time::ZERO)
            .unwrap();
    }
    assert_eq!(*lock(&result), [None]);
    let stopped = Input::PeerStopped(ShardId(0));
    c.shards[1].step([stopped], Time::ZERO).unwrap();
    assert_eq!(*lock(&result), [None, Some(ShardId(0)), Some(ShardId(0))]);
    // After a restart, shard 1 asks about its hold and releases it.
    assert!(c.shards[1].state().has_holds());
    c.start().unwrap();
    c.drain();
    c.check_settled();
}

/// A late question about an aborted attempt must not be answered with a later attempt's success.
#[test]
fn a_question_about_an_old_attempt_gets_its_own_answer() {
    let mut c = Cluster::new(1, 2);
    // Fails as long as the balance is another one.
    let account = (1, 0);
    let (at, balance) = lock(&c.known)[&account];
    let change = |expected| Write::ChangeRow {
        key: balance_key(account),
        expected: Some(expected),
        value: Some(balance.store(account)),
    };
    c.submit(all_of([insert(0, 1, 10), change(at + 1)]));
    c.drain();
    assert_eq!(c.rejected, 1);
    c.submit(all_of([insert(0, 1, 10), change(at)]));
    c.drain();
    c.check_settled();
    assert_eq!(c.acknowledged.len(), 1);

    for (hold, posted) in [(1, false), (2, true)] {
        let question = Input::Peer {
            from: ShardId(1),
            at: Time::ZERO,
            message: PeerMessage::Query {
                hold: AttemptNumber::new(hold),
            },
        };
        let outputs = c.shards[0].step([question], Time::ZERO).unwrap();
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
    let transaction = |local| all_of([insert(0, local, 1), insert(1, local, 1)]);
    // How many attempts there were before, some of them in an earlier run.
    for before in 0..2 * 8 + 2 {
        let mut c = Cluster::new(before, 2);
        for local in 0..before {
            c.submit(transaction(100 + local));
            c.drain();
            if local == 3 {
                c.start().unwrap();
                c.drain();
            }
        }
        c.submit(transaction(1));
        c.step(0, 1).unwrap();
        c.step(1, 1).unwrap(); // Shard 1 holds its part, and then the vote gets lost.
        assert!(c.shards[1].state().has_holds());
        c.unanswered.clear();
        c.crash();
        c.start().unwrap();
        c.recovered[1] = true; // It asks later.

        c.submit(transaction(2));
        c.drain();
        assert!(c.acknowledged.contains_key(&row_key(0, 2)));
        c.settle();
        c.check_settled();
        let forgotten = c.shards[1].state().row(&row_key(1, 1)).unwrap();
        assert_eq!(forgotten, None);
    }
}

/// Older versions logged the coordinator's hold, and named the attempt after the record's position.
#[test]
fn a_hold_in_the_log_of_an_older_version_is_called_off() {
    let mut c = Cluster::new(1, 2);
    let part = |shard: usize| LoggedWrite::InsertRow {
        key: row_key(shard, 1),
        value: numbers(&[shard as i64, 1, 10]),
    };
    let hold = AttemptNumber::of_record(c.shards[0].position().next_lsn);
    let attempt = Attempt {
        coordinator: ShardId(0),
        number: hold,
    };
    let records = [
        Record::Prepared {
            participants: vec![ShardId(1)],
            writes: vec![part(0)],
        },
        Record::Held {
            attempt,
            prepared_at: Time::new(5_000),
            writes: vec![part(1)],
        },
    ];
    for (i, record) in records.into_iter().enumerate() {
        let end = Some(c.shards[i].position());
        let disk = c.disks[i].clone();
        let mut log = Log::open(disk, &c.identity(i), end, &mut |_, _: &Entry| {}).unwrap();
        let at = 5_000 + i as u64;
        log.append(&[Entry {
            at: Time::new(at),
            record,
        }])
        .unwrap();
    }

    c.start().unwrap();
    assert!(c.shards.iter().all(|shard| shard.state().has_holds()));
    c.drain();
    for (i, shard) in c.shards.iter().enumerate() {
        assert!(!shard.state().has_holds());
        assert_eq!(shard.state().row(&row_key(i, 1)).unwrap(), None);
    }
    // A new attempt has another number.
    c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
    c.drain();
    c.check_settled();
    assert_eq!(c.shards[0].state().committed(hold).unwrap(), None);
    assert_eq!(c.acknowledged.len(), 2);
}

/// A retry can overtake the message that ends the attempt before it. The old hold must not be in its way
/// for good.
#[test]
fn a_retry_replaces_the_hold_of_an_aborted_attempt() {
    let mut c = Cluster::new(1, 2);
    let transaction = all_new([insert(0, 2, 10), insert(1, 2, 10)]);
    c.submit(transaction.clone());
    c.step(0, 1).unwrap();
    c.step(1, 1).unwrap(); // Shard 1 holds its part, and then both shards restart.
    c.unanswered.clear();
    c.start().unwrap();
    assert!(c.shards[1].state().has_holds());

    c.submit(transaction);
    c.step(0, 1).unwrap(); // Shard 0 aborts, and prepares again before shard 1 has asked.
    c.drain();
    c.check_settled();
    assert_eq!((c.acknowledged.len(), c.rejected), (2, 0));
}

/// A shard that asks about an undecided attempt must hear about an abort too.
#[test]
fn a_shard_that_asked_hears_about_an_abort() {
    let mut c = Cluster::new(1, 2);
    c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
    c.step(0, 1).unwrap();
    let hold = 1;
    let question = Input::Peer {
        from: ShardId(1),
        at: Time::ZERO,
        message: PeerMessage::Query {
            hold: AttemptNumber::new(hold),
        },
    };
    assert!(c.shards[0].step([question], Time::ZERO).unwrap().is_empty());
    let outputs = c.shards[0]
        .step([Input::PeerStopped(ShardId(1))], Time::ZERO)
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
    for coordinator in [0, 3] {
        // Shard 3 has the later clock.
        c.submit(all_of([
            insert(coordinator, 5, 10),
            insert(1, 9, 10),
            insert(2, coordinator as u64, 10),
        ]));
        c.step(coordinator, 1).unwrap();
    }
    c.step(1, 2).unwrap();
    while !c.inboxes[1].is_empty() {
        c.step(1, 2).unwrap(); // Holds the shared key for one, and the other waits.
    }
    assert_eq!(c.shards[1].state().holds().len(), 1);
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
    assert!(!c.shards[1].state().has_holds());
}

impl Cluster {
    /// Transactions that mostly want the same few keys, in any order and combination.
    fn contended_transaction(&mut self) -> Transaction {
        let shards = self.disks.len();
        let mut writes = Vec::new();
        for _ in 0..1 + self.rng.below(4) {
            let n = self.rng.below(6);
            // Sometimes another row with the same key, of which only one can win.
            let value = 10 + i64::from(self.rng.below(8) == 0);
            writes.push(insert(n as usize % shards, 500 + n, value));
            // Up to two other shards have a row that belongs to it, and that others want as well.
            writes.push(insert((n as usize + 1) % shards, 600 + n, value));
            writes.push(insert(n as usize / 2 % shards, 700 + n, value));
        }
        if self.rng.below(3) == 0 {
            writes.push(self.random_row(1_000 + 10 * self.sent.len() as u64));
        }
        match self.rng.below(8) {
            0 => all_new(writes),
            _ => all_of(writes),
        }
    }

    /// Tells the others that a shard has stopped, and forgets the clients that only it could answer.
    fn stop(&mut self, stopped: usize) {
        let stopped = ShardId(stopped as u16);
        for inbox in &mut self.inboxes {
            inbox.push_back(Input::PeerStopped(stopped));
        }
        let shard_count = self.shard_count();
        self.unanswered
            .retain(|_, t| t.coordinator(shard_count) != stopped);
    }
}

/// Transactions that share keys send each other back to the start. That must come to an end.
#[test]
fn contended_keys_do_not_keep_transactions_going_in_circles() {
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
                    let coordinator = transaction.coordinator(c.shard_count());
                    if live(coordinator.0 as usize) {
                        c.submit(transaction);
                    }
                }
                2 if steps <= 250 && shard != failing => {
                    let local = c.rng.below(ACCOUNTS_PER_SHARD);
                    let answered = Arc::clone(&answered);
                    asked += 1;
                    c.inboxes[shard].push_back(Input::Read {
                        scope: Scope::Row(balance_key((shard, local))),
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
    println!("{stops} stopped, {posted} rows");
    assert!(stops > 400 && posted > 3_000);
}
