//! Crash tests on a simulated disk.
//!
//! The simulation runs several shards on one thread with a seeded random schedule. It stops all of
//! them in the middle of a random disk operation, then loses or damages whatever was not synced.
//! That covers power loss, which killing a real process can't. A failure prints its seed.

mod attempts;
mod contention;
mod copies;
mod cuts;
mod disk;
mod drops;
mod faults;
mod jobs;
mod network;
mod references;
mod rows;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::journal::Journal;
use crate::log::{Log, LogIdentity};
use crate::numbers::{
    AttemptNumber, Epoch, Lsn, RowPlace, ShardCount, StepNumber, TableNumber, Time,
};
use crate::pace::Pace;
use crate::question::Ask;
use crate::record::{Attempt, Entry, Key, LoggedWrite, Record};
use crate::shard::{Direct, Input, Output, PeerMessage, Ready, Scope, Shard, Unwritten};
use crate::sql::catalog::{decode_row, encode_row};
use crate::sql::change::Step;
use crate::sql::select::{ReadAt, Running, Scan};
use crate::sql::value::Value;
use crate::state::{PastRow, Row, State};
use crate::storage::{Directory, Storage, StorageError, StoredFile};
use crate::store::Direction;
use crate::together::{self, Member};
use crate::types::*;

use disk::{Countdown, Fault, Fuse};
pub(crate) use disk::{MemDirectory, MemDisk};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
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

/// What somebody finds who doesn't wait for anything. See [`Shard::settled`].
struct Look {
    /// A time for a snapshot, and what was there then.
    clock: Option<Time>,
    snapshot: Option<Vec<(RowKey, Time, Vec<u8>)>>,
    past_rows: BTreeMap<RowKey, Option<Option<Row>>>,
    all: Option<Vec<(RowKey, Time, Vec<u8>)>>,
    rows: BTreeMap<RowKey, Option<Option<Row>>>,
}

impl Look {
    /// Looks at everything, and at each row that was there `before`.
    fn at<S: Storage, T>(shard: &Shard<S, T>, before: Option<&Self>) -> Result<Self, StorageError> {
        let state = shard.state();
        let keys: Vec<RowKey> = match before {
            Some(before) => before.rows.keys().cloned().collect(),
            // In the other tables, rows of a shard have different places.
            None => rows_as_of(shard, state, Time::MAX)?
                .into_iter()
                .map(|(key, ..)| key)
                .filter(|key| key.table <= WALLETS)
                .collect(),
        };
        let past_keys = keys.clone();
        let rows = keys.into_iter().map(|key| {
            let found = shard.settled(&Scope::Row(key.clone())).map(|(state, at)| {
                let at = at.unwrap_or_else(|| state.latest_time(Some(&key)));
                state.row_at(&key, at)
            });
            Ok((key, found.transpose()?))
        });
        let all = shard.settled(&Scope::All).map(|(state, at)| {
            rows_as_of(shard, state, at.unwrap_or_else(|| state.latest_time(None)))
        });
        let clock = shard.seen();
        let snapshot = clock.and_then(|at| shard.settled(&Scope::Snapshot(at)));
        let snapshot = snapshot.map(|(state, at)| {
            assert_eq!(at, clock);
            rows_as_of(shard, state, at.expect("it has one"))
        });
        let past_rows = past_keys.into_iter().filter_map(|key| {
            let at = clock?;
            let found = shard.settled(&Scope::RowAt(key.clone(), at));
            Some(
                found
                    .map(|(state, _)| state.row_at(&key, at))
                    .transpose()
                    .map(|found| (key, found)),
            )
        });
        Ok(Self {
            clock,
            snapshot: snapshot.transpose()?,
            past_rows: past_rows.collect::<Result<_, StorageError>>()?,
            rows: rows.collect::<Result<_, StorageError>>()?,
            all: all.transpose()?,
        })
    }

    /// Checks that this, from during a batch, shows nothing of it.
    fn check(&self, before: &Self) -> Found {
        if self.all.is_some() {
            assert_eq!(self.all, before.all);
        }
        for (key, row) in &self.rows {
            assert!(row.is_none() || *row == before.rows[key], "{key:?}");
        }
        // The same as of one time.
        assert!(self.clock.is_none() || self.clock == before.clock);
        if let (Some(found), Some(before)) = (&self.snapshot, &before.all) {
            assert_eq!(found, before);
        }
        for (key, row) in &self.past_rows {
            let before = &before.rows[key];
            assert!(
                row.is_none() || before.is_none() || row == before,
                "{key:?}"
            );
        }
        Found {
            all: self.all.is_some().into(),
            snapshots: self.snapshot.is_some().into(),
        }
    }
}

/// How often a [`Look`] during a batch has found anything.
#[derive(Clone, Copy, Default)]
struct Found {
    all: usize,
    snapshots: usize,
}

impl Found {
    fn add(&mut self, other: Self) {
        self.all += other.all;
        self.snapshots += other.snapshots;
    }
}

/// The rows of the first tables, which all simulations use.
fn rows_as_of<S: Storage, T>(
    shard: &Shard<S, T>,
    state: &State,
    at: Time,
) -> Result<Vec<(RowKey, Time, Vec<u8>)>, StorageError> {
    let mut found = Vec::new();
    for table in (0..7).map(TableNumber::new) {
        let everything = RowRange::default();
        let rows = state.rows_at(table, at, &everything, Direction::Ascending);
        let mut rows = rows?;
        while let Some(PastRow { key, row }) = rows.next()? {
            let key = RowKey {
                table,
                place: RowPlace::new(shard.id().0),
                key: key.into(),
            };
            found.extend(row.map(|(posted_at, value)| (key, posted_at, value.to_vec())));
        }
    }
    Ok(found)
}

struct Cluster {
    rng: Rng,
    now: Time,
    disks: Vec<MemDisk>,
    /// The directories of the shards' stores.
    directories: Vec<MemDirectory>,
    /// The file of the journal, which all shards have together.
    journal_disk: MemDisk,
    journal: Option<Journal>,
    /// The shards write to their stores whenever they have taken in this much.
    memory: usize,
    shards: Vec<Shard<MemDisk, Token>>,
    inboxes: Vec<VecDeque<Input<Token>>>,
    recovered: Vec<bool>,
    /// Goes up when a shard is replaced.
    epochs: Vec<Epoch>,
    sent: Vec<Transaction>,
    /// The shard that each of them went to.
    coordinators: Vec<ShardId>,
    /// How often one has handed a transaction over to another.
    forwarded: usize,
    /// Whether any shard of a transaction can be its coordinator, and not only the one of the first write.
    goes_anywhere: bool,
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
    /// How often everything could be looked at while the disk worked.
    looks: Found,
    /// Whether shards handle some messages as jobs, and how many steps these had.
    has_jobs: bool,
    steps: usize,
    /// Batches of [`Shard::take_in_reads`].
    quick_batches: usize,
    /// How much shards have said before their batch was written.
    early: usize,
    /// Calls of [`Self::commit_together`].
    together: usize,
    /// How many of these didn't need another batch.
    answered_together: usize,
    /// How many [random transactions](Self::random_transaction) there were. Some are made before others are sent.
    generated: u64,
    /// Off where the disks fail after so many reads, because looking reads too.
    is_looking: bool,
    /// The shard that has stopped, if one has.
    stopped: Option<ShardId>,
    /// Whether the logs reserve space ahead.
    reserves: bool,
    /// Whether the test damages files. Then a read can fail because of that.
    is_damaging: bool,
    /// Whether random transactions make indexes.
    has_indexes: bool,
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
            journal_disk: MemDisk::default(),
            journal: None,
            memory,
            shards: Vec::new(),
            inboxes: Vec::new(),
            recovered: Vec::new(),
            epochs: vec![Epoch::FIRST; shard_count],
            sent: Vec::new(),
            coordinators: Vec::new(),
            forwarded: 0,
            goes_anywhere: false,
            unanswered: HashMap::new(),
            answers: HashMap::new(),
            acknowledged: BTreeMap::new(),
            known: Arc::default(),
            payments: 0,
            rejected: 0,
            reads: Arc::default(),
            past: Arc::default(),
            crashes: 0,
            looks: Found::default(),
            has_jobs: false,
            steps: 0,
            quick_batches: 0,
            early: 0,
            together: 0,
            answered_together: 0,
            generated: 0,
            is_looking: true,
            stopped: None,
            is_damaging: false,
            reserves: seed.is_multiple_of(2),
            has_indexes: seed.is_multiple_of(3),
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
        if self.reserves {
            shard.reserve_ahead(1_000);
        }
        Ok(shard)
    }

    /// Opens every shard. Each one recovers when it first runs, so requests and messages can reach
    /// a shard while another still has holds from before the crash. In one process `Ledger::open`
    /// prevents that, but separate machines will restart at different times.
    fn start(&mut self) -> Result<(), StorageError> {
        self.shards.clear();
        self.inboxes = self.disks.iter().map(|_| VecDeque::new()).collect();
        let logs = self.disks.clone();
        let open_log = move |shard: ShardId| Ok(Box::new(logs[shard.0 as usize].clone()) as _);
        let journal_file = Box::new(self.journal_disk.clone());
        self.journal = Some(Journal::open(journal_file, 7, open_log)?);
        for i in 0..self.disks.len() {
            let shard = self.open(i)?;
            self.shards.push(shard);
        }
        self.recovered = vec![false; self.shards.len()];
        self.stopped = None;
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
                Output::Forward {
                    to,
                    reply_to,
                    transaction,
                } => {
                    assert_eq!(transaction, self.unanswered[&reply_to]);
                    self.coordinators[reply_to] = to;
                    self.forwarded += 1;
                    if self.stopped == Some(to) {
                        let result = Err(Reject::ShardUnavailable(to));
                        self.deliver(
                            from,
                            vec![Output::Reply {
                                to: reply_to,
                                result,
                            }],
                        );
                        continue;
                    }
                    self.inboxes[to.0 as usize].push_back(Input::Commit {
                        reply_to,
                        transaction,
                    });
                }
            }
        }
    }

    /// Whether somebody has tried to drop or alter what a write is about.
    fn may_be_changed(&self, write: &Write) -> bool {
        let used = match write {
            Write::CreateTable { needs, .. } => needs.iter().map(|(table, _)| *table).collect(),
            Write::BuildIndex { index, table, .. } => vec![*index, *table],
            Write::Reread { looks, .. } => looks.iter().map(crate::looks::Look::table).collect(),
            Write::ChangeTables {
                dropped, redefined, ..
            } => {
                let redefined = redefined.iter().map(|table| table.number);
                dropped.iter().copied().chain(redefined).collect()
            }
            write => match write.key() {
                Key::Row(key) => vec![key.table],
                other => panic!("{other:?} is no row"),
            },
        };
        let mut writes = self.sent.iter().flat_map(|sent| &sent.writes);
        writes.any(|write| {
            matches!(write, Write::ChangeTables { dropped, redefined, .. }
                if dropped.iter().any(|number| used.contains(number))
                    || redefined.iter().any(|table| used.contains(&table.number)))
        })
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
                    Reject::ReadChanged(i) => matches!(&sent.writes[i], Write::Reread { .. }),
                    Reject::Missing(i) => matches!(&sent.writes[i], Write::Exists { .. }),
                    Reject::Referenced(i) => match &sent.writes[i] {
                        Write::ChangeRow { value, .. } => value.is_none(),
                        write => matches!(write, Write::Update { .. }),
                    },
                    Reject::AlreadyExists(i) => match &sent.writes[i] {
                        Write::ChangeRow { expected, .. } => expected.is_none(),
                        _ => sent.must_be_new.contains(i),
                    },
                    Reject::Outdated(i) => {
                        // Somebody else can also have got the number, and have dropped or altered that table.
                        let is_new = sent.writes.iter().any(|write| {
                            matches!((write, sent.writes[i].key()),
                                (Write::CreateTable { number, .. }, Key::Row(key)) if *number == Some(key.table))
                        });
                        is_new || self.may_be_changed(&sent.writes[i])
                    }
                    Reject::TablesChanged(i) => {
                        // A table can only have got another number if somebody has tried to make one too.
                        let number = |write: &Write| match write {
                            Write::CreateTable { number, .. } => *number,
                            _ => None,
                        };
                        matches!(&sent.writes[i], Write::ChangeTables { .. })
                            || number(&sent.writes[i]).is_some()
                    }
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
        let (shard, input) = self.send(transaction);
        self.inboxes[shard.0 as usize].push_back(input);
    }

    /// The shard that a transaction goes to if it is sent next.
    fn coordinator(&self, transaction: &Transaction) -> ShardId {
        let count = self.shard_count();
        let first = transaction.coordinator(count);
        if !self.goes_anywhere {
            return first;
        }
        let nth = self.sent.len() * 7 / 5 % transaction.writes.len().max(1);
        let write = transaction.writes.get(nth);
        write.map_or(first, |w| w.shard(count))
    }

    /// The input for a new transaction, and the shard that gets it.
    fn send(&mut self, mut transaction: Transaction) -> (ShardId, Input<Token>) {
        for write in &transaction.writes {
            if let Write::ChangeRow {
                key, value: None, ..
            } = write
            {
                // Only the tables whose tests say otherwise have rows that others refer to.
                let until = transaction.unreferenced.entry(key.table);
                until.or_insert(Time::MAX);
            }
        }
        let shard = self.coordinator(&transaction);
        self.coordinators.push(shard);
        let token = self.sent.len();
        self.sent.push(transaction.clone());
        self.unanswered.insert(token, transaction.clone());
        let input = Input::Commit {
            reply_to: token,
            transaction,
        };
        (shard, input)
    }

    /// Commits some transactions with one sync for all of their shards, see `src/together.rs`.
    fn commit_together(&mut self, transactions: Vec<Transaction>) -> Result<(), StorageError> {
        let count = self.shard_count();
        let ids = transactions.iter().flat_map(|t| {
            let ids = t.writes.iter().map(|w| w.shard(count));
            ids.chain([t.coordinator(count)]) // It has no writes perhaps.
        });
        let ids: BTreeSet<_> = ids.collect();
        for shard in &ids {
            self.recover(shard.0 as usize)?;
        }
        let transactions = transactions.into_iter().map(|t| match self.send(t) {
            (
                coordinator,
                Input::Commit {
                    reply_to,
                    transaction,
                },
            ) => (coordinator, reply_to, transaction),
            _ => unreachable!("it sends nothing else"),
        });
        let transactions: Vec<_> = transactions.collect();
        self.together += transactions.len();
        self.now = self.now + self.rng.below(50) - 10;
        let looks = Cell::new(Found::default());
        let members = self.shards.iter_mut().filter(|s| ids.contains(&s.id()));
        let mut members: BTreeMap<_, _> = members
            .map(|shard| {
                let now = self.now + 5_000 * u64::from(shard.id().0);
                let member = Taken {
                    now,
                    unwritten: None,
                    before: None,
                    is_locked: false,
                    looks: (self.is_looking && self.now.get().is_multiple_of(4)).then_some(&looks),
                    shard,
                };
                (member.shard.id(), member)
            })
            .collect();
        let journal = self.journal.as_ref().expect("it has started");
        let outputs = together::commit(journal, &mut members, count, transactions, self.now)?;
        self.looks.add(looks.get());
        for (from, outputs) in outputs {
            let answers = outputs.iter().filter(|o| matches!(o, Output::Reply { .. }));
            self.answered_together += answers.count();
            self.deliver(from.0 as usize, outputs);
        }
        for shard in ids {
            self.shards[shard.0 as usize].maintain()?;
        }
        Ok(())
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
        if self.rng.below(3) == 0 {
            self.look_at_balances();
        }
        self.ask_for_balance(account);
    }

    /// Looks at a balance on each shard as of one time, without a message.
    fn look_at_balances(&mut self) {
        let seen: Option<Vec<_>> = self.shards.iter().map(Shard::seen).collect();
        let Some(at) = seen.and_then(|all| all.into_iter().max()) else {
            return; // They would have to be asked.
        };
        for place in 0..self.shards.len() {
            let account = (place, self.rng.below(ACCOUNTS_PER_SHARD));
            if self.stopped == Some(ShardId(place as u16)) {
                continue; // What it has can be ahead of its disk. The actor lets nobody look at it any more.
            }
            let Some((state, _)) = self.shards[place].settled(&Scope::Snapshot(at)) else {
                continue; // It would have to be asked.
            };
            assert!(state.has_rows_at(at), "nothing later can be there");
            let Some(row) =
                unless_failed(state.row_at(&balance_key(account), at), self.is_damaging)
            else {
                continue;
            };
            let row = row.expect("accounts stay");
            let (known_at, _) = lock(&self.known)[&account];
            assert!(
                row.posted_at >= known_at,
                "a look missed a payment to {account:?}"
            );
            let (_, found) = Balance::load(&to_numbers(&row.value, 4));
            lock(&self.past).push((account, at, found));
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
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
        if self.has_indexes && self.rng.below(20) == 0 {
            return self.random_index();
        }
        // If two of them had the same new keys, nobody would notice that one of them is only partly made.
        self.generated += 1;
        let unique = 1_000 + 10 * self.generated;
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

    /// Tells all shards, or one of them, about an index that they may know already.
    fn random_index(&mut self) -> Transaction {
        let indexes = [
            (ROWS, &[2][..]),
            (ENTRIES, &[3, 1]),
            (BALANCES, &[2]),
            (BALANCES, &[3, 2]),
        ];
        let i = self.rng.below(indexes.len() as u64) as usize;
        let shards = match self.rng.below(2) {
            0 => 0..self.disks.len(),
            _ => {
                let shard = self.random_shard();
                shard..shard + 1
            }
        };
        let (table, columns) = indexes[i];
        let writes = shards.map(|shard| Write::BuildIndex {
            shard: ShardId(shard as u16),
            index: TableNumber::new(100 + i as u32),
            table,
            columns: columns.into(),
            missing: [].into(),
        });
        all_of(writes.collect::<Vec<_>>())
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
        self.recover(shard)?;
        if self.do_job(shard)? {
            self.end_step(shard)?;
        }
        self.handle(shard, limit, false)?;
        self.end_step(shard)?;
        // Many tests wait until nobody has a message any more.
        while self.inboxes[shard].is_empty() && self.shards[shard].has_job() {
            self.do_job(shard)?;
            self.end_step(shard)?;
        }
        Ok(())
    }

    fn end_step(&mut self, shard: usize) -> Result<(), StorageError> {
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

    fn recover(&mut self, shard: usize) -> Result<(), StorageError> {
        if !self.recovered[shard] {
            self.shards[shard].recover()?;
            let outputs = self.shards[shard].confirm();
            self.recovered[shard] = true;
            self.deliver(shard, outputs);
        }
        Ok(())
    }

    /// Lets one shard handle part of its inbox, but doesn't confirm that. If the shard `has_copies`, even reads need that.
    fn handle(&mut self, shard: usize, limit: u64, has_copies: bool) -> Result<(), StorageError> {
        let available = self.inboxes[shard].len();
        let n = available.min(1 + self.rng.below(limit) as usize);
        let inputs: Vec<_> = self.inboxes[shard].drain(..n).collect();
        // Wall clocks sometimes go back, and each shard's is off by a different amount.
        self.now = self.now + self.rng.below(50) - 10;
        let now = self.now + 5_000 * shard as u64;
        // The actor of a shard without copies tries this first.
        let taken = match has_copies {
            true => Err(inputs),
            false => self.shards[shard].take_in_reads(inputs, now),
        };
        let inputs = match taken {
            Ok(reads) => {
                self.quick_batches += 1;
                for read in reads {
                    crate::shard::read(self.shards[shard].state(), read, &Pace::to_the_end());
                }
                return Ok(());
            }
            Err(inputs) => inputs,
        };
        if !self.is_looking || !self.now.get().is_multiple_of(4) {
            return self.shards[shard].handle(inputs, now);
        }
        self.batch(shard, |shard| shard.handle_unwritten(inputs, now))
    }

    /// If somebody looks while the disk works, they see nothing of the batch, or have to wait.
    fn batch(
        &mut self,
        shard: usize,
        work: impl FnOnce(&mut Shard<MemDisk, Token>) -> Result<Unwritten<MemDisk>, StorageError>,
    ) -> Result<(), StorageError> {
        let from = shard;
        let shard = &mut self.shards[shard];
        let before = self.is_looking.then(|| Look::at(shard, None)).transpose()?;
        let mut unwritten = work(shard)?;
        if let Some(before) = before {
            let found = Look::at(shard, Some(&before))?.check(&before);
            if !unwritten.is_empty() {
                self.looks.add(found);
            }
        }
        let early = shard.take_early();
        self.early += early.len();
        self.deliver(from, early);
        unwritten.write()?;
        self.shards[from].written(unwritten);
        Ok(())
    }

    /// Sometimes begins a job with the next message, or does the next step of one. Returns whether it did.
    fn do_job(&mut self, shard: usize) -> Result<bool, StorageError> {
        if !self.has_jobs || self.rng.below(2) == 0 {
            return Ok(false);
        }
        let now = self.now + 5_000 * shard as u64;
        if self.shards[shard].has_job() {
            self.steps += 1;
            self.batch(shard, |shard| shard.go_on_unwritten(now))?;
            return Ok(true);
        }
        let Some(input) = self.inboxes[shard].pop_front() else {
            return Ok(false);
        };
        let ready = Ready::new(input, self.shard_count());
        self.batch(shard, |shard| shard.begin_unwritten(ready, now))?;
        Ok(true)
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
        self.journal_disk.lose_power(&mut self.rng);
    }

    fn set_fuse(&mut self, operations: Option<u64>) {
        let fuse = operations.and_then(|n| Countdown::new(Fault::Crash, n));
        for shard in 0..self.disks.len() {
            self.set_shard_fuse(shard, &fuse);
        }
        self.journal_disk.set_fuse(&fuse);
    }

    fn set_shard_fuse(&self, shard: usize, fuse: &Fuse) {
        self.disks[shard].set_fuse(fuse);
        self.directories[shard].set_fuse(fuse);
    }

    /// Runs random traffic until the fuse stops the machine.
    fn run_until_crash(&mut self) {
        let operations = 1 + self.rng.below(120);
        self.set_fuse(Some(operations));
        let mut result = self.start();
        while result.is_ok() {
            match self.rng.below(6) {
                0 | 1 => {
                    let transaction = self.random_transaction();
                    self.submit(transaction);
                }
                5 => {
                    let count = 1 + self.rng.below(4);
                    let mut transactions = Vec::new();
                    for _ in 0..count {
                        // Sometimes a client sends one again at the same time.
                        let again = transactions.last().filter(|_| self.rng.below(8) == 0);
                        let next = again.cloned();
                        transactions.push(next.unwrap_or_else(|| self.random_transaction()));
                    }
                    result = self.commit_together(transactions);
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

    /// Writes what the shards have left for their next batch, so the logs lead to what is in memory.
    fn write_rest(&mut self) -> Result<(), StorageError> {
        self.shards.iter_mut().try_for_each(Shard::write_rest)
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
                    Record::Held { attempt, .. } | Record::Staged { attempt, .. } => {
                        note_hold(attempt, e.at);
                    }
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
            // A job of a single shard also decides an attempt, and nobody else logs a hold for it.
            let is_later = held.get(&attempt).is_none_or(|held| at > *held);
            assert!(is_later, "{attempt:?} became final before a hold");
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

/// Whether a simulation with this seed has jobs. It doesn't go with whatever else depends on the seed, so that each of that happens
/// with jobs and without.
fn has_jobs(seed: u64) -> bool {
    (seed / 24) % 2 == 1
}

/// Whether the transactions of a simulation have any of their shards as coordinator.
fn goes_anywhere(seed: u64) -> bool {
    (seed / 12).is_multiple_of(2)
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
    let (mut looks, mut steps, mut quick_batches) = (Found::default(), 0, 0);
    let (mut together, mut answered_together) = (0, 0);
    let (mut cross_shard, mut reads, mut runs) = (0, 0, 0);
    for seed in seeds(400) {
        let shards = 1 + seed as usize % 4;
        println!("seed {seed}"); // Shown only if the test fails.
        // From a few rows to a few hundred.
        let mut c = Cluster::with_memory(seed, shards, 500 << (seed % 8));
        c.has_jobs = has_jobs(seed);
        c.goes_anywhere = goes_anywhere(seed);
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

        c.write_rest().unwrap();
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
        looks.add(c.looks);
        steps += c.steps;
        quick_batches += c.quick_batches;
        together += c.together;
        answered_together += c.answered_together;
        reads += c.reads.load(Ordering::Relaxed);
    }
    println!("{crashes} crashes, {acknowledged} rows, {payments} payments, {rejected} refused");
    println!("{cross_shard} transactions across shards, {reads} reads, up to {runs} runs");
    // Guards against a change that quietly stops the simulation from testing anything.
    assert!(crashes >= 4_000 && cross_shard > 5_000 && rejected > 1_000);
    let Found { all, snapshots } = looks;
    assert!(all > 1_000 && snapshots > 1_000, "{all}, {snapshots}");
    assert!(steps > 1_000, "{steps}");
    assert!(quick_batches > 1_000, "{quick_batches}");
    assert!(together > 40_000, "{together}");
    assert!(answered_together > 30_000, "{answered_together}");
    println!("{answered_together} of {together} answered at once");
    assert!(acknowledged > 20_000 && payments > 2_000 && reads > 5_000 && runs > 5);
}

/// A shard of [`Cluster::commit_together`].
struct Taken<'a> {
    shard: &'a mut Shard<MemDisk, Token>,
    now: Time,
    unwritten: Option<Unwritten<MemDisk>>,
    /// What could be seen before, if somebody looks.
    before: Option<Look>,
    looks: Option<&'a Cell<Found>>,
    is_locked: bool,
}

impl Taken<'_> {
    /// Whoever looks now sees nothing of the transaction, or has to wait.
    fn look(&self) -> Result<(), StorageError> {
        if let (Some(looks), Some(before)) = (self.looks, &self.before) {
            let found = Look::at(self.shard, Some(before))?.check(before);
            let mut all = looks.get();
            all.add(found);
            looks.set(all);
        }
        Ok(())
    }
}

impl Member<Token> for Taken<'_> {
    fn handle(
        &mut self,
        inputs: Vec<Input<Token>>,
        is_member: &dyn Fn(ShardId) -> bool,
    ) -> Result<Vec<Output<Token>>, StorageError> {
        if self.looks.is_some() && self.before.is_none() {
            self.before = Some(Look::at(self.shard, None)?);
        }
        let outputs = self.shard.handle_part(inputs, self.now, is_member)?;
        self.look()?;
        Ok(outputs)
    }

    fn change(
        &mut self,
        f: &mut dyn FnMut(&mut dyn Direct<Token>) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        if self.looks.is_some() && self.before.is_none() {
            self.before = Some(Look::at(self.shard, None)?);
        }
        f(self.shard.change())?;
        self.look()
    }

    fn unwritten(&mut self) -> Result<(u64, Vec<u8>), StorageError> {
        Ok(self.unwritten.insert(self.shard.end_batch()).new_frames())
    }

    fn write(&mut self, offset: u64, bytes: &[u8]) -> Result<(), StorageError> {
        let unwritten = self.unwritten.as_mut().expect("it was asked for");
        unwritten.write_frames(offset, bytes)
    }

    fn lock(&mut self) {
        self.is_locked = true;
    }

    fn confirm(&mut self) -> Vec<Output<Token>> {
        assert!(self.is_locked);
        self.shard
            .written(self.unwritten.take().expect("it was asked for"));
        self.shard.confirm()
    }

    fn unlock(&mut self) {
        assert!(self.unwritten.is_none());
    }
}

/// The same as the next test for a transaction that one thread makes with the journal.
#[test]
fn a_transaction_with_one_sync_is_whole_after_a_crash_at_any_point() {
    let transaction = |local| all_of([insert(0, local, 10), insert(1, local, 10)]);
    let (mut posted, mut dropped, mut survived) = (0, 0, 0);
    // The journal and two logs are written, and only the journal is synced.
    for operation in 1..=10 {
        for seed in 0..60 {
            let mut c = Cluster::new(seed, 2);
            // Some of them come after the journal has begun again.
            for local in 0..seed % 30 {
                c.commit_together(vec![transaction(100 + local)]).unwrap();
            }
            c.set_fuse(Some(operation));
            let result = c.commit_together(vec![transaction(1)]);
            let is_answered = c.acknowledged.contains_key(&row_key(0, 1));
            assert_eq!(result.is_ok(), is_answered);
            survived += usize::from(is_answered);
            c.crash();
            c.set_fuse(None);
            c.start().unwrap();
            let is_there = |shard: usize, c: &Cluster| {
                let row = c.shards[shard].state().row(&row_key(shard, 1));
                row.unwrap().is_some()
            };
            // Nobody has to ask anybody: everything of it is there at once, or nothing.
            assert_eq!(is_there(0, &c), is_there(1, &c));
            c.drain();
            c.check_settled();
            match is_there(0, &c) {
                true => posted += 1,
                false => dropped += 1,
            }
            c.submit(transaction(1));
            c.drain();
            c.check_settled();
            assert!(c.acknowledged.contains_key(&row_key(1, 1)));
        }
    }
    assert!(posted > survived && dropped > 0 && survived > 0);
}

fn place(write: &Write) -> ShardId {
    write.shard(ShardCount::new(u16::MAX).unwrap())
}

/// Crashes one transaction across shards at every disk operation, with every mix of what survives.
#[test]
fn a_transaction_is_whole_after_a_crash_at_any_point() {
    let transaction = |local| all_of([insert(0, local, 10), insert(1, local, 10)]);
    // Four batches are written, each with a write and a sync: a hold on each shard, and then that they are made.
    let operations = [(true, 8), (false, 8)];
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
            // That the other shard has it too is only written now, so it can also get lost whole.
            let result = result.and_then(|()| c.write_rest());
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
