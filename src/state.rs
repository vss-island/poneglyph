//! Everything one shard knows. It can always be rebuilt by replaying the shard's log.
//!
//! [`State::check`] decides whether changes are allowed, and [`State::apply`] makes them. Live
//! requests and recovery share `apply`, so a restart always rebuilds the rows that clients saw.
//!
//! Undecided transactions are in memory. Rows are in the [`Store`], which also keeps a copy of the rest
//! from time to time. So a restart only has to replay the end of the log.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use hashbrown::{HashMap, HashSet};
use serde::{Deserialize, Serialize};

use crate::adders::{Adders, fits};
use crate::entry;
use crate::indexes::{Index, IndexEntry, Known, Progress, Usable};
use crate::keyed::{KeyMap, KeySet};
use crate::log::{LogIdentity, LogPosition, Replay};
use crate::looks::{LastChanges, Look, Lookers};
use crate::numbers::{AttemptNumber, Lsn, RowPlace, ShardCount, TableNumber, Time};
use crate::old_rows::OldRows;
use crate::record::{
    Attempt, Entry, Key, LoggedWrite, Record, TABLES_SHARD, put_attempt, put_bytes, put_index,
    put_numbers, put_shards, put_writes, take, take_attempt, take_bytes, take_index, take_numbers,
    take_shards, take_writes,
};
use crate::references::References;
use crate::shard::MAX_TRANSACTION;
use crate::sql::addition::{Addition, add_to, additions, load_row};
use crate::sql::catalog::TableIndex;
use crate::sql::change::{Step, work_out};
use crate::storage::{Directory, StorageError};
use crate::store::{Checkpoint, Direction, Keys, Near, NearRanges, Scan, Store};
use crate::types::{
    Duplicate, Redefined, Reject, RowKey, RowRange, ShardId, Steps, Unreferenced, Version,
    Versions, Write,
};
use crate::watchers::Watchers;

/// One shard's part of an undecided transaction.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Hold {
    /// The other shards, if this one coordinates.
    pub participants: Vec<ShardId>,
    /// When the coordinator started the attempt, by its clock.
    pub prepared_at: Time,
    /// The same for this shard's hold. The transaction can only be posted later. Once a job makes the writes of a transaction that
    /// this shard coordinates, it is the time just before they are posted.
    pub held_at: Time,
    pub writes: Vec<LoggedWrite>,
    /// Whether the log has this hold. If not, this shard coordinates or is still checking its part, and a restart calls it off.
    pub is_logged: bool,
    /// Once a job has begun to make the writes: their posting time, and how many are made. See `src/shard/job.rs`.
    pub posting: Option<(Time, usize)>,
}

/// Why a check failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Problem {
    /// The write with this index can't be made.
    Rejected(usize, Reject),
    /// An undecided transaction is about to write the same key.
    HeldBy(Attempt),
}

/// A shard's part of a transaction: writes with their index in the whole.
pub(crate) type Part = Vec<(usize, Write)>;

/// The result of a check that found nothing wrong.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Checked {
    /// Writes that were already made. They must be left out, and the rest checked again.
    pub duplicates: Vec<Duplicate>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Row {
    pub value: Arc<[u8]>,
    pub posted_at: Time,
}

/// A row with its key as in its [`RowKey`].
type KeyAndRow = (Arc<[u8]>, Row);

/// Reads the posting time and the rest of a value in the store.
type Decode = fn(&[u8]) -> Option<(Time, &[u8])>;

/// See [`State::rows_by_index`].
pub(crate) struct Indexed {
    pub entry: Arc<[u8]>,
    pub is_cut: bool,
    /// With its key as in its [`RowKey`].
    pub row: Option<(Arc<[u8]>, Row)>,
}

/// Bytes of rows that get their entries in one go, roughly.
const BUILD_STEP: usize = if cfg!(test) { 300 } else { 64 << 10 };

/// A table definition. Its position in [`State::tables`] is its number.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Table {
    pub name: Arc<str>,
    /// Empty if the table was dropped. It stays in the list, because its number is never used again.
    pub definition: Arc<[u8]>,
    /// When it was made, also if it was dropped. A backup counts with it which numbers existed at a time.
    pub posted_at: Time,
    pub version: Version,
}

impl Table {
    pub fn is_dropped(&self) -> bool {
        self.definition.is_empty()
    }
}

/// How often this list has changed: once for each table that was made, each that was dropped, and each new definition.
pub(crate) fn changes(tables: &[Table]) -> u64 {
    let changes = tables.iter().map(|table| {
        let dropped = u64::from(table.is_dropped());
        1 + dropped + u64::from(table.version)
    });
    changes.sum()
}

/// What [`State::check`] has found so far.
pub(crate) struct Check {
    checked: Checked,
    writes: Vec<LoggedWrite>,
    size: usize,
    /// How many of the writes are held.
    held: usize,
    new_rows: Option<KeySet<Key>>,
    /// The attempt that already holds what was checked, if it is checked in steps.
    own: Option<Attempt>,
}

impl Check {
    fn new(len: usize) -> Self {
        Self {
            checked: Checked::default(),
            writes: Vec::with_capacity(len),
            size: 0,
            held: 0,
            new_rows: None,
            own: None,
        }
    }

    /// For [`State::hold_some`]. The attempt must have [begun](State::begin_hold).
    pub fn of(attempt: Attempt, len: usize) -> Self {
        Self {
            own: Some(attempt),
            ..Self::new(len)
        }
    }

    pub fn is_small_enough(&self, part: &[(usize, Write)]) -> Result<(), Problem> {
        if self.size > MAX_TRANSACTION {
            let (index, _) = part[0];
            return Err(Problem::Rejected(index, Reject::TransactionTooLarge));
        }
        Ok(())
    }

    /// What it holds now.
    pub fn held(&self) -> &[LoggedWrite] {
        &self.writes[..self.held]
    }

    pub fn has_no_duplicates(&self) -> bool {
        self.checked.duplicates.is_empty()
    }

    /// The result, once everything was checked.
    pub fn end(self) -> (Checked, Vec<LoggedWrite>) {
        (self.checked, self.writes)
    }
}

/// The undecided transaction that is about to write a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Holder {
    attempt: Attempt,
    /// It changes a row that is there both before and afterwards.
    keeps_row: bool,
}

pub(crate) struct State {
    shard: ShardId,
    shard_count: ShardCount,
    /// Shared with everybody who has asked for them.
    tables: Arc<Vec<Table>>,
    holds: HashMap<Attempt, Hold>,
    /// The keys that the holds are about to write, except for those that they only add to or watch.
    held_keys: KeyMap<Key, Holder>,
    /// The rows that the holds are about to add to.
    adders: KeyMap<RowKey, Adders>,
    /// The rows that must stay as they are until the holds end.
    watchers: KeyMap<RowKey, Watchers>,
    /// The rows that must be there until the holds end. They can change.
    needed: KeyMap<RowKey, Watchers>,
    /// Those for which nothing may change where they have looked until the holds end.
    lookers: Lookers,
    last_changes: LastChanges,
    references: References,
    /// The holds of other shards that add to rows, and the one whose writes are being made in steps, by [`Hold::held_at`].
    adding: BTreeSet<(Time, Attempt)>,
    /// Has the rows, and the posting time of every transaction that this shard coordinated, for shards
    /// that ask.
    store: Store,
    /// What the last changes of rows replaced.
    old_rows: OldRows,
    /// Nothing that is there has changed after this time.
    changed_at: Time,
    /// By their table.
    indexes: BTreeMap<TableNumber, Vec<Index>>,
    /// The numbers of all tables and indexes that were dropped. Nobody can write to them, and
    /// what they had goes away over time.
    dropped: BTreeSet<TableNumber>,
    /// How often each table and index was redefined, if it ever was. That stays when it is dropped.
    versions: Versions,
    /// The undecided transaction that is about to drop or redefine these.
    changing: Option<(Attempt, Vec<TableNumber>)>,
    /// The store has not heard yet of all that was dropped.
    has_garbage: bool,
    /// The attempt whose hold comes next, but its writes are held already.
    held_ahead: Option<Attempt>,
    /// The attempt whose writes are being made in steps.
    posting: Option<Attempt>,
    /// The end of the log at the last [`Self::maintain`], if nothing was applied since.
    unchanged_since: Option<LogPosition>,
    /// The attempts of other shards that this one has posted lately.
    posted: Posted,
    /// The highest [`Record::Ceiling`].
    ceiling: Time,
    /// The highest [`Record::Attempts`].
    attempts: AttemptNumber,
    /// The most log to replay after a restart, in bytes, and how much of the log was there when the
    /// state was last saved.
    max_replay: u64,
    saved: u64,
}

impl State {
    /// Opens what the store has. The log must then be replayed from the returned position on, or
    /// from its beginning if there is none.
    ///
    /// The store writes to disk whenever it has taken in about `memory` bytes.
    pub fn open(
        directory: Box<dyn Directory>,
        identity: &LogIdentity,
        memory: usize,
    ) -> Result<(Self, Option<LogPosition>), StorageError> {
        let (store, checkpoint) = Store::open(directory, *identity, memory, entry::FILTERED)?;
        let last_at = checkpoint
            .as_ref()
            .map_or(Time::ZERO, |c| c.position.last_at);
        let mut state = Self {
            shard: identity.shard,
            shard_count: identity.shard_count,
            tables: Arc::default(),
            holds: HashMap::new(),
            held_keys: KeyMap::new(),
            adders: KeyMap::new(),
            watchers: KeyMap::new(),
            needed: KeyMap::new(),
            lookers: Lookers::default(),
            last_changes: LastChanges::new(last_at),
            references: References::new(last_at),
            adding: BTreeSet::new(),
            store,
            old_rows: OldRows::new(memory, last_at),
            changed_at: last_at,
            indexes: BTreeMap::new(),
            dropped: BTreeSet::new(),
            versions: Versions::new(),
            changing: None,
            has_garbage: false,
            held_ahead: None,
            posting: None,
            unchanged_since: None,
            posted: Posted::new(last_at),
            ceiling: Time::ZERO,
            attempts: AttemptNumber::new(0),
            max_replay: 4 * memory as u64,
            saved: 0,
        };
        let Some(checkpoint) = checkpoint else {
            return Ok((state, None));
        };
        state
            .load_extra(&checkpoint.extra)
            .ok_or_else(|| unreadable("what was open at the checkpoint"))?;
        state.store.forget(state.garbage());
        state.saved = checkpoint.position.offset;
        Ok((state, Some(checkpoint.position)))
    }

    /// About how many bytes these tables and indexes have here, or everything.
    pub fn size_of(&self, tables: Option<&[TableNumber]>) -> u64 {
        let Some(tables) = tables else {
            return self.store.size();
        };
        let mut tables = tables.to_vec();
        tables.sort_unstable();
        let keys = entry::all_keys(tables);
        keys.iter().map(|keys| self.store.size_of(keys)).sum()
    }

    /// Whether a read has found that the store is damaged.
    pub fn is_damaged(&self) -> bool {
        self.store.is_damaged()
    }

    /// Everything that is not in the store as entries: the ceiling, the numbers of attempts, the tables
    /// the logged holds, the indexes, and what was dropped.
    fn extra(&self) -> Vec<u8> {
        let mut out = self.extra_without_indexes();
        // Older versions can still read this if there is none.
        let has_versions = !self.versions.is_empty();
        if !self.indexes.is_empty() || !self.dropped.is_empty() || has_versions {
            let indexes = self.indexes.values().flatten();
            out.extend((indexes.clone().count() as u32).to_le_bytes());
            for index in indexes {
                put_index(
                    &mut out,
                    index.number,
                    index.table,
                    &index.columns,
                    index.known.bytes(),
                );
                out.extend(index.usable_from.to_le_bytes());
                match &index.progress {
                    Progress::Building(from) => {
                        out.push(0);
                        put_bytes(&mut out, from);
                    }
                    Progress::Ready => out.push(1),
                }
            }
        }
        if !self.dropped.is_empty() || has_versions {
            put_numbers(&mut out, self.dropped.iter().copied());
        }
        if has_versions {
            out.extend((self.versions.len() as u32).to_le_bytes());
            for (number, version) in &self.versions {
                out.extend(number.to_le_bytes());
                out.extend(version.to_le_bytes());
            }
        }
        out
    }

    fn extra_without_indexes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(self.ceiling.to_le_bytes());
        out.extend(self.attempts.to_le_bytes());
        out.extend((self.tables.len() as u32).to_le_bytes());
        for table in &*self.tables {
            put_bytes(&mut out, table.name.as_bytes());
            put_bytes(&mut out, &table.definition);
            out.extend(table.posted_at.to_le_bytes());
        }
        let mut holds = self.holds();
        holds.retain(|_, hold| hold.is_logged);
        out.extend((holds.len() as u32).to_le_bytes());
        for (attempt, hold) in holds {
            put_attempt(&mut out, attempt);
            put_shards(&mut out, &hold.participants);
            out.extend(hold.prepared_at.to_le_bytes());
            out.extend(hold.held_at.to_le_bytes());
            put_writes(&mut out, &hold.writes);
        }
        out
    }

    fn load_extra(&mut self, mut input: &[u8]) -> Option<()> {
        let input = &mut input;
        self.ceiling = Time::from_le_bytes(take(input)?);
        self.attempts = AttemptNumber::from_le_bytes(take(input)?);
        for _ in 0..u32::from_le_bytes(take(input)?) {
            Arc::make_mut(&mut self.tables).push(Table {
                name: std::str::from_utf8(take_bytes(input)?).ok()?.into(),
                definition: take_bytes(input)?.into(),
                posted_at: Time::from_le_bytes(take(input)?),
                version: 0,
            });
        }
        for _ in 0..u32::from_le_bytes(take(input)?) {
            let attempt = take_attempt(input)?;
            let hold = Hold {
                participants: take_shards(input)?,
                prepared_at: Time::from_le_bytes(take(input)?),
                held_at: Time::from_le_bytes(take(input)?),
                writes: take_writes(input)?,
                is_logged: true,
                posting: None,
            };
            self.add_hold(attempt, hold).ok()?;
        }
        if !input.is_empty() {
            for _ in 0..u32::from_le_bytes(take(input)?) {
                let (number, table, columns, missing) = take_index(input)?;
                let usable_from = Time::from_le_bytes(take(input)?);
                let progress = match take(input)? {
                    [0] => Progress::Building(take_bytes(input)?.into()),
                    [1] => Progress::Ready,
                    _ => return None,
                };
                self.indexes.entry(table).or_default().push(Index {
                    number,
                    table,
                    columns,
                    known: Known::from_bytes(missing),
                    usable_from,
                    progress,
                });
            }
        }
        if !input.is_empty() {
            self.dropped = take_numbers(input)?.into_iter().collect();
        }
        if !input.is_empty() {
            for _ in 0..u32::from_le_bytes(take(input)?) {
                let number = TableNumber::from_le_bytes(take(input)?);
                let version = Version::from_le_bytes(take(input)?);
                self.versions.insert(number, version);
                if self.shard == TABLES_SHARD {
                    Arc::make_mut(&mut self.tables)
                        .get_mut(number.get() as usize)?
                        .version = version;
                }
            }
        }
        input.is_empty().then_some(())
    }

    /// Must be called now and then with the end of the log. The state must be exactly what the log
    /// has up to there, and the log must be synced. Writes the state to disk, a bit at a time.
    pub fn maintain(&mut self, position: LogPosition) -> Result<(), StorageError> {
        self.start_maintaining(position)?;
        self.store.keep_up()
    }

    /// Does the same, except for what [`Self::keep_up_a_bit`] has to do after it.
    pub fn start_maintaining(&mut self, position: LogPosition) -> Result<(), StorageError> {
        if self.is_posting() {
            return Ok(()); // It isn't what the log says.
        }
        if self.store.is_full() || position.offset - self.saved >= self.max_replay {
            self.save(position)?;
        }
        self.unchanged_since = Some(position);
        self.build_indexes()
    }

    /// Does a step of [`Self::maintain`]. Returns whether there is more.
    pub fn keep_up_a_bit(&mut self) -> Result<bool, StorageError> {
        self.store.keep_up_a_bit()
    }

    /// Whether [`Self::work`] has something to do.
    pub fn has_work(&self) -> bool {
        self.store.has_work() || self.can_build() || self.can_clean()
    }

    /// Does a small piece of the work on disk that [`Self::maintain`] would do later.
    pub fn work(&mut self) -> Result<(), StorageError> {
        if let Some(position) = self.unchanged_since
            && self.can_clean()
        {
            self.save(position)?;
        }
        self.build_indexes()?;
        self.store.step()
    }

    fn save(&mut self, position: LogPosition) -> Result<(), StorageError> {
        self.saved = position.offset;
        self.has_garbage = false;
        let extra = self.extra();
        let garbage = self.garbage();
        self.store.freeze(Checkpoint { position, extra }, garbage)
    }

    /// Whether it helps to save the state now, so that the store can get rid of what was dropped.
    fn can_clean(&self) -> bool {
        !self.is_posting()
            && self.has_garbage
            && self.unchanged_since.is_some()
            && !self.store.is_frozen()
    }

    /// The keys of everything that was dropped.
    fn garbage(&self) -> Vec<Keys> {
        entry::all_keys(self.dropped.iter().copied())
    }

    /// Whether an index lacks entries, and the store has room for them.
    fn can_build(&self) -> bool {
        let mut indexes = self.indexes.values().flatten();
        indexes.any(|i| matches!(i.progress, Progress::Building(_)))
            && (self.unchanged_since.is_some() || !self.store.is_full())
    }

    /// Makes the entries of an index for some more rows, if there is one that lacks them.
    fn build_indexes(&mut self) -> Result<(), StorageError> {
        if !self.can_build() {
            return Ok(());
        }
        if let Some(position) = self.unchanged_since
            && self.store.is_full()
        {
            self.save(position)?;
        }
        let mut indexes = self.indexes.values().flatten();
        let next = indexes.find_map(|index| match &index.progress {
            Progress::Building(from) => Some((index.clone(), from.clone())),
            _ => None,
        });
        let Some((index, start)) = next else {
            return Ok(());
        };
        let range = RowRange { start, end: None };
        let mut entries = Vec::new();
        let mut size = 0;
        let mut progress = Progress::Ready;
        for found in self.rows(index.table, &range, Direction::Ascending)? {
            let (key, row) = found?;
            size += 100 + key.len() + row.value.len();
            let entry = index.entry(&key, &row.value);
            entries.extend(entry.ok_or_else(|| unreadable("a row"))?);
            if size >= BUILD_STEP {
                progress = Progress::Building([&key, &[0][..]].concat());
                break;
            }
        }
        for entry in entries {
            let key = entry::index_key(index.number, &entry.key);
            self.store.put(&key, &entry.value());
        }
        let mut indexes = self.indexes.values_mut().flatten();
        if let Some(index) = indexes.find(|i| i.number == index.number) {
            index.progress = progress;
        }
        Ok(())
    }

    /// Changes the entries of a row whose value changes at a time.
    fn index(
        &mut self,
        key: &RowKey,
        old: Option<&[u8]>,
        new: Option<&[u8]>,
        at: Time,
    ) -> Result<(), Wrong> {
        for index in self.indexes.get(&key.table).into_iter().flatten() {
            let entry = |row: &[u8]| {
                let entry = index.entry(&key.key, row);
                entry.ok_or_else(|| format!("{key:?} has a value that can't be read"))
            };
            let old = old.map(entry).transpose()?.flatten();
            let new = new.map(entry).transpose()?.flatten();
            if old == new {
                continue;
            }
            if let Some(old) = old {
                self.store.delete(&entry::index_key(index.number, &old.key));
                let row = Row {
                    value: old.value().into(),
                    // Whoever finds it looks whether the row had it then.
                    posted_at: Time::ZERO,
                };
                self.old_rows.add(&index.old_key(&old), row, at);
            }
            if let Some(new) = new {
                let key = entry::index_key(index.number, &new.key);
                self.store.put(&key, &new.value());
            }
        }
        Ok(())
    }

    /// Whether the table has an index that isn't in this list.
    pub fn has_other_indexes(&self, table: TableNumber, known: &[TableIndex]) -> bool {
        let mut indexes = self.indexes.get(&table).into_iter().flatten();
        indexes.any(|i| known.iter().all(|known| known.number != i.number))
    }

    fn table_with_name(&self, name: &str) -> Option<(TableNumber, &Table)> {
        let mut tables = self.tables.iter().zip(0..);
        let found = tables.find(|(table, _)| *table.name == *name && !table.is_dropped());
        found.map(|(table, number)| (TableNumber::new(number), table))
    }

    fn find_index(&self, number: TableNumber) -> Option<&Index> {
        self.indexes.values().flatten().find(|i| i.number == number)
    }

    /// Whether a read can use an index to find all rows that were there at a time.
    pub fn usable(&self, index: TableNumber, at: Time) -> Usable {
        match self.find_index(index) {
            None => Usable::Unknown,
            Some(i) if i.progress == Progress::Ready && at >= i.usable_from => Usable::Yes,
            Some(_) => Usable::NotYet,
        }
    }

    /// The shard has promised to post nothing up to this time, not even after a restart.
    pub fn ceiling(&self) -> Time {
        self.ceiling
    }

    /// No attempt of this shard had this number or a higher one, unless the log is from an older
    /// version. Then the number was the position of a record.
    pub fn attempts(&self) -> AttemptNumber {
        self.attempts
    }

    /// Holds an attempt that no other shard has a part in. The log doesn't have that.
    pub fn hold_own(&mut self, number: AttemptNumber, hold: Hold) -> Result<(), StorageError> {
        let result = self.add_hold(self.own(number), hold);
        result.map_err(StorageError::Corrupt)
    }

    fn own(&self, number: AttemptNumber) -> Attempt {
        Attempt {
            coordinator: self.shard,
            number,
        }
    }

    pub fn hold(&self, attempt: Attempt) -> Option<&Hold> {
        self.holds.get(&attempt)
    }

    /// The holds that are about to write a key.
    pub fn holders(&self, key: &Key) -> Vec<Attempt> {
        let adders = match key {
            Key::Row(key) => self.adders.get(key),
            Key::Table(_) | Key::Index(..) | Key::Tables(_) | Key::Looks(_) => None,
        };
        let adders = adders.into_iter().flat_map(Adders::attempts);
        let holder = self.held_keys.get(key).map(|h| h.attempt);
        let changing = match key {
            Key::Row(key) => self.changing(key.table),
            Key::Table(_) | Key::Index(..) | Key::Tables(_) | Key::Looks(_) => None,
        };
        adders.chain(holder).chain(changing).collect()
    }

    /// Whether a table or an index was dropped.
    pub fn is_dropped(&self, number: TableNumber) -> bool {
        self.dropped.contains(&number)
    }

    /// How often a table or an index was redefined.
    pub fn version(&self, number: TableNumber) -> Version {
        self.versions.get(&number).copied().unwrap_or(0)
    }

    /// The undecided transaction that is about to drop or redefine a table or an index.
    fn changing(&self, number: TableNumber) -> Option<Attempt> {
        let (attempt, numbers) = self.changing.as_ref()?;
        numbers.contains(&number).then_some(*attempt)
    }

    /// The undecided transaction that is about to make a table or an index.
    fn making_tables(&self) -> Option<Attempt> {
        let new = self.holds.iter().filter(|(_, hold)| {
            let mut writes = hold.writes.iter();
            writes.any(|write| matches!(write, LoggedWrite::CreateTable { .. }))
        });
        new.map(|(attempt, _)| *attempt).max()
    }

    /// How often the list of tables has changed.
    fn changes(&self) -> u64 {
        changes(&self.tables)
    }

    /// Undecided transactions. The order is fixed, so that a simulation can be repeated.
    pub fn holds(&self) -> BTreeMap<Attempt, &Hold> {
        self.holds.iter().map(|(a, h)| (*a, h)).collect()
    }

    /// Whether something is held that is [unsettled](Self::is_unsettled).
    pub fn is_held_by_others(&self) -> bool {
        self.holds.keys().any(|a| self.is_unsettled(*a))
    }

    /// Whether a client may already know what has become of this undecided transaction, although not all of that can be seen here.
    pub fn is_unsettled(&self, attempt: Attempt) -> bool {
        // Nobody can know anything about an own one that isn't logged yet, or that needs no other shard.
        attempt.coordinator != self.shard
            || self.posting == Some(attempt)
            || self.holds.get(&attempt).is_some_and(|hold| hold.is_logged)
    }

    pub fn has_holds(&self) -> bool {
        !self.holds.is_empty()
    }

    /// The posting time of a transaction that this shard coordinated.
    pub fn committed(&self, attempt: AttemptNumber) -> Result<Option<Time>, StorageError> {
        let found = self.store.get(&entry::decision_key(attempt))?.map(|value| {
            let at = value.try_into().map(Time::from_le_bytes);
            at.map_err(|_| unreadable("a decision"))
        });
        found.transpose()
    }

    pub fn row(&self, key: &RowKey) -> Result<Option<Row>, StorageError> {
        let found = self.store.look(&entry::row_key(key), to_row)?;
        found
            .map(|row| row.ok_or_else(|| unreadable("a row")))
            .transpose()
    }

    /// Gives `take` a row that is there now, without a copy.
    pub fn look_at_row<R>(
        &self,
        table: TableNumber,
        key: &[u8],
        take: impl FnOnce(Time, &[u8]) -> R,
    ) -> Result<Option<R>, StorageError> {
        let take = |value: &[u8]| entry::decode_row(value).map(|(at, row)| take(at, row));
        let found = self.store.look(&entry::row_key_in(table, key), take)?;
        found
            .map(|taken| taken.ok_or_else(|| unreadable("a row")))
            .transpose()
    }

    /// To look at many rows of a table that are there now, which may often come in this direction.
    pub fn rows_near(&self, table: TableNumber, direction: Direction) -> NearRows<'_> {
        let keys = entry::row_keys(table, &RowRange::default());
        NearRows {
            rows: Near::new(&self.store, keys, direction),
            table,
        }
    }

    /// When a row was posted, if there is one.
    fn posted_at(&self, key: &RowKey) -> Result<Option<Time>, StorageError> {
        let time = |value: &[u8]| entry::decode_row(value).map(|(at, _)| at);
        let found = self.store.look(&entry::row_key(key), time)?;
        found
            .map(|at| at.ok_or_else(|| unreadable("a row")))
            .transpose()
    }

    /// The latest time as of which a read can look at everything on this shard, or [`Time::MAX`] if it can
    /// look at what is there now. With a key, this is only about that row.
    ///
    /// When a transaction adds to a row, others can be posted later and still have an earlier time. So
    /// what is there now can be something that never was, and its posting time doesn't say which others
    /// are missing. Before the earliest hold, nothing can change any more. A read has waited for all
    /// holds that are earlier than something that its client may know of.
    pub fn latest_time(&self, key: Option<&RowKey>) -> Time {
        let Some(key) = key else {
            return self.adding.first().map_or(Time::MAX, |(at, _)| *at);
        };
        let adders = self.adders.get(key).into_iter().flat_map(Adders::attempts);
        // This shard gives its own transactions a later time than everything that is there, but others can overtake a job.
        let others = adders.filter(|a| self.is_unsettled(*a));
        let times = others.filter_map(|a| Some(self.holds.get(&a)?.held_at));
        times.min().unwrap_or(Time::MAX)
    }

    /// Whether everything is as it was at a time that a read may look at. Then there is no need to look for older rows.
    pub fn is_same_since(&self, at: Time) -> bool {
        at >= self.changed_at
    }

    /// Whether rows can still be read as they were at a time.
    pub fn has_rows_at(&self, at: Time) -> bool {
        self.old_rows.reach_back_to(at)
    }

    /// A row as it was at a time. The state must still [have](Self::has_rows_at) that.
    pub fn row_at(&self, key: &RowKey, at: Time) -> Result<Option<Row>, StorageError> {
        let now = self.row(key)?.filter(|row| row.posted_at <= at);
        Ok(now.or_else(|| self.old_rows.row_at(key, at).cloned()))
    }

    /// The rows of a table with their keys, in the order of these.
    pub fn rows<'a>(
        &'a self,
        table: TableNumber,
        range: &RowRange,
        direction: Direction,
    ) -> Result<impl Iterator<Item = Stored<KeyAndRow>> + use<'a>, StorageError> {
        let keys = entry::row_keys(table, range);
        let scan = self.store.scan_in(keys, direction)?;
        Ok(decoded(scan, |key, value| {
            Some((entry::decode_row_key(key)?.into(), to_row(value)?))
        }))
    }

    /// The same for the rows that were there at a time. The state must still
    /// [have](Self::has_rows_at) that.
    ///
    /// A key without a row at that time can give `None`. So a read can stop at any key and go on
    /// [beyond](RowRange::beyond) it later, also if rows have changed in between.
    pub fn rows_at(
        &self,
        table: TableNumber,
        at: Time,
        range: &RowRange,
        direction: Direction,
    ) -> Result<PastRows<'_>, StorageError> {
        let keys = entry::row_keys(table, range);
        self.past_rows(keys, entry::decode_row, table, at, range, direction)
    }

    /// Finds rows that were there at a time by the entries of an index, in the order of these. The index must be
    /// [usable](Self::usable) for that time.
    ///
    /// Gives the key of the entry, whether its values were cut off, and the row if it had this entry then.
    /// So a read can go on after any entry, as in [`Self::rows_at`].
    pub fn rows_by_index<'a>(
        &'a self,
        index: TableNumber,
        at: Time,
        range: &RowRange,
        direction: Direction,
    ) -> Result<impl Iterator<Item = Stored<Indexed>> + use<'a>, StorageError> {
        let found = self.find_index(index);
        let index = found.ok_or_else(|| unreadable("an unknown index"))?;
        let keys = entry::index_keys(index.number, range);
        let table = index.old_table();
        // An entry has no time of its own.
        let mut entries = self.past_rows(
            keys,
            |value| Some((Time::ZERO, value)),
            table,
            at,
            range,
            direction,
        )?;
        let mut next = move || {
            let Some(PastRow { key: entry, row }) = entries.next()? else {
                return Ok(None);
            };
            let Some((_, value)) = row else {
                return Ok(Some(Indexed {
                    entry: entry.into(),
                    is_cut: false,
                    row: None,
                }));
            };
            let (key, is_cut) = IndexEntry::row_key(entry, value)
                .ok_or_else(|| unreadable("an entry of an index"))?;
            let row = self.row_with_key(index.table, key, at)?;
            // What is there now always fits.
            let row = row.filter(|row| at == Time::MAX || index.fits(entry, key, &row.value));
            Ok(Some(Indexed {
                entry: entry.into(),
                is_cut,
                row: row.map(|row| (key.into(), row)),
            }))
        };
        Ok(std::iter::from_fn(move || next().transpose()))
    }

    /// Puts what is there now with these keys together with what was replaced since a time in `table`.
    fn past_rows(
        &self,
        keys: Keys,
        decode: Decode,
        table: TableNumber,
        at: Time,
        range: &RowRange,
        direction: Direction,
    ) -> Result<PastRows<'_>, StorageError> {
        let recent = self.old_rows.since(at, table, range, direction);
        Ok(PastRows {
            old_rows: &self.old_rows,
            rest: recent.is_none().then(|| range.clone()),
            recent: recent.unwrap_or_default(),
            table,
            at,
            direction,
            now: self.store.scan_in(keys, direction)?,
            decode,
            has_now: true,
            used_now: true,
            old: None,
            used_old: true,
            old_row: None,
        })
    }

    /// Reads the entries of an index that are there now, without their rows. The index must be
    /// [usable](Self::usable) now. Then each of them has a row with its values.
    pub fn entries_now(
        &self,
        index: TableNumber,
        range: &RowRange,
        direction: Direction,
    ) -> Result<Entries<'_>, StorageError> {
        let keys = entry::index_keys(index, range);
        Ok(Entries(self.store.scan_in(keys, direction)?))
    }

    /// Does the same as [`Self::entries_now`] for several ranges. That is faster if they are near each other, and in ascending
    /// order.
    pub fn entries_near(&self, index: TableNumber, direction: Direction) -> NearEntries<'_> {
        let all = entry::index_keys(index, &RowRange::default());
        NearEntries {
            entries: NearRanges::new(&self.store, all.end, direction),
            index,
        }
    }

    /// Like [`Self::row_at`], without the place of the row.
    pub fn row_with_key(
        &self,
        table: TableNumber,
        key: &[u8],
        at: Time,
    ) -> Result<Option<Row>, StorageError> {
        let mut row_key = RowKey {
            table,
            place: RowPlace::new(0),
            key: key.into(),
        };
        if let Some(row) = self.row(&row_key)?
            && row.posted_at <= at
        {
            return Ok(Some(row));
        }
        let only = RowRange {
            start: key.to_vec(),
            end: Some([key, &[0]].concat()),
        };
        let Some(old) = self
            .old_rows
            .next_key(at, table, &only, Direction::Ascending)
        else {
            return Ok(None);
        };
        row_key.place = old.place;
        Ok(self.old_rows.row_at(&row_key, at).cloned())
    }

    /// All tables, on shard 0. Other shards have none.
    pub fn tables(&self) -> &Arc<Vec<Table>> {
        &self.tables
    }

    /// Everything that matters, in a form that doesn't depend on how the store has arranged it.
    ///
    /// Also checks that each index that can be used has exactly the entries of the rows. How far the others
    /// have come is up to the store.
    #[cfg(test)]
    pub fn contents(&self) -> impl PartialEq + std::fmt::Debug + use<> {
        let mut indexes = Vec::new();
        for index in self.indexes.values().flatten() {
            indexes.push((
                index.number,
                index.table,
                index.columns.clone(),
                index.usable_from,
            ));
            if index.progress != Progress::Ready {
                continue;
            }
            let all = RowRange::default();
            let rows = self.rows(index.table, &all, Direction::Ascending).unwrap();
            let expected = rows.filter_map(|row| {
                let (key, row) = row.unwrap();
                Some(index.entry(&key, &row.value).unwrap()?.key)
            });
            let expected: BTreeSet<Vec<u8>> = expected.collect();
            let keys = entry::index_keys(index.number, &all);
            let mut found = Vec::new();
            let mut scan = self.store.scan(keys).unwrap();
            while scan.next().unwrap() {
                if scan.value().is_some() {
                    found.push(entry::decode_row_key(scan.key()).unwrap().to_vec());
                }
            }
            assert!(found.iter().eq(&expected), "{index:?} is wrong");
        }
        let everything = crate::store::Keys {
            start: Vec::new(),
            end: vec![u8::MAX],
        };
        let mut entries = Vec::new();
        let mut scan = self.store.scan(everything).unwrap();
        while scan.next().unwrap() {
            if let Some(value) = scan.value()
                && !entry::is_of_index(scan.key())
                && !entry::number_of(scan.key()).is_some_and(|number| self.is_dropped(number))
            {
                entries.push((scan.key().to_vec(), value.to_vec()));
            }
        }
        let held_keys: BTreeMap<_, _> = self.held_keys.clone().into_iter().collect();
        let adders = self.adders.iter();
        let adders = adders.map(|(key, a)| (key.clone(), a.attempts().collect::<Vec<_>>()));
        let adders: BTreeMap<_, _> = adders.collect();
        let watchers = self.watchers.iter();
        let watchers = watchers.map(|(key, w)| (key.clone(), w.attempts().collect::<Vec<_>>()));
        let watchers: BTreeMap<_, _> = watchers.collect();
        let needed = self.needed.iter();
        let needed = needed.map(|(key, w)| (key.clone(), w.attempts().collect::<Vec<_>>()));
        let needed: BTreeMap<_, _> = needed.collect();
        (
            self.extra_without_indexes(),
            indexes,
            self.dropped.clone(),
            self.versions.clone(),
            held_keys,
            adders,
            watchers,
            needed,
            self.lookers.attempts().collect::<Vec<_>>(),
            entries,
        )
    }

    /// How many entries of dropped tables the store still has, and how many others.
    #[cfg(test)]
    pub fn count_garbage(&self) -> (usize, usize) {
        let everything = Keys {
            start: Vec::new(),
            end: vec![u8::MAX],
        };
        let (mut garbage, mut others) = (0, 0);
        let mut scan = self.store.scan(everything).unwrap();
        while scan.next().unwrap() {
            match entry::number_of(scan.key()) {
                Some(number) if self.is_dropped(number) => garbage += 1,
                _ => others += 1,
            }
        }
        (garbage, others)
    }

    /// Whether this shard has posted its part of an attempt that another one coordinates, or has refused it for good.
    pub fn has_posted(&self, attempt: Attempt, prepared_at: Time) -> HasPosted {
        self.posted.has(attempt, prepared_at)
    }

    /// Checks this shard's part of a transaction, in order, but what it drops and redefines comes first. Each write comes
    /// with its index in the transaction, and each key appears once, except in [`Write::Exists`]. An error is about the
    /// first write with a problem.
    ///
    /// Also returns the writes as the log can have them, without duplicates. If an undecided transaction is
    /// in the way of a write, nobody else can add to that row until all that do so have ended.
    ///
    /// The outer error means that the store can't be read.
    pub fn check(
        &mut self,
        part: &[(usize, Write)],
        steps: &Steps,
        unreferenced: &Unreferenced,
        versions: &Versions,
    ) -> Result<Result<(Checked, Vec<LoggedWrite>), Problem>, StorageError> {
        let mut check = Check::new(part.len());
        // A new table can have a name that this frees, also if it only got the name after that.
        let is_change = |(_, write): &&(usize, Write)| matches!(write, Write::ChangeTables { .. });
        let others = part.iter().filter(|write| !is_change(write));
        for write in part.iter().filter(is_change).chain(others) {
            if let Err(problem) =
                self.check_one(&mut check, write, steps, unreferenced, versions)?
            {
                return Ok(Err(problem));
            }
        }
        Ok(check.is_small_enough(part).map(|()| check.end()))
    }

    /// Begins a hold whose writes are checked and held in steps, by [`Self::hold_some`].
    pub fn begin_hold(&mut self, attempt: Attempt, prepared_at: Time, now: Time) {
        let hold = Hold {
            participants: Vec::new(),
            prepared_at,
            held_at: now,
            writes: Vec::new(),
            is_logged: false,
            posting: None,
        };
        let known = self.holds.insert(attempt, hold);
        assert!(known.is_none(), "it was held already");
    }

    /// Does the same as [`Self::check`] for some writes of rows, and holds each at once. They must come in their order.
    pub fn hold_some(
        &mut self,
        check: &mut Check,
        part: &[(usize, Write)],
        steps: &Steps,
        unreferenced: &Unreferenced,
        versions: &Versions,
    ) -> Result<Result<(), Problem>, StorageError> {
        let attempt = check.own.expect("it has begun a hold");
        let prepared_at = self.holds[&attempt].prepared_at;
        for write in part {
            if let Err(problem) = self.check_one(check, write, steps, unreferenced, versions)? {
                return Ok(Err(problem));
            }
            // A duplicate adds none.
            let Some(new) = check.writes.get(check.held..) else {
                continue;
            };
            for write in new {
                self.hold_write(attempt, prepared_at, write)
                    .map_err(StorageError::Corrupt)?;
            }
            // Whoever wants to look at many rows goes through the writes of all holds, see `Self::wait_to_look`.
            let hold = self.holds.get_mut(&attempt).expect("it has begun a hold");
            hold.writes.extend_from_slice(new);
            check.held = check.writes.len();
        }
        Ok(Ok(()))
    }

    /// Ends what [`Self::begin_hold`] has begun. If `is_good`, a hold of the same attempt with all of these writes must come next.
    /// Otherwise nothing is held any more.
    pub fn end_beginning(&mut self, attempt: Attempt, check: &Check, is_good: bool) {
        let hold = self.holds.remove(&attempt).expect("it has begun");
        self.adding.remove(&(hold.held_at, attempt));
        if is_good {
            self.held_ahead = Some(attempt);
            return;
        }
        for write in check.held() {
            self.let_go(attempt, hold.prepared_at, write);
        }
    }

    fn check_one(
        &mut self,
        check: &mut Check,
        (index, write): &(usize, Write),
        steps: &Steps,
        unreferenced: &Unreferenced,
        versions: &Versions,
    ) -> Result<Result<(), Problem>, StorageError> {
        let index = *index;
        if let Err(problem) = self.check_tables(index, write, versions) {
            return Ok(Err(problem));
        }
        if let Write::Reread {
            shard,
            since,
            looks,
        } = write
        {
            if let Some(attempt) = self.wait_to_look(looks)? {
                return Ok(Err(Problem::HeldBy(attempt)));
            }
            for look in &**looks {
                if self.has_changed(look, *since)? {
                    let reject = Reject::ReadChanged(index);
                    return Ok(Err(Problem::Rejected(index, reject)));
                }
            }
            let write = LoggedWrite::Reread {
                shard: *shard,
                since: *since,
                looks: looks.clone(),
            };
            check.size += write.encoded_len();
            check.writes.push(write);
            return Ok(Ok(()));
        }
        if let Write::CreateTable {
            number: Some(number),
            ..
        } = write
        {
            let is_new = |write: &&LoggedWrite| matches!(write, LoggedWrite::CreateTable { .. });
            let next = self.tables.len() + check.writes.iter().filter(is_new).count();
            if number.get() as usize != next {
                let reject = Reject::TablesChanged(index);
                return Ok(Err(Problem::Rejected(index, reject)));
            }
        }
        let write_key = write.key();
        // The same transaction can make a row that it needs.
        let is_other = |h: &Holder| Some(h.attempt) != check.own;
        let holder = self.held_keys.get(&write_key).copied().filter(is_other);
        if let Write::Exists { key } = write {
            if let Some(attempt) = self.wait_to_need(key, holder) {
                return Ok(Err(Problem::HeldBy(attempt)));
            }
            let write = LoggedWrite::Exists { key: key.clone() };
            if self.row(key)?.is_none() && !makes_row_of(&check.writes, &mut check.new_rows, &write)
            {
                return Ok(Err(Problem::Rejected(index, Reject::Missing(index))));
            }
            check.size += write.encoded_len();
            check.writes.push(write);
            return Ok(Ok(()));
        }
        let holder = holder.map(|h| h.attempt);
        // A hold on a row can be about to change or delete the one that is there.
        if let (Key::Row(_), Some(attempt)) = (write_key, holder) {
            return Ok(Err(Problem::HeldBy(attempt)));
        }
        if let Some(attempt) = self.wait_for_watchers(write) {
            return Ok(Err(Problem::HeldBy(attempt)));
        }
        let write = match write {
            Write::Update {
                key,
                steps: own,
                otherwise,
            } => {
                let own = own
                    .iter()
                    .map(|number| steps.get(number).map(|step| &**step));
                let change = match self.logged_update(index, key, own, otherwise.as_ref())? {
                    Ok(change) => change,
                    Err(problem) => return Ok(Err(problem)),
                };
                if let Err(problem) = self.check_deletion(index, &change, unreferenced) {
                    return Ok(Err(problem));
                }
                if let Some(attempt) = self.wait_for_lookers(&change)? {
                    return Ok(Err(Problem::HeldBy(attempt)));
                }
                // Only here is it known how large the row gets.
                check.size += change.encoded_len();
                if check.size > MAX_TRANSACTION {
                    let reject = Reject::TransactionTooLarge;
                    return Ok(Err(Problem::Rejected(index, reject)));
                }
                check.writes.push(change);
                return Ok(Ok(()));
            }
            Write::InsertRow { key, value } => LoggedWrite::InsertRow {
                key: key.clone(),
                value: value.clone(),
            },
            Write::ChangeRow {
                key,
                expected,
                value,
            } => LoggedWrite::ChangeRow {
                key: key.clone(),
                expected: *expected,
                value: value.clone(),
            },
            Write::Unchanged { key, version } => LoggedWrite::Unchanged {
                key: key.clone(),
                version: *version,
            },
            Write::CreateTable {
                name, definition, ..
            } => LoggedWrite::CreateTable {
                name: name.clone(),
                definition: definition.clone(),
            },
            Write::BuildIndex {
                shard,
                index,
                table,
                columns,
                missing,
            } => LoggedWrite::BuildIndex {
                shard: *shard,
                index: *index,
                table: *table,
                columns: columns.clone(),
                missing: missing.clone(),
            },
            Write::ChangeTables {
                shard,
                dropped,
                redefined,
                ..
            } => LoggedWrite::ChangeTables {
                shard: *shard,
                dropped: dropped.clone(),
                redefined: redefined.clone(),
            },
            Write::Exists { .. } | Write::Reread { .. } => {
                unreachable!("that was handled above")
            }
        };
        if let Key::Row(key) = &write.key()
            && let Some(attempt) = self.wait_for_adders(key)
        {
            return Ok(Err(Problem::HeldBy(attempt)));
        }
        match self.existing(index, &write, &check.writes)? {
            Ok(None) => {}
            Ok(Some(posted_at)) => {
                check
                    .checked
                    .duplicates
                    .push(Duplicate { index, posted_at });
                return Ok(Ok(()));
            }
            Err(reject) => return Ok(Err(Problem::Rejected(index, reject))),
        }
        if let Some(attempt) = holder {
            return Ok(Err(Problem::HeldBy(attempt)));
        }
        if let Err(problem) = self.check_deletion(index, &write, unreferenced) {
            return Ok(Err(problem));
        }
        if let Some(attempt) = self.wait_for_lookers(&write)? {
            return Ok(Err(Problem::HeldBy(attempt)));
        }
        check.size += write.encoded_len();
        check.writes.push(write);
        Ok(Ok(()))
    }

    /// Does what [`Self::check_tables`] does for all of these writes, which are about rows.
    pub fn check_all_tables(
        &self,
        part: &[(usize, Write)],
        versions: &Versions,
    ) -> Result<(), Problem> {
        let table = |(_, write): &(usize, Write)| write.row_key().map(|key| key.table);
        let mut of_same_table = part.chunk_by(|a, b| {
            let is_same_kind =
                matches!(a.1, Write::Exists { .. }) == matches!(b.1, Write::Exists { .. });
            is_same_kind && table(a) == table(b)
        });
        of_same_table.try_for_each(|writes| {
            let (index, write) = &writes[0];
            self.check_tables(*index, write, versions)
        })
    }

    /// Checks that the tables of a write are still there, and as the client knows them.
    ///
    /// A client can know of a change before this shard does. So whatever uses a table that is about to be dropped or
    /// redefined waits for the decision. The change doesn't wait for transactions that were here first. If these are
    /// posted later, it is as if they had come before it: [`Self::apply`] leaves out what they write to a dropped table,
    /// and rows in the form of an older definition can still be read.
    fn check_tables(
        &self,
        index: usize,
        write: &Write,
        versions: &Versions,
    ) -> Result<(), Problem> {
        let is_changed = !self.dropped.is_empty() || !self.versions.is_empty();
        if !is_changed && self.changing.is_none() && !write.is_about_tables() {
            return Ok(());
        }
        let refuse = |reject: fn(usize) -> Reject| Err(Problem::Rejected(index, reject(index)));
        let known = |table: &TableNumber| versions.get(table).copied().unwrap_or(0);
        let used: Vec<(TableNumber, Version)> = match write {
            Write::InsertRow { key, .. }
            | Write::ChangeRow { key, .. }
            | Write::Update { key, .. }
            | Write::Unchanged { key, .. } => vec![(key.table, known(&key.table))],
            // The primary key always stays the same.
            Write::Exists { key } => vec![(key.table, Version::MAX)],
            // Rows can always be read, unless they are gone.
            Write::Reread { looks, .. } => {
                let tables = looks.iter().map(|look| (look.table(), Version::MAX));
                tables.collect()
            }
            Write::CreateTable { needs, .. } => {
                // It may be about to free the name.
                if let Some((attempt, _)) = &self.changing {
                    return Err(Problem::HeldBy(*attempt));
                }
                // It may have used the next number.
                if let Some(attempt) = self.making_tables() {
                    return Err(Problem::HeldBy(attempt));
                }
                needs.clone()
            }
            // The positions of columns never change.
            Write::BuildIndex { index, table, .. } => {
                vec![(*index, Version::MAX), (*table, Version::MAX)]
            }
            Write::ChangeTables {
                dropped,
                redefined,
                changes,
                ..
            } => {
                if let Some((attempt, _)) = &self.changing {
                    return Err(Problem::HeldBy(*attempt));
                }
                if self.shard == TABLES_SHARD {
                    // A new table can depend on those that this changes.
                    if let Some(attempt) = self.making_tables() {
                        return Err(Problem::HeldBy(attempt));
                    }
                    if self.changes() != *changes {
                        return refuse(Reject::TablesChanged);
                    }
                }
                let redefined = redefined.iter().map(|table| table.number);
                let changed = dropped.iter().copied().chain(redefined);
                changed.map(|number| (number, Version::MAX)).collect()
            }
        };
        if let Some(attempt) = used.iter().find_map(|(number, _)| self.changing(*number)) {
            return Err(Problem::HeldBy(attempt));
        }
        let is_outdated =
            |(number, known): &(_, _)| self.is_dropped(*number) || self.version(*number) > *known;
        match used.iter().any(is_outdated) {
            true if matches!(write, Write::Reread { .. }) => refuse(Reject::ReadChanged),
            true => refuse(Reject::Outdated),
            false => Ok(()),
        }
    }

    /// Works out what an update does to the row that is there now. `steps` has `None` for a step that is
    /// missing. `otherwise` is the row to insert if there is none, and `index` is the place of the update in
    /// the transaction.
    fn logged_update<'a>(
        &mut self,
        index: usize,
        key: &RowKey,
        steps: impl Iterator<Item = Option<&'a Step>> + Clone,
        otherwise: Option<&Arc<[u8]>>,
    ) -> Result<Result<LoggedWrite, Problem>, StorageError> {
        let found = self.row(key)?;
        // Nobody can add to a row that isn't there.
        if let (None, Some(value)) = (&found, otherwise) {
            return Ok(Ok(LoggedWrite::InsertRow {
                key: key.clone(),
                value: value.clone(),
            }));
        }
        let additions = found.as_ref().and_then(|row| {
            let row = load_row(&row.value)?;
            let additions = additions(steps.clone(), &row)?;
            // These are posted in any order, but the entries of an index need one.
            let mut indexes = self.indexes.get(&key.table).into_iter().flatten();
            let is_in = |i: &Index| additions.iter().any(|a| i.reads(a.column));
            if indexes.any(is_in) {
                return None;
            }
            let adders = self.adders.get(key);
            let fits = !adders.is_some_and(Adders::is_closed) && fits(adders, &row, &additions);
            fits.then_some(additions)
        });
        if let Some(additions) = additions {
            let key = key.clone();
            return Ok(Ok(LoggedWrite::Add { key, additions }));
        }
        if let Some(attempt) = self.wait_for_adders(key) {
            return Ok(Err(Problem::HeldBy(attempt)));
        }
        let changed = found.and_then(|row| {
            let value = work_out(steps, &row.value, row.posted_at)?;
            Some((value, row))
        });
        Ok(match changed {
            Some((value, row)) => Ok(LoggedWrite::ChangeRow {
                key: key.clone(),
                expected: Some(row.posted_at),
                value,
            }),
            None => Err(Problem::Rejected(index, Reject::RowChanged(index))),
        })
    }

    /// The last of the holds that add to a row, if there are any. Makes sure that there won't be more.
    fn wait_for_adders(&mut self, key: &RowKey) -> Option<Attempt> {
        let adders = self.adders.get_mut(key)?;
        adders.close();
        adders.latest()
    }

    /// The last of the holds that need the row of this write to stay as it is, if there are any and the
    /// write can't go together with them. If it is about to change the row, makes sure that there won't
    /// be more.
    fn wait_for_watchers(&mut self, write: &Write) -> Option<Attempt> {
        let Key::Row(key) = write.key() else {
            return None;
        };
        let watchers = self.watchers.get_mut(&key)?;
        if !matches!(write, Write::Unchanged { .. }) {
            watchers.close();
        }
        watchers.is_closed().then(|| watchers.latest())?
    }

    /// The hold that can delete a row or is about to make it, or the last of those that need it if another one
    /// waits to delete it.
    fn wait_to_need(&self, key: &RowKey, holder: Option<Holder>) -> Option<Attempt> {
        if let Some(holder) = holder.filter(|h| !h.keeps_row) {
            return Some(holder.attempt);
        }
        let needed = self.needed.get(key)?;
        needed.is_closed().then(|| needed.latest())?
    }

    /// The last of the holds for which nothing may change where they have looked, if this write would change something there.
    /// Then it makes sure that there won't be more.
    fn wait_for_lookers(&mut self, write: &LoggedWrite) -> Result<Option<Attempt>, StorageError> {
        if self.lookers.is_empty() || !changes_row(write) {
            return Ok(None);
        }
        let mut is_there = false;
        for look in self.lookers.looks() {
            is_there = is_there || self.touches(write, look)?;
        }
        if is_there {
            self.lookers.close();
        }
        Ok(is_there.then(|| self.lookers.latest()).flatten())
    }

    /// A hold that is about to change something where a transaction has looked, or the last one of those that have looked
    /// somewhere if somebody waits for them.
    fn wait_to_look(&mut self, looks: &[Look]) -> Result<Option<Attempt>, StorageError> {
        if let Some(attempt) = self.lookers.in_front() {
            return Ok(Some(attempt));
        }
        for look in looks {
            if let Look::Row(key) = look {
                let holder = self.held_keys.get(&Key::Row(key.clone()));
                let holder = holder.map(|holder| holder.attempt);
                if let Some(attempt) = holder.or_else(|| self.wait_for_adders(key)) {
                    return Ok(Some(attempt));
                }
                continue;
            }
            let mut latest = None;
            let mut added_to = Vec::new();
            for (attempt, hold) in &self.holds {
                for write in hold.writes.iter().filter(|write| changes_row(write)) {
                    if !self.touches(write, look)? {
                        continue;
                    }
                    if let LoggedWrite::Add { key, .. } = write {
                        added_to.push(key.clone());
                    }
                    latest = latest.max(Some((hold.prepared_at, *attempt)));
                }
            }
            for key in &added_to {
                self.wait_for_adders(key);
            }
            if let Some((_, attempt)) = latest {
                return Ok(Some(attempt));
            }
        }
        Ok(None)
    }

    /// Whether a write changes a row, before or after which it belongs to where somebody has looked.
    fn touches(&self, write: &LoggedWrite, look: &Look) -> Result<bool, StorageError> {
        let Some(key) = write.row_key().filter(|key| key.table == look.table()) else {
            return Ok(false);
        };
        let (index, range) = match look {
            Look::Row(row) => return Ok(row == key),
            Look::Rows { range, .. } => return Ok(range.contains(&key.key)),
            Look::Index { index, range, .. } => (index, range),
        };
        let index = self.find_index(*index);
        let Some(index) = index.filter(|index| index.progress == Progress::Ready) else {
            return Ok(true);
        };
        // What can't be read counts too.
        let is_in = |row: &[u8]| {
            let entry = index.entry(&key.key, row);
            entry.is_none_or(|entry| entry.is_some_and(|entry| range.contains(&entry.key)))
        };
        let new = match write {
            LoggedWrite::InsertRow { value, .. } => Some(value),
            LoggedWrite::ChangeRow { value, .. } => value.as_ref(),
            // An index on a column with a balance is rare.
            LoggedWrite::Add { additions, .. } => {
                if additions.iter().any(|a| index.reads(a.column)) {
                    return Ok(true);
                }
                None
            }
            _ => None,
        };
        Ok(
            new.is_some_and(|new| is_in(new))
                || self.row(key)?.is_some_and(|old| is_in(&old.value)),
        )
    }

    /// Whether anything has changed since a time where a transaction has looked. It can also say so if something was there
    /// for a while and is gone again.
    fn has_changed(&self, look: &Look, since: Time) -> Result<bool, StorageError> {
        if self.last_changes.of(look.table()) <= since {
            return Ok(false);
        }
        // Without the old rows, nobody can say what it was.
        if !self.has_rows_at(since) {
            return Ok(true);
        }
        let direction = Direction::Ascending;
        let is_new = |row: &Row| row.posted_at > since;
        let everything = RowRange::default();
        let range = match look {
            Look::Row(key) => {
                return Ok(match self.row(key)? {
                    Some(row) => is_new(&row),
                    None => self.old_rows.row_at(key, since).is_some(),
                });
            }
            Look::Rows { range, .. } => range,
            Look::Index { index, range, .. } => {
                let known = self.find_index(*index);
                if let Some(known) = known.filter(|_| self.usable(*index, since) == Usable::Yes) {
                    if self.old_rows.had_others(known.old_table(), range, since) {
                        return Ok(true);
                    }
                    for entry in self.rows_by_index(*index, Time::MAX, range, direction)? {
                        if entry?.row.is_some_and(|(_, row)| is_new(&row)) {
                            return Ok(true);
                        }
                    }
                    return Ok(false);
                }
                &everything
            }
        };
        // It can be large, and something in the table has changed, so there is nothing to look for.
        if *range == everything || self.old_rows.had_others(look.table(), range, since) {
            return Ok(true);
        }
        for row in self.rows(look.table(), range, direction)? {
            if is_new(&row?.1) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// If a write deletes a row, checks that nothing refers to it. If undecided transactions need the row,
    /// makes sure that there won't be more.
    fn check_deletion(
        &mut self,
        index: usize,
        write: &LoggedWrite,
        unreferenced: &Unreferenced,
    ) -> Result<(), Problem> {
        let LoggedWrite::ChangeRow {
            key,
            expected: Some(_),
            value: None,
        } = write
        else {
            return Ok(());
        };
        if let Some(needed) = self.needed.get_mut(key) {
            needed.close();
            if let Some(attempt) = needed.latest() {
                return Err(Problem::HeldBy(attempt));
            }
        }
        let known = unreferenced.get(&key.table).copied();
        if self.references.last(key) > known.unwrap_or(Time::ZERO) {
            return Err(Problem::Rejected(index, Reject::Referenced(index)));
        }
        Ok(())
    }

    /// When the same write was made before, or an error if it can't be made any more. `index` is its
    /// place in the transaction, and `earlier` has those before it.
    fn existing(
        &self,
        index: usize,
        write: &LoggedWrite,
        earlier: &[LoggedWrite],
    ) -> Result<Result<Option<Time>, Reject>, StorageError> {
        Ok(match write {
            // What a row or a table contains is up to the SQL layer. Here only the key counts.
            LoggedWrite::InsertRow { key, .. } => Ok(self.posted_at(key)?),
            LoggedWrite::ChangeRow { key, expected, .. } => {
                match (self.posted_at(key)?, expected) {
                    (found, expected) if found == *expected => Ok(None),
                    (_, None) => Err(Reject::AlreadyExists(index)),
                    (_, Some(_)) => Err(Reject::RowChanged(index)),
                }
            }
            LoggedWrite::Add { key, .. } => match self.posted_at(key)? {
                Some(_) => Ok(None),
                None => Err(Reject::RowChanged(index)),
            },
            LoggedWrite::Unchanged { key, version } => match self.posted_at(key)? {
                Some(posted_at) if posted_at == *version => Ok(None),
                _ => Err(Reject::RowChanged(index)),
            },
            LoggedWrite::Exists { key } => match self.posted_at(key)? {
                Some(_) => Ok(None),
                None => Err(Reject::Missing(index)),
            },
            LoggedWrite::CreateTable { name, .. } => {
                // The transaction may have freed the name, or given it to another table.
                let changes = earlier.iter().find_map(|write| match write {
                    LoggedWrite::ChangeTables {
                        dropped, redefined, ..
                    } => Some((dropped, redefined)),
                    _ => None,
                });
                let table = self.table_with_name(name);
                let Some((dropped, redefined)) = changes else {
                    return Ok(Ok(table.map(|(_, table)| table.posted_at)));
                };
                if let Some(renamed) = redefined.iter().find(|table| table.name == *name) {
                    let table = self.tables.get(renamed.number.get() as usize);
                    return Ok(Ok(table.map(|table| table.posted_at)));
                }
                let table = table.filter(|(number, _)| {
                    !dropped.contains(number) && redefined.iter().all(|t| t.number != *number)
                });
                Ok(table.map(|(_, table)| table.posted_at))
            }
            // Whether they are still there was checked before.
            LoggedWrite::ChangeTables { .. } | LoggedWrite::Reread { .. } => Ok(None),
            LoggedWrite::BuildIndex { index, .. } => {
                Ok(self.find_index(*index).map(|i| i.usable_from))
            }
        })
    }

    /// Makes one logged change. An error means the log contradicts itself.
    pub fn apply(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError> {
        self.change(lsn, entry).map_err(Wrong::into_error)
    }

    fn change(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), Wrong> {
        self.unchanged_since = None;
        match &entry.record {
            Record::Applied { writes } => self.write_all(writes, entry.at, entry.at),
            Record::Prepared {
                participants,
                writes,
            } => {
                let hold = Hold {
                    participants: participants.clone(),
                    prepared_at: entry.at,
                    held_at: entry.at,
                    writes: writes.clone(),
                    is_logged: true,
                    posting: None,
                };
                Ok(self.add_hold(self.own(AttemptNumber::of_record(lsn)), hold)?)
            }
            Record::Held {
                attempt,
                prepared_at,
                writes,
            } => {
                if attempt.coordinator == self.shard {
                    return Err(format!("{attempt:?} has the wrong coordinator").into());
                }
                let hold = Hold {
                    participants: Vec::new(),
                    prepared_at: *prepared_at,
                    held_at: entry.at,
                    writes: writes.clone(),
                    is_logged: true,
                    posting: None,
                };
                Ok(self.add_hold(*attempt, hold)?)
            }
            Record::Staged {
                attempt,
                prepared_at,
                participants,
                writes,
            } => {
                if attempt.coordinator != self.shard {
                    return Err(format!("{attempt:?} has the wrong coordinator").into());
                }
                let hold = Hold {
                    participants: participants.clone(),
                    prepared_at: *prepared_at,
                    held_at: entry.at,
                    writes: writes.clone(),
                    is_logged: true,
                    posting: None,
                };
                Ok(self.add_hold(*attempt, hold)?)
            }
            Record::Committed { hold } => {
                let ended = self.end_hold(self.own(*hold))?;
                let key = entry::decision_key(*hold);
                self.store.put(&key, &entry.at.to_le_bytes());
                self.write_all(&ended.writes, entry.at, entry.at)
            }
            Record::Aborted { hold } => {
                self.end_hold(self.own(*hold))?;
                Ok(())
            }
            Record::Posted { attempt, posted_at } => {
                let ended = self.end_hold(*attempt)?;
                self.note_posted(*attempt, *posted_at, entry.at)?;
                self.write_all(&ended.writes, *posted_at, entry.at)
            }
            Record::Released { attempt } => {
                self.end_hold(*attempt)?;
                Ok(())
            }
            Record::Refused { attempt } => {
                self.posted.add(*attempt, entry.at);
                Ok(())
            }
            Record::Ceiling { until } => {
                self.ceiling = self.ceiling.max(*until);
                Ok(())
            }
            Record::Decided { attempt, writes } => {
                // After a restart, the hold is gone.
                if self.holds.contains_key(&self.own(*attempt)) {
                    self.end_hold(self.own(*attempt))?;
                }
                self.note_decision(*attempt, entry.at)?;
                self.write_all(writes, entry.at, entry.at)
            }
            Record::Attempts { until } => {
                self.attempts = self.attempts.max(*until);
                Ok(())
            }
            Record::Leader | Record::Copies(_) => Ok(()),
        }
    }

    /// Remembers that this shard has made its part, as long as somebody can ask.
    fn note_posted(&mut self, attempt: Attempt, posted_at: Time, now: Time) -> Result<(), String> {
        if attempt.coordinator == self.shard {
            return self.note_decision(attempt.number, posted_at);
        }
        self.posted.add(attempt, now);
        Ok(())
    }

    fn note_decision(&mut self, attempt: AttemptNumber, at: Time) -> Result<(), String> {
        let key = entry::decision_key(attempt);
        match self.store.put(&key, &at.to_le_bytes()) {
            true => Err(format!("attempt {attempt} was decided twice")),
            false => Ok(()),
        }
    }

    /// Applies a record that ends a hold with only rows, except that it doesn't make its writes. [`Self::post_some`] must do that.
    /// Until then the state is not what the log says, so it can't be saved.
    pub fn apply_without_writes(&mut self, entry: &Entry) -> Result<(), StorageError> {
        self.unchanged_since = None;
        let (attempt, at) = match entry.record {
            Record::Posted { attempt, posted_at } => {
                let noted = self.note_posted(attempt, posted_at, entry.at);
                noted.map_err(StorageError::Corrupt)?;
                (attempt, posted_at)
            }
            Record::Decided { attempt, .. } => {
                (self.note_decision(attempt, entry.at)).map_err(StorageError::Corrupt)?;
                (self.own(attempt), entry.at)
            }
            _ => unreachable!("no other record posts a hold"),
        };
        let hold = self.holds.get_mut(&attempt).expect("it is open");
        if !hold.is_logged {
            // Nobody had to wait for it until now. Others can have been confirmed since it was held, but nothing that is there
            // has a later time than this, and none of its writes is there as of this time.
            hold.held_at = Time::new(at.get() - 1);
        }
        hold.posting = Some((at, 0));
        self.posting = Some(attempt);
        // Until the end, what is there now can have some of the writes without the others.
        self.adding.insert((hold.held_at, attempt));
        Ok(())
    }

    /// The attempt that [`Self::post_some`] hasn't ended yet.
    pub fn is_posting(&self) -> bool {
        self.posting.is_some()
    }

    /// Makes up to `most` writes of a hold that is being posted, and lets go of their rows. After the last one the hold ends.
    /// Returns whether there are more.
    pub fn post_some(&mut self, attempt: Attempt, most: usize) -> Result<bool, StorageError> {
        self.unchanged_since = None;
        let mut hold = self.holds.remove(&attempt).expect("it is open");
        let (at, done) = hold.posting.expect("its record is there");
        let writes = &hold.writes[done..hold.writes.len().min(done + most)];
        for write in writes {
            self.let_go(attempt, hold.prepared_at, write);
        }
        self.write_all(writes, at, at).map_err(Wrong::into_error)?;
        let done = done + writes.len();
        if done < hold.writes.len() {
            hold.posting = Some((at, done));
            self.holds.insert(attempt, hold);
            return Ok(true);
        }
        self.adding.remove(&(hold.held_at, attempt));
        self.posting = None;
        Ok(false)
    }

    /// `now` is the time of the record, and `at` the posting time.
    fn write_all(&mut self, writes: &[LoggedWrite], at: Time, now: Time) -> Result<(), Wrong> {
        let mut last = None;
        self.changed_at = self.changed_at.max(at);
        for write in writes {
            if write.shard(self.shard_count) != self.shard {
                return Err(format!("{:?} belongs to another shard", write.key()).into());
            }
            if self.is_void(write) {
                continue;
            }
            if changes_row(write)
                && let Some(key) = write.row_key()
                && last != Some(key.table)
            {
                last = Some(key.table);
                self.last_changes.note(key.table, at);
            }
            let replaced = match write {
                LoggedWrite::InsertRow { key, value } => {
                    self.index(key, None, Some(value), at)?;
                    let value = entry::encode_row(at, value);
                    self.store.put(&entry::row_key(key), &value)
                }
                LoggedWrite::ChangeRow {
                    key,
                    expected,
                    value,
                } => {
                    let found = self.row(key)?;
                    if found.as_ref().map(|r| r.posted_at) != *expected {
                        let message = format!("{key:?} is not what a change of it expects");
                        return Err(message.into());
                    }
                    let old = found.as_ref().map(|row| &*row.value);
                    self.index(key, old, value.as_deref(), at)?;
                    match value {
                        Some(value) => {
                            let value = entry::encode_row(at, value);
                            self.store.put(&entry::row_key(key), &value);
                        }
                        None if found.is_some() => self.store.delete(&entry::row_key(key)),
                        None => {}
                    }
                    if let Some(row) = found {
                        self.old_rows.add(key, row, at);
                    }
                    false
                }
                LoggedWrite::Add { key, additions } => {
                    self.add(key, additions, at)?;
                    false
                }
                LoggedWrite::Unchanged { .. } | LoggedWrite::Reread { .. } => false,
                LoggedWrite::Exists { key } => {
                    self.references.add(key, at);
                    false
                }
                LoggedWrite::CreateTable { name, definition } => {
                    let known = self.table_with_name(name).is_some();
                    let number = TableNumber::new(self.tables.len() as u32);
                    Arc::make_mut(&mut self.tables).push(Table {
                        name: name.clone(),
                        definition: definition.clone(),
                        posted_at: at,
                        version: 0,
                    });
                    if definition.is_empty() {
                        self.drop_tables(&[number])?;
                    }
                    known
                }
                LoggedWrite::BuildIndex {
                    index: number,
                    table,
                    columns,
                    missing,
                    ..
                } => {
                    let known = self.find_index(*number).is_some();
                    self.indexes.entry(*table).or_default().push(Index {
                        number: *number,
                        table: *table,
                        columns: columns.clone(),
                        known: Known::from_bytes(missing.clone()),
                        usable_from: now,
                        progress: Progress::Building(Vec::new()),
                    });
                    known
                }
                LoggedWrite::ChangeTables {
                    dropped, redefined, ..
                } => {
                    self.drop_tables(dropped)?;
                    self.redefine_tables(redefined)?;
                    false
                }
            };
            if replaced {
                return Err(format!("{:?} was written twice", write.key()).into());
            }
        }
        Ok(())
    }

    /// Whether the table of a write was dropped while the transaction was undecided. Then it does nothing, and what
    /// was there may already be gone from the store.
    fn is_void(&self, write: &LoggedWrite) -> bool {
        !self.dropped.is_empty()
            && match (write, write.row_key()) {
                (_, Some(key)) => self.is_dropped(key.table),
                (LoggedWrite::BuildIndex { index, .. }, _) => self.is_dropped(*index),
                _ => false,
            }
    }

    fn drop_tables(&mut self, numbers: &[TableNumber]) -> Result<(), Wrong> {
        for number in numbers {
            if !self.dropped.insert(*number) {
                return Err(format!("table {number} was dropped twice").into());
            }
            if self.shard == TABLES_SHARD {
                let table = Arc::make_mut(&mut self.tables).get_mut(number.get() as usize);
                let table = table.ok_or_else(|| format!("there is no table {number} to drop"))?;
                table.name = "".into();
                table.definition = [].into();
            }
            self.indexes.remove(number);
        }
        for indexes in self.indexes.values_mut() {
            indexes.retain(|index| !self.dropped.contains(&index.number));
        }
        self.indexes.retain(|_, indexes| !indexes.is_empty());
        self.has_garbage |= !numbers.is_empty();
        Ok(())
    }

    fn redefine_tables(&mut self, tables: &[Redefined]) -> Result<(), Wrong> {
        for new in tables {
            let Redefined {
                number,
                name,
                definition,
            } = new;
            if self.is_dropped(*number) {
                return Err(format!("table {number} was dropped before it was redefined").into());
            }
            let version = self.versions.entry(*number).or_insert(0);
            *version += 1;
            if self.shard == TABLES_SHARD {
                let table = Arc::make_mut(&mut self.tables).get_mut(number.get() as usize);
                let table =
                    table.ok_or_else(|| format!("there is no table {number} to redefine"))?;
                table.name = name.clone();
                table.definition = definition.clone();
                table.version = *version;
            }
        }
        Ok(())
    }

    /// Adds to a row. Others that were posted later can have done that already.
    fn add(&mut self, key: &RowKey, additions: &[Addition], at: Time) -> Result<(), Wrong> {
        let wrong = || format!("nothing can be added to {key:?} like this");
        let old = self.row(key)?.ok_or_else(wrong)?;
        let add = |value: &[u8]| add_to(value, additions);
        let before = old.value.clone();
        let new = if at >= old.posted_at {
            let value = add(&old.value).ok_or_else(wrong)?;
            if at > old.posted_at {
                self.old_rows.add(key, old, at);
            }
            Row {
                value,
                posted_at: at,
            }
        } else {
            let new = self.old_rows.change_past(key, old, at, add);
            new.ok_or_else(wrong)?
        };
        self.index(key, Some(&before), Some(&new.value), at)?;
        for index in self.indexes.get_mut(&key.table).into_iter().flatten() {
            if additions.iter().any(|a| index.reads(a.column)) {
                index.usable_from = index.usable_from.max(new.posted_at);
            }
        }
        let value = entry::encode_row(new.posted_at, &new.value);
        self.store.put(&entry::row_key(key), &value);
        Ok(())
    }

    fn add_hold(&mut self, attempt: Attempt, hold: Hold) -> Result<(), String> {
        let is_held_ahead = self.held_ahead.take() == Some(attempt);
        // The rows of the other writes go elsewhere.
        let is_held = |write: &&LoggedWrite| {
            let elsewhere = matches!(
                write,
                LoggedWrite::Add { .. }
                    | LoggedWrite::Exists { .. }
                    | LoggedWrite::Unchanged { .. }
                    | LoggedWrite::Reread { .. }
            );
            !elsewhere
        };
        if !is_held_ahead {
            // Growing step by step would hash all keys again each time.
            (self.held_keys).reserve(hold.writes.iter().filter(is_held).count());
            for write in &hold.writes {
                self.hold_write(attempt, hold.prepared_at, write)?;
            }
        }
        let is_add = |write: &LoggedWrite| matches!(write, LoggedWrite::Add { .. });
        if hold.is_logged && hold.writes.iter().any(is_add) {
            self.adding.insert((hold.held_at, attempt));
        }
        match self.holds.insert(attempt, hold) {
            None => Ok(()),
            Some(_) => Err(format!("{attempt:?} was held twice")),
        }
    }

    fn hold_write(
        &mut self,
        attempt: Attempt,
        prepared_at: Time,
        write: &LoggedWrite,
    ) -> Result<(), String> {
        let is_new = if let LoggedWrite::Unchanged { key, .. } = write {
            let is_free =
                !self.held_keys.contains_key(&write.key()) && !self.adders.contains_key(key);
            let watchers = self.watchers.entry(key.clone()).or_default();
            is_free && watchers.add(prepared_at, attempt)
        } else if let LoggedWrite::Exists { key } = write {
            let holder = self.held_keys.get(&write.key());
            // The same transaction can make the row.
            let is_free = holder.is_none_or(|h| h.keeps_row || h.attempt == attempt);
            let needed = self.needed.entry(key.clone()).or_default();
            is_free && needed.add(prepared_at, attempt)
        } else if let LoggedWrite::Add { key, additions } = write {
            let is_free =
                !self.held_keys.contains_key(&write.key()) && !self.watchers.contains_key(key);
            let adders = self.adders.entry(key.clone()).or_default();
            is_free && adders.add(prepared_at, attempt, additions)
        } else if let LoggedWrite::Reread { looks, .. } = write {
            self.lookers.add(prepared_at, attempt, looks.clone())
        } else {
            let keeps_row = matches!(
                write,
                LoggedWrite::ChangeRow {
                    expected: Some(_),
                    value: Some(_),
                    ..
                }
            );
            let is_free = match write.key() {
                Key::Row(key) => {
                    !self.adders.contains_key(&key)
                        && !self.watchers.contains_key(&key)
                        && (keeps_row || !self.needed.contains_key(&key))
                }
                Key::Table(_) | Key::Index(..) | Key::Tables(_) | Key::Looks(_) => true,
            };
            if let LoggedWrite::ChangeTables {
                dropped, redefined, ..
            } = write
            {
                let redefined = redefined.iter().map(|table| table.number);
                let numbers = dropped.iter().copied().chain(redefined);
                self.changing = Some((attempt, numbers.collect()));
            }
            let holder = Holder { attempt, keeps_row };
            is_free && self.held_keys.insert(write.key(), holder).is_none()
        };
        match is_new {
            true => Ok(()),
            false => Err(format!("{:?} was held twice", write.key())),
        }
    }

    fn end_hold(&mut self, attempt: Attempt) -> Result<Hold, String> {
        let hold = self
            .holds
            .remove(&attempt)
            .ok_or_else(|| format!("there is no open hold for {attempt:?}"))?;
        self.adding.remove(&(hold.held_at, attempt));
        for write in &hold.writes {
            self.let_go(attempt, hold.prepared_at, write);
        }
        Ok(hold)
    }

    fn let_go(&mut self, attempt: Attempt, prepared_at: Time, write: &LoggedWrite) {
        match write {
            LoggedWrite::Add { key, additions } => {
                if let Some(adders) = self.adders.get_mut(key) {
                    adders.remove(prepared_at, attempt, additions);
                    if adders.is_empty() {
                        self.adders.remove(key);
                    }
                }
            }
            LoggedWrite::Unchanged { key, .. } => {
                Watchers::end(&mut self.watchers, key, prepared_at, attempt);
            }
            LoggedWrite::Reread { .. } => self.lookers.end(prepared_at, attempt),
            LoggedWrite::Exists { key } => {
                Watchers::end(&mut self.needed, key, prepared_at, attempt);
            }
            _ => {
                if let LoggedWrite::ChangeTables { .. } = write {
                    self.changing = None;
                }
                self.held_keys.remove(&write.key());
            }
        }
    }
}

/// The attempts of other shards that ended with a [`Record::Posted`] or a [`Record::Refused`] not long ago.
///
/// A message that asks this shard to hold its part can arrive once more after that. Then the part must
/// not be made a second time, and its rows don't always show that it was made already. None of this
/// is on disk, except for the log.
struct Posted {
    attempts: HashSet<Attempt>,
    /// The same in their order, with the time when this shard posted them.
    order: VecDeque<(Time, Attempt)>,
    /// The latest of these times that is not in `order`. An attempt that started later can't be
    /// missing here, because this shard's clock is ahead of everything that it has heard of.
    forgotten: Time,
}

/// See [`State::has_posted`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HasPosted {
    Yes,
    No,
    /// It was too long ago.
    Unknown,
}

impl Posted {
    /// With this many, the oldest are forgotten.
    const MAX: usize = if cfg!(test) { 4 } else { 1 << 16 };

    fn new(forgotten: Time) -> Self {
        Self {
            attempts: HashSet::new(),
            order: VecDeque::new(),
            forgotten,
        }
    }

    fn add(&mut self, attempt: Attempt, at: Time) {
        self.attempts.insert(attempt);
        self.order.push_back((at, attempt));
        if self.order.len() > Self::MAX
            && let Some((at, attempt)) = self.order.pop_front()
        {
            self.attempts.remove(&attempt);
            self.forgotten = at;
        }
    }

    fn has(&self, attempt: Attempt, prepared_at: Time) -> HasPosted {
        if self.attempts.contains(&attempt) {
            HasPosted::Yes
        } else if prepared_at > self.forgotten {
            HasPosted::No
        } else {
            HasPosted::Unknown
        }
    }
}

/// Why a logged change can't be made.
enum Wrong {
    /// The log contradicts itself.
    Log(String),
    Store(StorageError),
}

impl Wrong {
    fn into_error(self) -> StorageError {
        match self {
            Self::Log(detail) => StorageError::Corrupt(detail),
            Self::Store(e) => e,
        }
    }
}

impl From<String> for Wrong {
    fn from(detail: String) -> Self {
        Self::Log(detail)
    }
}

impl From<StorageError> for Wrong {
    fn from(e: StorageError) -> Self {
        Self::Store(e)
    }
}

/// Hands each logged record to the state, and lets the store write along the way. So the memory that
/// is needed doesn't grow with the log.
impl Replay for State {
    fn record(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError> {
        // Live, `check` has made sure of this. Here the log may be wrong.
        let writes = match &entry.record {
            Record::Applied { writes }
            | Record::Prepared { writes, .. }
            | Record::Held { writes, .. }
            | Record::Staged { writes, .. }
            | Record::Decided { writes, .. } => &writes[..],
            _ => &[],
        };
        let mut new_rows = None;
        for (index, write) in writes.iter().enumerate() {
            if self.is_void(write) {
                continue;
            }
            if !matches!(self.existing(0, write, &writes[..index])?, Ok(None))
                && !(matches!(write, LoggedWrite::Exists { .. })
                    && makes_row_of(&writes[..index], &mut new_rows, write))
            {
                let problem = match write {
                    LoggedWrite::ChangeRow { .. } | LoggedWrite::Unchanged { .. } => {
                        "is not what a change of it expects"
                    }
                    LoggedWrite::Exists { .. } => "is missing",
                    _ => "was written twice",
                };
                let message = format!("{:?} {problem}", write.key());
                return Err(StorageError::Corrupt(message));
            }
        }
        self.apply(lsn, entry)
    }

    fn end_frame(&mut self, position: LogPosition) -> Result<(), StorageError> {
        self.maintain(position)
    }
}

/// Whether a write changes or makes a row, or deletes one.
fn changes_row(write: &LoggedWrite) -> bool {
    use LoggedWrite::{Add, ChangeRow, InsertRow};
    matches!(write, InsertRow { .. } | ChangeRow { .. } | Add { .. })
}

/// Whether a row is there after this write that may not have been there before.
fn makes_row(write: &LoggedWrite) -> bool {
    use LoggedWrite::{ChangeRow, InsertRow};
    matches!(
        write,
        InsertRow { .. }
            | ChangeRow {
                expected: None,
                value: Some(_),
                ..
            }
    )
}

/// Whether one of the writes before a [`LoggedWrite::Exists`] makes the row that it needs. All writes of that
/// kind come last in a transaction, so `new_rows` can keep what the first one has found for the others.
fn makes_row_of(
    earlier: &[LoggedWrite],
    new_rows: &mut Option<KeySet<Key>>,
    needs: &LoggedWrite,
) -> bool {
    let new_rows = new_rows.get_or_insert_with(|| {
        let new = earlier.iter().filter(|write| makes_row(write));
        new.map(LoggedWrite::key).collect()
    });
    new_rows.contains(&needs.key())
}

/// An item of the store, or why it can't be read.
type Stored<T> = Result<T, StorageError>;

fn unreadable(what: &str) -> StorageError {
    StorageError::CorruptStore {
        file: "an entry".into(),
        detail: format!("{what} can't be read"),
    }
}

/// The rows that were there at a time, see [`State::rows_at`]. It puts what is there now together with what was replaced
/// since then, and copies nothing.
pub(crate) struct PastRows<'a> {
    old_rows: &'a OldRows,
    /// If only few rows have changed since `at`, these are all of them, the next one last. Otherwise `rest` leads to them.
    recent: Vec<(RowKey, Option<&'a Row>)>,
    table: TableNumber,
    at: Time,
    direction: Direction,
    now: Scan<'a>,
    decode: Decode,
    /// Whether `now` stands on a row, unless `used_now` says that it has to go on first.
    has_now: bool,
    used_now: bool,
    /// The next key with an old row. This goes from key to key, however many old rows each has. All of them count for the
    /// pace of a read, because there can be many that changed before `at` and don't matter to it.
    old: Option<RowKey>,
    /// What that key had, if it is known already.
    old_row: Option<Option<&'a Row>>,
    used_old: bool,
    /// Where the old rows after that are.
    rest: Option<RowRange>,
}

/// A key, with the row that it had, if there was one.
pub(crate) struct PastRow<'a> {
    pub key: &'a [u8],
    /// The posting time and the values.
    pub row: Option<(Time, &'a [u8])>,
}

impl PastRows<'_> {
    pub fn next(&mut self) -> Result<Option<PastRow<'_>>, StorageError> {
        while std::mem::take(&mut self.used_now) {
            self.has_now = self.now.next()?;
            // Goes on if it was deleted.
            self.used_now = self.has_now && self.now.value().is_none();
        }
        if self.old.is_none() && self.rest.is_none() && self.recent.is_empty() {
            // There is nothing left to compare with.
            self.used_now = self.has_now;
            let found = self.has_now.then(|| {
                let row = self.now.value().and_then(self.decode);
                let (key, row) = entry::decode_row_key(self.now.key()).zip(row)?;
                let row = Some(row).filter(|row| row.0 <= self.at);
                Some(PastRow { key, row })
            });
            return found
                .map(|found| found.ok_or_else(|| unreadable("a value")))
                .transpose();
        }
        if !self.recent.is_empty() && std::mem::take(&mut self.used_old) {
            let (key, row) = self.recent.pop().expect("it isn't empty");
            (self.old, self.old_row) = (Some(key), Some(row));
        }
        if std::mem::take(&mut self.used_old) {
            self.old_row = None;
            let old_rows = self.old_rows;
            let next =
                |range: &RowRange| old_rows.next_key(self.at, self.table, range, self.direction);
            self.old = self.rest.as_ref().and_then(next);
            self.rest = match (&self.old, self.rest.take()) {
                (Some(key), Some(range)) => Some(range.beyond(&key.key, self.direction)),
                _ => None,
            };
        }
        let mut new = None;
        if self.has_now {
            let row = self.now.value().and_then(self.decode);
            new = entry::decode_row_key(self.now.key()).zip(row);
            if new.is_none() {
                return Err(unreadable("a value"));
            }
        }
        let order = match (&new, &self.old) {
            (None, None) => return Ok(None),
            (_, None) => Ordering::Less,
            (None, _) => Ordering::Greater,
            (Some((a, _)), Some(b)) => match self.direction {
                Direction::Ascending => (**a).cmp(&*b.key),
                Direction::Descending => (*b.key).cmp(a),
            },
        };
        self.used_now = order != Ordering::Greater;
        self.used_old = order != Ordering::Less;
        let new = new.filter(|_| self.used_now);
        let old = self.old.as_ref().filter(|_| self.used_old);
        Ok(Some(match (new, old) {
            // Nothing that was replaced can be from the same time.
            (Some((key, row)), _) if row.0 <= self.at => PastRow {
                key,
                row: Some(row),
            },
            (_, Some(key)) => PastRow {
                key: &key.key,
                row: {
                    let row = self.old_row;
                    let row = row.unwrap_or_else(|| self.old_rows.row_at(key, self.at));
                    row.map(|row| (row.posted_at, &*row.value))
                },
            },
            (Some((key, _)), None) => PastRow { key, row: None },
            (None, None) => unreachable!("one of them has the next key"),
        }))
    }
}

/// See [`State::entries_now`].
pub(crate) struct Entries<'a>(Scan<'a>);

/// An entry of an index in the store.
pub(crate) struct EntryNow<'a> {
    /// The values, then the key of the row.
    pub entry: &'a [u8],
    pub row_key: &'a [u8],
    /// Whether the values can have been cut off.
    pub is_cut: bool,
}

impl Entries<'_> {
    pub fn next(&mut self) -> Result<Option<EntryNow<'_>>, StorageError> {
        while self.0.next()? {
            if self.0.value().is_some() {
                return EntryNow::of(self.0.key(), self.0.value()).map(Some);
            }
        }
        Ok(None)
    }
}

impl<'a> EntryNow<'a> {
    fn of(key: &'a [u8], value: Option<&'a [u8]>) -> Result<Self, StorageError> {
        let found = entry::decode_row_key(key).and_then(|entry| {
            let (row_key, is_cut) = IndexEntry::row_key(entry, value?)?;
            Some(Self {
                entry,
                row_key,
                is_cut,
            })
        });
        found.ok_or_else(|| unreadable("an entry of an index"))
    }
}

/// See [`State::entries_near`].
pub(crate) struct NearEntries<'a> {
    entries: NearRanges<'a>,
    index: TableNumber,
}

impl NearEntries<'_> {
    /// Goes to the start of a range. `is_last` says that there is no other one after it.
    pub fn go_to(&mut self, range: &RowRange, is_last: bool) -> Result<(), StorageError> {
        let keys = entry::index_keys(self.index, range);
        self.entries.go_to(keys, is_last)
    }

    /// The next entry of the range.
    pub fn next(&mut self) -> Result<Option<EntryNow<'_>>, StorageError> {
        while self.entries.next()? {
            if self.entries.value().is_some() {
                return EntryNow::of(self.entries.key(), self.entries.value()).map(Some);
            }
        }
        Ok(None)
    }
}

/// Finds rows of a table that are there now.
pub(crate) struct NearRows<'a> {
    rows: Near<'a>,
    table: TableNumber,
}

impl NearRows<'_> {
    /// Gives `take` a row, without a copy.
    pub fn look<R>(
        &mut self,
        key: &[u8],
        take: impl FnOnce(Time, &[u8]) -> R,
    ) -> Result<Option<R>, StorageError> {
        let take = |value: &[u8]| entry::decode_row(value).map(|(at, row)| take(at, row));
        let found = self.rows.look(&entry::row_key_in(self.table, key), take)?;
        found
            .map(|taken| taken.ok_or_else(|| unreadable("a row")))
            .transpose()
    }
}

/// Reads all entries of a scan that were not deleted.
fn decoded<'a, T>(
    mut scan: Scan<'a>,
    decode: impl Fn(&[u8], &[u8]) -> Option<T> + 'a,
) -> impl Iterator<Item = Stored<T>> + 'a {
    let mut failed = false;
    std::iter::from_fn(move || {
        while !failed {
            match scan.next() {
                Ok(true) => {
                    let Some(value) = scan.value() else { continue };
                    let item = decode(scan.key(), value);
                    failed = item.is_none();
                    return Some(item.ok_or_else(|| unreadable("a value")));
                }
                Ok(false) => return None,
                Err(e) => {
                    failed = true;
                    return Some(Err(e));
                }
            }
        }
        None
    })
}

fn to_row(value: &[u8]) -> Option<Row> {
    let (posted_at, value) = entry::decode_row(value)?;
    let value = value.into();
    Some(Row { value, posted_at })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::MemDirectory;
    use crate::sql::catalog::encode_row;
    use crate::sql::value::Value;

    /// None of these can happen live. Reading them back must fail, not panic or go unnoticed.
    #[test]
    fn a_log_that_contradicts_itself_is_refused() {
        // Rows with an even place are on this shard.
        let key = |place| RowKey {
            table: TableNumber::new(0),
            place: RowPlace::new(place),
            key: [1].into(),
        };
        let insert = |place| LoggedWrite::InsertRow {
            key: key(place),
            value: [1].into(),
        };
        let change = |expected: Option<u64>, value: Option<Arc<[u8]>>| LoggedWrite::ChangeRow {
            key: key(0),
            expected: expected.map(Time::new),
            value,
        };
        let table = || LoggedWrite::CreateTable {
            name: "orders".into(),
            definition: [1].into(),
        };
        let row = || Some([1].into());
        let applied = |write: LoggedWrite| Record::Applied {
            writes: vec![write],
        };
        let drop = |number| {
            applied(LoggedWrite::ChangeTables {
                shard: ShardId(0),
                redefined: Vec::new(),
                dropped: vec![TableNumber::new(number)],
            })
        };
        let prepared = |write: LoggedWrite| Record::Prepared {
            participants: vec![ShardId(1)],
            writes: vec![write],
        };
        let held = |coordinator| Record::Held {
            attempt: Attempt {
                coordinator: ShardId(coordinator),
                number: AttemptNumber::new(1),
            },
            prepared_at: Time::new(1),
            writes: Vec::new(),
        };
        let decided = |attempt, writes| Record::Decided {
            attempt: AttemptNumber::new(attempt),
            writes,
        };
        let released = Record::Released {
            attempt: Attempt {
                coordinator: ShardId(1),
                number: AttemptNumber::new(9),
            },
        };
        let hold = AttemptNumber::new(9);
        let bad = [
            (
                "decided twice",
                vec![decided(1, vec![]), decided(1, vec![])],
            ),
            (
                "written twice",
                vec![applied(insert(0)), decided(1, vec![insert(0)])],
            ),
            (
                "written twice",
                vec![applied(insert(0)), applied(insert(0))],
            ),
            ("written twice", vec![applied(table()), applied(table())]),
            ("dropped twice", vec![applied(table()), drop(0), drop(0)]),
            ("no table 1", vec![applied(table()), drop(1)]),
            ("expects", vec![applied(change(Some(1), row()))]),
            ("expects", vec![applied(change(Some(1), None))]),
            (
                "expects",
                vec![applied(change(None, row())), applied(change(None, row()))],
            ),
            // It was made at 1 and deleted at 2.
            (
                "expects",
                vec![
                    applied(change(None, row())),
                    applied(change(Some(1), None)),
                    applied(change(Some(1), row())),
                ],
            ),
            ("wrong coordinator", vec![held(0)]),
            ("another shard", vec![applied(insert(1))]),
            ("held twice", vec![prepared(insert(0)), prepared(insert(0))]),
            ("held twice", vec![held(1), held(1)]),
            ("no open", vec![Record::Committed { hold }]),
            ("no open", vec![Record::Aborted { hold }]),
            ("no open", vec![released]),
        ];
        for (reason, records) in bad {
            let identity = LogIdentity {
                database: 1,
                shard: ShardId(0),
                shard_count: ShardCount::new(2).unwrap(),
            };
            let directory = Box::new(MemDirectory::default());
            let (mut state, _) = State::open(directory, &identity, 1 << 20).unwrap();
            let last = records.len() as u64;
            for (at, record) in (1..).zip(records) {
                let result = state.record(
                    Lsn::new(at),
                    &Entry {
                        at: Time::new(at),
                        record,
                    },
                );
                match result {
                    Ok(()) => assert!(at < last, "nobody noticed: {reason}"),
                    Err(e) => {
                        assert_eq!(at, last, "{e}");
                        assert!(e.to_string().contains(reason), "{e}");
                    }
                }
            }
        }
    }

    /// Otherwise a long log might need more memory than there is.
    #[test]
    fn a_state_writes_to_disk_while_it_reads_the_log() {
        let identity = LogIdentity {
            database: 1,
            shard: ShardId(0),
            shard_count: ShardCount::new(1).unwrap(),
        };
        let directory = MemDirectory::default();
        let memory = 10_000;
        let (mut state, _) = State::open(Box::new(directory.clone()), &identity, memory).unwrap();
        let before = directory.contents().len();
        for n in 1..=100 {
            let insert = LoggedWrite::InsertRow {
                key: RowKey {
                    table: TableNumber::new(0),
                    place: RowPlace::new(0),
                    key: [n].into(),
                },
                value: [n; 1_000].into(),
            };
            let at = Time::new(n.into());
            let record = Record::Applied {
                writes: vec![insert],
            };
            let lsn = Lsn::new(n.into());
            state.record(lsn, &Entry { at, record }).unwrap();
            let position = LogPosition {
                offset: 1_100 * u64::from(n),
                next_lsn: Lsn::new(u64::from(n) + 1),
                last_at: at,
                last_frame: 1_100 * u64::from(n - 1),
                last_crc: 0,
            };
            state.end_frame(position).unwrap();
        }
        assert!(directory.contents().len() > before);
    }

    /// The rows of a dropped table can already be gone from the store when the log says that a transaction changes
    /// one of them, because it was undecided when the table was dropped.
    #[test]
    fn a_change_of_a_dropped_table_does_nothing_after_a_restart() {
        let identity = LogIdentity {
            database: 1,
            shard: ShardId(0),
            shard_count: ShardCount::new(2).unwrap(),
        };
        let number = TableNumber::new(0);
        let key = RowKey {
            table: number,
            place: RowPlace::new(0),
            key: [1].into(),
        };
        let applied = |write| Record::Applied {
            writes: vec![write],
        };
        let change = LoggedWrite::ChangeRow {
            key: key.clone(),
            expected: Some(Time::new(2)),
            value: Some([2].into()),
        };
        let records = [
            applied(LoggedWrite::CreateTable {
                name: "t".into(),
                definition: [1].into(),
            }),
            // Enough that the store finds it worth the work.
            Record::Applied {
                writes: (0..200)
                    .map(|n| LoggedWrite::InsertRow {
                        key: RowKey {
                            key: [n].into(),
                            ..key.clone()
                        },
                        value: [1; 200].into(),
                    })
                    .collect(),
            },
            applied(LoggedWrite::ChangeTables {
                shard: ShardId(0),
                redefined: Vec::new(),
                dropped: vec![number],
            }),
            // This was held before the drop.
            Record::Decided {
                attempt: AttemptNumber::new(1),
                writes: vec![change],
            },
        ];
        let directory = MemDirectory::default();
        let open = || State::open(Box::new(directory.clone()), &identity, 1 << 20).unwrap();
        let position = |at| LogPosition {
            offset: at,
            last_frame: 0,
            next_lsn: Lsn::new(at + 1),
            last_crc: 0,
            last_at: Time::new(at),
        };
        for (at, record) in (1..).zip(records) {
            // Each time from what the last one has left on disk.
            let (mut state, _) = open();
            let entry = Entry {
                at: Time::new(at),
                record,
            };
            state.record(Lsn::new(at), &entry).unwrap();
            state.save(position(at)).unwrap();
            while state.has_work() {
                state.work().unwrap();
            }
            assert_eq!(state.row(&key).unwrap().is_some(), at == 2);
        }
        assert!(open().0.is_dropped(number));
    }

    /// A job makes the writes of a transaction one after another. Nobody may look at a time that has only some of them, and the
    /// store may not be saved.
    #[test]
    fn half_of_a_transaction_is_never_to_be_seen() {
        let identity = LogIdentity {
            database: 1,
            shard: ShardId(0),
            shard_count: ShardCount::new(1).unwrap(),
        };
        let directory = Box::new(MemDirectory::default());
        let (mut state, _) = State::open(directory, &identity, 1 << 20).unwrap();
        let key = |n| RowKey {
            table: TableNumber::new(0),
            place: RowPlace::new(0),
            key: [n].into(),
        };
        let insert = |n| LoggedWrite::InsertRow {
            key: key(n),
            value: encode_row(&[Value::Int(5)]),
        };
        let writes = vec![insert(1), insert(2), insert(3)];
        let (number, [held_at, at]) = (AttemptNumber::new(7), [20, 30].map(Time::new));
        let hold = Hold {
            participants: Vec::new(),
            prepared_at: held_at,
            held_at,
            writes: writes.clone(),
            is_logged: false,
            posting: None,
        };
        state.hold_own(number, hold).unwrap();
        // Until it is decided, it gets a later time than whatever somebody reads.
        assert_eq!(state.latest_time(None), Time::MAX);
        assert!(!state.is_held_by_others());
        let record = Record::Decided {
            attempt: number,
            writes,
        };
        (state.apply_without_writes(&Entry { at, record })).unwrap();
        let attempt = state.own(number);
        for made in 0..3 {
            let before = Time::new(at.get() - 1);
            assert_eq!(state.latest_time(None), before);
            assert!(state.is_held_by_others() && state.is_posting());
            for n in 1..=3 {
                assert_eq!(state.row_at(&key(n), before).unwrap(), None);
                let is_made = n <= made;
                assert_eq!(state.row(&key(n)).unwrap().is_some(), is_made);
                assert_eq!(state.holders(&Key::Row(key(n))).is_empty(), is_made);
            }
            assert_eq!(state.post_some(attempt, 1).unwrap(), made < 2);
        }
        assert_eq!(state.latest_time(None), Time::MAX);
        assert!(!state.has_holds() && !state.is_posting());
        assert_eq!(state.row(&key(3)).unwrap().unwrap().posted_at, at);
    }

    /// An addition that is posted late changes what a row was before, and an index knows nothing of that.
    #[test]
    fn a_late_addition_keeps_reads_of_the_past_from_an_index() {
        let (table, number) = (TableNumber::new(0), TableNumber::new(1));
        let key = RowKey {
            table,
            place: RowPlace::new(0),
            key: [1].into(),
        };
        let identity = LogIdentity {
            database: 1,
            shard: ShardId(0),
            shard_count: ShardCount::new(2).unwrap(),
        };
        let directory = Box::new(MemDirectory::default());
        let (mut state, _) = State::open(directory, &identity, 1 << 20).unwrap();
        let attempt = |number| Attempt {
            coordinator: ShardId(1),
            number: AttemptNumber::new(number),
        };
        let add = |number, amount| Record::Held {
            attempt: attempt(number),
            prepared_at: Time::new(20),
            writes: vec![LoggedWrite::Add {
                key: key.clone(),
                additions: vec![Addition {
                    column: 0,
                    amount: Value::Int(amount),
                    at_least: Value::Int(0),
                    at_most: Value::Int(1_000),
                }],
            }],
        };
        let post = |number, at| Record::Posted {
            attempt: attempt(number),
            posted_at: Time::new(at),
        };
        let applied = |write| Record::Applied {
            writes: vec![write],
        };
        let insert = LoggedWrite::InsertRow {
            key: key.clone(),
            value: encode_row(&[Value::Int(5)]),
        };
        let index = LoggedWrite::BuildIndex {
            shard: ShardId(0),
            index: number,
            table,
            columns: [0].into(),
            missing: [].into(),
        };
        let records = [
            (10, applied(insert)),
            (21, add(1, 1)),
            (22, add(2, 100)),
            (45, applied(index)),
            (60, post(1, 60)),
            (70, post(2, 30)),
        ];
        for (lsn, (at, record)) in (1..).zip(records) {
            let at = Time::new(at);
            state.record(Lsn::new(lsn), &Entry { at, record }).unwrap();
            while state.can_build() {
                state.build_indexes().unwrap();
            }
        }
        let usable = |at| state.usable(number, Time::new(at)) == Usable::Yes;
        assert_eq!(
            [44, 50, 59, 60, 70].map(usable),
            [false, false, false, true, true]
        );
        let row = state.row_at(&key, Time::new(50)).unwrap().unwrap();
        assert_eq!(row.value, encode_row(&[Value::Int(105)]));
        let everything = RowRange::default();
        let direction = Direction::Ascending;
        let found = state.rows_by_index(number, Time::new(60), &everything, direction);
        let found: Vec<_> = found
            .unwrap()
            .filter_map(|f| Some(f.unwrap().row?.1))
            .collect();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].value, encode_row(&[Value::Int(106)]));
    }
}
