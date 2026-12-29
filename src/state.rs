//! Everything one shard knows. It can always be rebuilt by replaying the shard's log.
//!
//! [`State::check`] decides whether changes are allowed, and [`State::apply`] makes them. Live
//! requests and recovery share `apply`, so a restart always rebuilds the rows that clients saw.
//!
//! Undecided transactions are in memory. Rows are in the [`Store`], which also keeps a copy of the rest
//! from time to time. So a restart only has to replay the end of the log.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::adders::{Adders, fits};
use crate::entry;
use crate::log::{LogIdentity, LogPosition, Replay};
use crate::numbers::{AttemptNumber, Lsn, ShardCount, TableNumber, Time};
use crate::old_rows::OldRows;
use crate::record::{
    Attempt, Entry, Key, LoggedWrite, Record, put_attempt, put_bytes, put_writes, take,
    take_attempt, take_bytes, take_writes,
};
use crate::references::References;
use crate::shard::MAX_TRANSACTION;
use crate::sql::addition::{Addition, add_to, additions, load_row};
use crate::sql::change::{Step, work_out};
use crate::storage::{Directory, StorageError};
use crate::store::{Checkpoint, Direction, Scan, Store};
use crate::types::{Duplicate, Reject, RowKey, RowRange, ShardId, Steps, Unreferenced, Write};
use crate::watchers::Watchers;

/// One shard's part of an undecided transaction.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Hold {
    /// The other shards, if this one coordinates.
    pub participants: Vec<ShardId>,
    /// When the coordinator started the attempt, by its clock.
    pub prepared_at: Time,
    /// The same for this shard's hold. The transaction can only be posted later.
    pub held_at: Time,
    pub writes: Vec<LoggedWrite>,
    /// Whether the log has this hold. If not, this shard coordinates, and a restart calls it off.
    pub is_logged: bool,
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

/// The same for a time at which the row may not have been there.
type KeyAndPastRow = (Arc<[u8]>, Option<Row>);

/// A table definition. Its position in [`State::tables`] is its number.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Table {
    pub name: Arc<str>,
    pub definition: Arc<[u8]>,
    pub posted_at: Time,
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
    tables: Vec<Table>,
    holds: HashMap<Attempt, Hold>,
    /// The keys that the holds are about to write, except for those that they only add to or watch.
    held_keys: HashMap<Key, Holder>,
    /// The rows that the holds are about to add to.
    adders: HashMap<RowKey, Adders>,
    /// The rows that must stay as they are until the holds end.
    watchers: HashMap<RowKey, Watchers>,
    /// The rows that must be there until the holds end. They can change.
    needed: HashMap<RowKey, Watchers>,
    references: References,
    /// The holds of other shards that add to rows, by [`Hold::held_at`].
    adding: BTreeSet<(Time, Attempt)>,
    /// Has the rows, and the posting time of every transaction that this shard coordinated, for shards
    /// that ask.
    store: Store,
    /// What the last changes of rows replaced.
    old_rows: OldRows,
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
        let (store, checkpoint) = Store::open(directory, *identity, memory, entry::filter_key)?;
        let last_at = checkpoint
            .as_ref()
            .map_or(Time::ZERO, |c| c.position.last_at);
        let mut state = Self {
            shard: identity.shard,
            shard_count: identity.shard_count,
            tables: Vec::new(),
            holds: HashMap::new(),
            held_keys: HashMap::new(),
            adders: HashMap::new(),
            watchers: HashMap::new(),
            needed: HashMap::new(),
            references: References::new(last_at),
            adding: BTreeSet::new(),
            store,
            old_rows: OldRows::new(memory, last_at),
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
        state.saved = checkpoint.position.offset;
        Ok((state, Some(checkpoint.position)))
    }

    /// Whether a read has found that the store is damaged.
    pub fn is_damaged(&self) -> bool {
        self.store.is_damaged()
    }

    /// Everything that is not in the store as entries: the ceiling, the numbers of attempts, the tables
    /// and the logged holds.
    fn extra(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(self.ceiling.to_le_bytes());
        out.extend(self.attempts.to_le_bytes());
        out.extend((self.tables.len() as u32).to_le_bytes());
        for table in &self.tables {
            put_bytes(&mut out, table.name.as_bytes());
            put_bytes(&mut out, &table.definition);
            out.extend(table.posted_at.to_le_bytes());
        }
        let mut holds = self.holds();
        holds.retain(|_, hold| hold.is_logged);
        out.extend((holds.len() as u32).to_le_bytes());
        for (attempt, hold) in holds {
            put_attempt(&mut out, attempt);
            out.extend((hold.participants.len() as u16).to_le_bytes());
            for shard in &hold.participants {
                out.extend(shard.0.to_le_bytes());
            }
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
            self.tables.push(Table {
                name: std::str::from_utf8(take_bytes(input)?).ok()?.into(),
                definition: take_bytes(input)?.into(),
                posted_at: Time::from_le_bytes(take(input)?),
            });
        }
        for _ in 0..u32::from_le_bytes(take(input)?) {
            let attempt = take_attempt(input)?;
            let participants = (0..u16::from_le_bytes(take(input)?))
                .map(|_| Some(ShardId(u16::from_le_bytes(take(input)?))))
                .collect::<Option<_>>()?;
            let hold = Hold {
                participants,
                prepared_at: Time::from_le_bytes(take(input)?),
                held_at: Time::from_le_bytes(take(input)?),
                writes: take_writes(input)?,
                is_logged: true,
            };
            self.add_hold(attempt, hold).ok()?;
        }
        input.is_empty().then_some(())
    }

    /// Must be called now and then with the end of the log. The state must be exactly what the log
    /// has up to there, and the log must be synced. Writes the state to disk, a bit at a time.
    pub fn maintain(&mut self, position: LogPosition) -> Result<(), StorageError> {
        if self.store.is_full() || position.offset - self.saved >= self.max_replay {
            self.save(position)?;
        }
        self.store.keep_up()
    }

    /// Whether [`Self::work`] has something to do.
    pub fn has_work(&self) -> bool {
        self.store.has_work()
    }

    /// Does a small piece of the work on disk that [`Self::maintain`] would do later.
    pub fn work(&mut self) -> Result<(), StorageError> {
        self.store.step()
    }

    fn save(&mut self, position: LogPosition) -> Result<(), StorageError> {
        self.saved = position.offset;
        let extra = self.extra();
        self.store.freeze(Checkpoint { position, extra })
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

    /// Holds this shard's own part of an attempt that it coordinates. The log doesn't have that.
    pub fn hold_own(&mut self, number: AttemptNumber, hold: Hold) -> Result<(), StorageError> {
        let result = self.add_hold(self.own(number), hold);
        result.map_err(StorageError::Corrupt)
    }

    /// Ends such a hold without making its changes.
    pub fn release_own(&mut self, number: AttemptNumber) -> Result<(), StorageError> {
        let ended = self.end_hold(self.own(number));
        ended.map(drop).map_err(StorageError::Corrupt)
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
            Key::Table(_) => None,
        };
        let adders = adders.into_iter().flat_map(Adders::attempts);
        let holder = self.held_keys.get(key).map(|h| h.attempt);
        adders.chain(holder).collect()
    }

    /// Undecided transactions. The order is fixed, so that a simulation can be repeated.
    pub fn holds(&self) -> BTreeMap<Attempt, &Hold> {
        self.holds.iter().map(|(a, h)| (*a, h)).collect()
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
        let found = self.store.get(&entry::row_key(key))?;
        found
            .map(|value| to_row(&value).ok_or_else(|| unreadable("a row")))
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
        // This shard gives its own transactions a later time than everything that is there.
        let others = adders.filter(|a| a.coordinator != self.shard);
        let times = others.filter_map(|a| Some(self.holds.get(&a)?.held_at));
        times.min().unwrap_or(Time::MAX)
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
    pub fn rows(
        &self,
        table: TableNumber,
        range: &RowRange,
        direction: Direction,
    ) -> Result<impl Iterator<Item = Stored<KeyAndRow>>, StorageError> {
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
    ) -> Result<impl Iterator<Item = Stored<KeyAndPastRow>>, StorageError> {
        let mut now = self.rows(table, range, direction)?.peekable();
        // This goes from key to key, however many old rows each has. All of them count for the pace of
        // a read, because there can be many that changed before `at` and don't matter to it.
        let mut rest = Some(range.clone());
        let replaced = std::iter::from_fn(move || {
            let range = rest.take()?;
            let key = self.old_rows.next_key(table, &range, direction)?;
            rest = Some(range.beyond(&key.key, direction));
            Some(key)
        });
        let mut replaced = replaced.peekable();
        Ok(std::iter::from_fn(move || {
            let order = match (now.peek(), replaced.peek()) {
                (None, None) => return None,
                (Some(Err(_)), _) | (_, None) => Ordering::Less,
                (None, _) => Ordering::Greater,
                (Some(Ok((a, _))), Some(b)) => match direction {
                    Direction::Ascending => a.cmp(&b.key),
                    Direction::Descending => b.key.cmp(a),
                },
            };
            let old = (order != Ordering::Less).then(|| replaced.next()).flatten();
            let new = (order != Ordering::Greater).then(|| now.next()).flatten();
            Some(match (new, old) {
                (Some(Err(e)), _) => Err(e),
                // Nothing that was replaced can be from the same time.
                (Some(Ok((key, row))), _) if row.posted_at <= at => Ok((key, Some(row))),
                (_, Some(key)) => {
                    let row = self.old_rows.row_at(&key, at).cloned();
                    Ok((key.key, row))
                }
                (Some(Ok((key, _))), None) => Ok((key, None)),
                (None, None) => unreachable!("one of them has the next key"),
            })
        }))
    }

    /// All tables, on shard 0. Other shards have none.
    pub fn tables(&self) -> &[Table] {
        &self.tables
    }

    /// Everything that matters, in a form that doesn't depend on how the store has arranged it.
    #[cfg(test)]
    pub fn contents(&self) -> impl PartialEq + std::fmt::Debug + use<> {
        let everything = crate::store::Keys {
            start: Vec::new(),
            end: vec![u8::MAX],
        };
        let mut entries = Vec::new();
        let mut scan = self.store.scan(everything).unwrap();
        while scan.next().unwrap() {
            if let Some(value) = scan.value() {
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
        (self.extra(), held_keys, adders, watchers, needed, entries)
    }

    /// Whether this shard has posted its part of an attempt that another one coordinates.
    pub fn has_posted(&self, attempt: Attempt, prepared_at: Time) -> HasPosted {
        self.posted.has(attempt, prepared_at)
    }

    /// Checks this shard's part of a transaction, in order. Each write comes with its index in the
    /// transaction, and each key appears once, except in [`Write::Exists`]. An error is about the first write with a problem.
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
    ) -> Result<Result<(Checked, Vec<LoggedWrite>), Problem>, StorageError> {
        let mut checked = Checked::default();
        let mut writes = Vec::with_capacity(part.len());
        let mut size = 0;
        let mut new_rows = None;
        for (index, write) in part {
            let index = *index;
            let holder = self.held_keys.get(&write.key()).copied();
            if let Write::Exists { key } = write {
                if let Some(attempt) = self.wait_to_need(key, holder) {
                    return Ok(Err(Problem::HeldBy(attempt)));
                }
                let write = LoggedWrite::Exists { key: key.clone() };
                if self.row(key)?.is_none() && !makes_row_of(&writes, &mut new_rows, &write) {
                    return Ok(Err(Problem::Rejected(index, Reject::Missing(index))));
                }
                size += write.encoded_len();
                writes.push(write);
                continue;
            }
            let holder = holder.map(|h| h.attempt);
            // A hold on a row can be about to change or delete the one that is there.
            if let (Key::Row(_), Some(attempt)) = (write.key(), holder) {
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
                    // Only here is it known how large the row gets.
                    size += change.encoded_len();
                    if size > MAX_TRANSACTION {
                        let reject = Reject::TransactionTooLarge;
                        return Ok(Err(Problem::Rejected(index, reject)));
                    }
                    writes.push(change);
                    continue;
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
                Write::CreateTable { name, definition } => LoggedWrite::CreateTable {
                    name: name.clone(),
                    definition: definition.clone(),
                },
                Write::Exists { .. } => unreachable!("that was handled above"),
            };
            if let Key::Row(key) = &write.key()
                && let Some(attempt) = self.wait_for_adders(key)
            {
                return Ok(Err(Problem::HeldBy(attempt)));
            }
            match self.existing(index, &write)? {
                Ok(None) => {}
                Ok(Some(posted_at)) => {
                    checked.duplicates.push(Duplicate { index, posted_at });
                    continue;
                }
                Err(reject) => return Ok(Err(Problem::Rejected(index, reject))),
            }
            if let Some(attempt) = holder {
                return Ok(Err(Problem::HeldBy(attempt)));
            }
            if let Err(problem) = self.check_deletion(index, &write, unreferenced) {
                return Ok(Err(problem));
            }
            size += write.encoded_len();
            writes.push(write);
        }
        if size > MAX_TRANSACTION {
            let (index, _) = part[0];
            return Ok(Err(Problem::Rejected(index, Reject::TransactionTooLarge)));
        }
        Ok(Ok((checked, writes)))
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
    /// place in the transaction.
    fn existing(
        &self,
        index: usize,
        write: &LoggedWrite,
    ) -> Result<Result<Option<Time>, Reject>, StorageError> {
        Ok(match write {
            // What a row or a table contains is up to the SQL layer. Here only the key counts.
            LoggedWrite::InsertRow { key, .. } => Ok(self.row(key)?.map(|r| r.posted_at)),
            LoggedWrite::ChangeRow { key, expected, .. } => {
                match (self.row(key)?.map(|r| r.posted_at), expected) {
                    (found, expected) if found == *expected => Ok(None),
                    (_, None) => Err(Reject::AlreadyExists(index)),
                    (_, Some(_)) => Err(Reject::RowChanged(index)),
                }
            }
            LoggedWrite::Add { key, .. } => match self.row(key)? {
                Some(_) => Ok(None),
                None => Err(Reject::RowChanged(index)),
            },
            LoggedWrite::Unchanged { key, version } => match self.row(key)? {
                Some(row) if row.posted_at == *version => Ok(None),
                _ => Err(Reject::RowChanged(index)),
            },
            LoggedWrite::Exists { key } => match self.row(key)? {
                Some(_) => Ok(None),
                None => Err(Reject::Missing(index)),
            },
            LoggedWrite::CreateTable { name, .. } => {
                let table = self.tables.iter().find(|t| t.name == *name);
                Ok(table.map(|t| t.posted_at))
            }
        })
    }

    /// Makes one logged change. An error means the log contradicts itself.
    pub fn apply(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError> {
        self.change(lsn, entry).map_err(|e| match e {
            Wrong::Log(detail) => StorageError::Corrupt(detail),
            Wrong::Store(e) => e,
        })
    }

    fn change(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), Wrong> {
        match &entry.record {
            Record::Applied { writes } => self.write_all(writes, entry.at),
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
                };
                Ok(self.add_hold(*attempt, hold)?)
            }
            Record::Committed { hold } => {
                let ended = self.end_hold(self.own(*hold))?;
                let key = entry::decision_key(*hold);
                self.store.put(&key, &entry.at.to_le_bytes());
                self.write_all(&ended.writes, entry.at)
            }
            Record::Aborted { hold } => {
                self.end_hold(self.own(*hold))?;
                Ok(())
            }
            Record::Posted { attempt, posted_at } => {
                let ended = self.end_hold(*attempt)?;
                self.posted.add(*attempt, entry.at);
                self.write_all(&ended.writes, *posted_at)
            }
            Record::Released { attempt } => {
                self.end_hold(*attempt)?;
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
                let key = entry::decision_key(*attempt);
                if self.store.put(&key, &entry.at.to_le_bytes()) {
                    return Err(format!("attempt {attempt} was decided twice").into());
                }
                self.write_all(writes, entry.at)
            }
            Record::Attempts { until } => {
                self.attempts = self.attempts.max(*until);
                Ok(())
            }
            Record::Leader | Record::Copies(_) => Ok(()),
        }
    }

    fn write_all(&mut self, writes: &[LoggedWrite], at: Time) -> Result<(), Wrong> {
        for write in writes {
            if write.key().shard(self.shard_count) != self.shard {
                return Err(format!("{:?} belongs to another shard", write.key()).into());
            }
            let replaced = match write {
                LoggedWrite::InsertRow { key, value } => {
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
                LoggedWrite::Unchanged { .. } => false,
                LoggedWrite::Exists { key } => {
                    self.references.add(key, at);
                    false
                }
                LoggedWrite::CreateTable { name, definition } => {
                    let known = self.tables.iter().any(|t| t.name == *name);
                    self.tables.push(Table {
                        name: name.clone(),
                        definition: definition.clone(),
                        posted_at: at,
                    });
                    known
                }
            };
            if replaced {
                return Err(format!("{:?} was written twice", write.key()).into());
            }
        }
        Ok(())
    }

    /// Adds to a row. Others that were posted later can have done that already.
    fn add(&mut self, key: &RowKey, additions: &[Addition], at: Time) -> Result<(), Wrong> {
        let wrong = || format!("nothing can be added to {key:?} like this");
        let old = self.row(key)?.ok_or_else(wrong)?;
        let add = |value: &[u8]| add_to(value, additions);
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
        let value = entry::encode_row(new.posted_at, &new.value);
        self.store.put(&entry::row_key(key), &value);
        Ok(())
    }

    fn add_hold(&mut self, attempt: Attempt, hold: Hold) -> Result<(), String> {
        for write in &hold.writes {
            let is_new = if let LoggedWrite::Unchanged { key, .. } = write {
                let is_free =
                    !self.held_keys.contains_key(&write.key()) && !self.adders.contains_key(key);
                let watchers = self.watchers.entry(key.clone()).or_default();
                is_free && watchers.add(hold.prepared_at, attempt)
            } else if let LoggedWrite::Exists { key } = write {
                let holder = self.held_keys.get(&write.key());
                // The same transaction can make the row.
                let is_free = holder.is_none_or(|h| h.keeps_row || h.attempt == attempt);
                let needed = self.needed.entry(key.clone()).or_default();
                is_free && needed.add(hold.prepared_at, attempt)
            } else if let LoggedWrite::Add { key, additions } = write {
                let is_free =
                    !self.held_keys.contains_key(&write.key()) && !self.watchers.contains_key(key);
                let adders = self.adders.entry(key.clone()).or_default();
                if attempt.coordinator != self.shard {
                    self.adding.insert((hold.held_at, attempt));
                }
                is_free && adders.add(hold.prepared_at, attempt, additions)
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
                    Key::Table(_) => true,
                };
                let holder = Holder { attempt, keeps_row };
                is_free && self.held_keys.insert(write.key(), holder).is_none()
            };
            if !is_new {
                return Err(format!("{:?} was held twice", write.key()));
            }
        }
        match self.holds.insert(attempt, hold) {
            None => Ok(()),
            Some(_) => Err(format!("{attempt:?} was held twice")),
        }
    }

    fn end_hold(&mut self, attempt: Attempt) -> Result<Hold, String> {
        let hold = self
            .holds
            .remove(&attempt)
            .ok_or_else(|| format!("there is no open hold for {attempt:?}"))?;
        self.adding.remove(&(hold.held_at, attempt));
        for write in &hold.writes {
            match write {
                LoggedWrite::Add { key, additions } => {
                    if let Some(adders) = self.adders.get_mut(key) {
                        adders.remove(hold.prepared_at, attempt, additions);
                        if adders.is_empty() {
                            self.adders.remove(key);
                        }
                    }
                }
                LoggedWrite::Unchanged { key, .. } => {
                    Watchers::end(&mut self.watchers, key, hold.prepared_at, attempt);
                }
                LoggedWrite::Exists { key } => {
                    Watchers::end(&mut self.needed, key, hold.prepared_at, attempt);
                }
                _ => {
                    self.held_keys.remove(&write.key());
                }
            }
        }
        Ok(hold)
    }
}

/// The attempts that ended with a [`Record::Posted`] not long ago.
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
            | Record::Decided { writes, .. } => &writes[..],
            _ => &[],
        };
        let mut new_rows = None;
        for (index, write) in writes.iter().enumerate() {
            if !matches!(self.existing(0, write)?, Ok(None))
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
    new_rows: &mut Option<HashSet<Key>>,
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
    use crate::numbers::RowPlace;
    use crate::sim::MemDirectory;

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
            definition: [].into(),
        };
        let row = || Some([1].into());
        let applied = |write: LoggedWrite| Record::Applied {
            writes: vec![write],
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
}
