//! Runs a SELECT. Each shard filters its rows and does as much of the sorting and summing as it
//! can on its own, and the results are then put together.

use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Deref;
use std::sync::Arc;

use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};
use tokio::task::block_in_place;

use super::bind::{Aggregate, AggregateKind};
use super::catalog::{Relation, Table, TableIndex, place_of};
use super::change::OwnRows;
use super::error::{SqlError, code};
use super::expr::{CompareOp, Expr, Row, add, divide};
use super::memory::{Meter, Reserved, size_of_values};
use super::plan::{GroupPlan, Order, Select, SortKey};
use super::value::{Type, Value, check_numeric, integer, out_of_range};
use super::{Database, join, read_error};
use crate::indexes::{Usable, after_all, put_value, shortened};
use crate::numbers::{RowPlace, ShardCount, TableNumber, Time};
use crate::pace::Pace;
use crate::shard::Scope;
use crate::state::State;
use crate::store::Direction;
use crate::types::{RowKey, RowRange, ShardId};

mod access;
mod part;
mod scan;

use access::{Access, Choice, MAX_ACCESSES, choose_places, key_cells};
pub(super) use access::{Lookup, can_look_up, cost};
pub(crate) use part::PartResult;
use part::merge;
pub(super) use part::{Part, Progress};
pub(crate) use scan::{ReadAt, Running, Scan};

/// `now` is the time at which the transaction started. `own` has the rows that it has changed.
pub(crate) fn run(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<Vec<Vec<Value>>, SqlError> {
    let read = |reading| run_once(db, select, params, now, own, reading);
    try_readings(Reading::Now, read)
}

// With more than any of these, a SELECT gets a thread of its own, because other clients of the thread
// would wait too long.

/// Rows to look at, sort or compute here, and not on the shard.
const MAX_QUICK_ROWS: usize = 100;
/// The size of the rows that the transaction has written.
const MAX_QUICK_BYTES: usize = 64 << 10;
/// See [`key_cells`].
const MAX_QUICK_CELLS: usize = 10_000;

/// Does the same as [`run`], but on the threads of the server's runtime. It only blocks its thread if this
/// isn't a SELECT that reads a few rows of one shard.
pub(crate) async fn run_on_runtime(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<Vec<Vec<Value>>, SqlError> {
    let first = match run_quickly(db, select, params, now, own).await? {
        Quick::Done(rows) => return Ok(rows),
        Quick::NotTried => Reading::Now,
        Quick::NeedsPause => Reading::AsOfOneTime,
    };
    // This waits for the shards, and may have many rows to sort.
    let read = |reading| run_once(db, select, params, now, own, reading);
    block_in_place(|| try_readings(first, read))
}

enum Quick {
    Done(Vec<Vec<Value>>),
    /// It reads several shards, or could be much work for this thread.
    NotTried,
    /// The shard has too much to read for [`Reading::Now`].
    NeedsPause,
}

/// While this waits for the shard, the thread can do something else.
async fn run_quickly(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<Quick, SqlError> {
    let [Relation::Table(_)] = &select.tables[..] else {
        return Ok(Quick::NotTried);
    };
    if own.len() > MAX_QUICK_ROWS || own.bytes() > MAX_QUICK_BYTES {
        return Ok(Quick::NotTried);
    }
    let mut select = select.clone();
    let Some(bounds) = Bounds::fill(db, &mut select, params, now)? else {
        return Ok(Quick::Done(Vec::new()));
    };
    let Relation::Table(table) = &select.tables[0] else {
        unreachable!("it was one before");
    };
    let table = &table.clone();
    if key_cells(table, select.filter.as_ref()) > MAX_QUICK_CELLS {
        return Ok(Quick::NotTried);
    }
    let count = db.ledger.shard_count();
    let select = Arc::new(select);
    let mut places = Places::find(table, &select, bounds.needed(), None, None, own, count)?;
    if places.shards.len() > 1 {
        return Ok(Quick::NotTried);
    }
    let scans = places.scans(&select, bounds.needed(), ReadAt::Latest, None, false);
    let mut parts = vec![places.own_part];
    if let Some((shard, scan)) = scans.into_iter().next() {
        match db.ledger.ask(shard, scan).await.map_err(read_error)? {
            Err(e) if e.code == code::SERIALIZATION => return Ok(Quick::NeedsPause),
            part => parts.push(part?),
        }
        if parts
            .iter()
            .any(|part| part.has_new_index || part.lacks_index)
        {
            block_in_place(|| learn_of_indexes(db, table, &parts));
        } else {
            learn_of_indexes(db, table, &parts);
        }
    }
    let rows = if parts.iter().map(PartResult::len).sum::<usize>() > MAX_QUICK_ROWS {
        block_in_place(|| bounds.finish(&select, parts))
    } else {
        bounds.finish(&select, parts)
    };
    rows.map(Quick::Done)
}

fn try_readings<T>(
    first: Reading,
    read: impl Fn(Reading) -> Result<T, SqlError>,
) -> Result<T, SqlError> {
    // A shard remembers what was replaced in the last seconds, so this rarely takes many tries.
    let mut tries = vec![first, Reading::AsOfOneTime, Reading::AsOfOneTime];
    tries.extend([Reading::Whole; 7]);
    let mut result = Err(too_old());
    for reading in tries {
        result = read(reading);
        if !matches!(&result, Err(e) if e.code == code::SERIALIZATION) {
            break;
        }
    }
    result
}

/// Finds the rows with these keys, and returns all their columns and then the posting time, or null if the
/// transaction has written the row. A key has the values of the columns in [`Table::key`].
pub(super) fn rows_with_keys(
    db: &Database,
    table: &Arc<Table>,
    keys: Vec<Vec<Value>>,
    own: &OwnRows,
) -> Result<Vec<Vec<Value>>, SqlError> {
    let output = (0..=table.columns.len()).map(Expr::Column).collect();
    let select = Arc::new(Select::simple(table, output));
    let mut found = Vec::new();
    // With more keys at once it would read the whole table.
    for keys in keys.chunks(MAX_ACCESSES) {
        let lookup = Lookup {
            columns: table.key.clone(),
            keys: keys.to_vec(),
            _memory: None,
        };
        let rows = try_readings(Reading::Now, |reading| {
            let parts = fetch(db, &select, None, Some(&lookup), None, own, reading)?;
            merge(&select, parts, None)
        });
        found.extend(rows?);
    }
    Ok(found)
}

/// Reads some columns of the next rows on a shard, in the order of their keys, beginning with `start`. Leaves out rows
/// with a null in one of the first `not_null` columns. After the columns comes the posting time.
///
/// If there are fewer than `count`, these were the last.
pub(super) fn next_rows(
    db: &Database,
    table: &Arc<Table>,
    (shard, start): (ShardId, Vec<u8>),
    (columns, not_null): (&[usize], usize),
    count: usize,
) -> Result<Vec<Vec<Value>>, SqlError> {
    let columns = columns.iter().copied().chain([table.columns.len()]);
    let output: Vec<_> = columns.map(Expr::Column).collect();
    let is_set = |e: &Expr| Expr::Not(Box::new(Expr::IsNull(Box::new(e.clone()))));
    let filter = output[..not_null].iter().map(is_set);
    let filter = filter.reduce(|a, b| Expr::And(Box::new(a), Box::new(b)));
    let select = Select {
        filter,
        ..Select::simple(table, output)
    };
    let scan = Scan {
        select: Arc::new(select),
        accesses: vec![Access::Rows {
            place: None,
            range: RowRange { start, end: None },
        }],
        needed: Some(count),
        at: ReadAt::AsOf(db.ledger.snapshot().map_err(read_error)?),
        is_limited: false,
        memory: None,
        direction: Some(Direction::Ascending),
        hidden: HashSet::new(),
        is_whole: false,
    };
    let parts = db.ledger.ask_each(vec![(shard, Arc::new(scan))]);
    let mut rows = Vec::new();
    for part in parts.map_err(read_error)? {
        for (_, row) in part?.rows {
            rows.push(row?);
        }
    }
    Ok(rows)
}

/// Whether more than one row has these values in these columns now.
pub(super) fn is_there_twice(
    db: &Database,
    table: &Arc<Table>,
    columns: &[usize],
    values: &[Value],
) -> Result<bool, SqlError> {
    let mut select = Select::simple(table, vec![Expr::Const(Value::Bool(true))]);
    select.filter = has_values(columns, values);
    select.limit = Some(Expr::Const(Value::Int(2)));
    let rows = run(db, &select, &[], &Value::Null, &OwnRows::default())?;
    Ok(rows.len() == 2)
}

/// The condition that a row has these values in these columns.
pub(super) fn has_values(columns: &[usize], values: &[Value]) -> Option<Expr> {
    let equal = columns.iter().zip(values).map(|(column, value)| {
        let value = Box::new(Expr::Const(value.clone()));
        Expr::Compare(CompareOp::Equal, Box::new(Expr::Column(*column)), value)
    });
    equal.reduce(|a, b| Expr::And(Box::new(a), Box::new(b)))
}

/// With more keys than this, [`find_referrer`] doesn't compare each row with each of them.
const MAX_COMPARED: usize = if cfg!(test) { 2 } else { 100 };

/// Looks for a row of `table` that has one of these keys of another table in `columns`, at a time after the
/// start of this call. Returns the key.
pub(super) fn find_referrer(
    db: &Database,
    (table, columns): (&Arc<Table>, &[usize]),
    (other, keys): (&Table, &[Vec<Value>]),
    own: &OwnRows,
) -> Result<Option<Vec<Value>>, SqlError> {
    let output: Vec<_> = columns.iter().copied().map(Expr::Column).collect();
    let mut select = Select::simple(table, output.clone());
    let is_short = keys.len() <= MAX_COMPARED;
    if is_short {
        let conditions = keys.iter().map(|key| {
            let equal = output.iter().zip(key).map(|(column, value)| {
                let value = Box::new(Expr::Const(value.clone()));
                Expr::Compare(CompareOp::Equal, Box::new(column.clone()), value)
            });
            equal.reduce(|a, b| Expr::And(Box::new(a), Box::new(b)))
        });
        let any = |a, b| Expr::Or(Box::new(a), Box::new(b));
        select.filter = conditions.flatten().reduce(any);
    } else {
        select.output = (0..columns.len()).map(Expr::Column).collect();
        select.grouping = Some(GroupPlan {
            keys: output,
            aggregates: Vec::new(),
        });
    }
    let select = Arc::new(select);
    let lookup = Lookup {
        columns: columns.to_vec(),
        keys: keys.to_vec(),
        _memory: None,
    };
    let needed = is_short.then_some(1);
    // What is there now could be from before the start of this call by the clock of another shard.
    let rows = try_readings(Reading::AsOfOneTime, |reading| {
        let parts = fetch(db, &select, needed, Some(&lookup), None, own, reading)?;
        merge(&select, parts, needed)
    })?;
    if is_short {
        return Ok(rows.into_iter().next());
    }
    let keys: HashSet<_> = keys.iter().map(|key| other.key_of(key.iter())).collect();
    let mut rows = rows.into_iter();
    Ok(rows.find(|row| {
        let key = other.key_of(row.iter());
        key.is_some() && keys.contains(&key)
    }))
}

/// How a SELECT reads the shards.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Reading {
    /// One shard doesn't need a time if it is quick.
    Now,
    /// So that it can pause.
    AsOfOneTime,
    /// The same without a pause, for rows that change faster than it can read them.
    Whole,
}

fn took_too_long() -> SqlError {
    SqlError::new(
        code::SERIALIZATION,
        "reading this takes too long without a pause",
    )
}

fn too_old() -> SqlError {
    let message = "the rows changed too fast to read them all as of one time";
    SqlError::new(code::SERIALIZATION, message).hint("Try again.")
}

fn run_once(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
    reading: Reading,
) -> Result<Vec<Vec<Value>>, SqlError> {
    let mut select = select.clone();
    let Some(bounds) = Bounds::fill(db, &mut select, params, now)? else {
        return Ok(Vec::new());
    };
    let needed = bounds.needed();

    let parts = match select.joined.take() {
        Some(joined) if select.tables.len() > 1 => {
            vec![join::run(db, &mut select, joined, needed, own, reading)?]
        }
        _ if select.tables.is_empty() => {
            let mut part = Part::new(&select, needed, None);
            part.add(&no_columns)?;
            vec![part.finish()]
        }
        _ => {
            let shared = Arc::new(select);
            let parts = fetch(db, &shared, needed, None, None, own, reading)?;
            select = Arc::unwrap_or_clone(shared);
            parts
        }
    };
    bounds.finish(&select, parts)
}

/// Which rows of the result a SELECT returns.
struct Bounds {
    offset: usize,
    limit: Option<usize>,
}

impl Bounds {
    /// Puts the values into the SELECT. Returns `None` if it returns no rows at all.
    fn fill(
        db: &Database,
        select: &mut Select,
        params: &[Value],
        now: &Value,
    ) -> Result<Option<Self>, SqlError> {
        select.fill(params, now);
        // A prepared statement can be older than an index.
        let catalog = db.catalog();
        for relation in &mut select.tables {
            if let Relation::Table(table) = relation
                && let Some(newest) = catalog.newest(table)
            {
                *table = newest.clone();
            }
        }
        let bound = |e: &Option<Expr>, what: &str, code| match e {
            None => Ok(None),
            Some(e) => match e.eval(&no_columns)? {
                Value::Null => Ok(None),
                Value::Int(n) => match usize::try_from(n) {
                    Ok(n) => Ok(Some(n)),
                    Err(_) => Err(SqlError::new(code, format!("{what} must not be negative"))),
                },
                other => unreachable!("{other:?} is not a number"),
            },
        };
        let offset = bound(&select.offset, "OFFSET", "2201X")?.unwrap_or(0);
        let limit = bound(&select.limit, "LIMIT", code::INVALID_LIMIT)?;
        Ok((limit != Some(0)).then_some(Self { offset, limit }))
    }

    /// No more rows than these are needed from any shard.
    fn needed(&self) -> Option<usize> {
        self.limit.map(|n| n.saturating_add(self.offset))
    }

    fn finish(&self, select: &Select, parts: Vec<PartResult>) -> Result<Vec<Vec<Value>>, SqlError> {
        let mut rows = merge(select, parts, self.needed())?;
        rows.drain(..self.offset.min(rows.len()));
        if let Some(limit) = self.limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }
}

/// Runs a SELECT from one table on the shards that have its rows, and returns their parts.
///
/// A join reads all its tables at one time, and counts the memory that they need.
pub(super) fn fetch(
    db: &Database,
    select: &Arc<Select>,
    needed: Option<usize>,
    lookup: Option<&Lookup>,
    join: Option<(Time, &Meter)>,
    own: &OwnRows,
    reading: Reading,
) -> Result<Vec<PartResult>, SqlError> {
    let (at, memory) = join.unzip();
    let table = match &select.tables[0] {
        Relation::Table(table) => table,
        Relation::Schema(table) => {
            let reserved = memory.map(|m| m.reserve(0)).transpose()?;
            let mut part = Part::new(&**select, needed, reserved);
            if db.has_other_nodes {
                db.reload_catalog().map_err(read_error)?;
            }
            for row in own.catalog(db).schema_rows(table) {
                if part.add(&|i| row[i].clone())?.is_full() {
                    break;
                }
            }
            return Ok(vec![part.finish()]);
        }
    };

    let count = db.ledger.shard_count();
    let mut places = Places::find(table, select, needed, lookup, memory, own, count)?;
    if places.shards.is_empty() {
        return Ok(vec![places.own_part]);
    }
    let read_at = match at {
        Some(at) => ReadAt::AsOf(at),
        // One shard is at one time anyway.
        None if places.shards.len() == 1 && reading == Reading::Now => ReadAt::Latest,
        None => ReadAt::AsOf(db.ledger.snapshot().map_err(read_error)?),
    };
    let scans = places.scans(select, needed, read_at, memory, reading == Reading::Whole);
    let parts = db.ledger.ask_each(scans).map_err(read_error)?;
    let parts = parts.into_iter().collect::<Result<Vec<_>, _>>()?;
    learn_of_indexes(db, table, &parts);
    Ok(std::iter::once(places.own_part).chain(parts).collect())
}

/// Makes sure that the next query can use an index that this one couldn't. This only blocks the thread if
/// another node has made or dropped an index.
fn learn_of_indexes(db: &Database, table: &Table, parts: &[PartResult]) {
    if parts.iter().any(|part| part.lacks_index) {
        // Another node can have dropped the index.
        if db.has_other_nodes {
            let _ = db.reload_catalog();
        }
        if let Some(newest) = db.catalog().newest(table) {
            db.build_again(newest);
        }
    }
    // A prepared statement can have an old table although the catalog has the index by now.
    let is_newest = || {
        let catalog = db.catalog();
        let newest = catalog.newest(table);
        newest.is_none_or(|newest| newest.indexes.len() <= table.indexes.len())
    };
    if db.has_other_nodes && parts.iter().any(|part| part.has_new_index) && is_newest() {
        // The answer is right without the index, also if the shard with the tables is away.
        let _ = db.reload_catalog();
    }
}

/// Where the rows of a SELECT from one table are.
struct Places {
    /// See [`Scan::direction`].
    direction: Option<Direction>,
    /// What the transaction has written itself.
    own_part: PartResult,
    shards: BTreeMap<ShardId, Vec<Access>>,
    /// See [`Scan::hidden`].
    hidden: HashMap<ShardId, HashSet<Arc<[u8]>>>,
}

impl Places {
    fn find(
        table: &Table,
        select: &Arc<Select>,
        needed: Option<usize>,
        lookup: Option<&Lookup>,
        memory: Option<&Meter>,
        own: &OwnRows,
        count: ShardCount,
    ) -> Result<Self, SqlError> {
        let reserved = memory.map(|m| m.reserve(0)).transpose()?;
        let mut own_part = Part::new(&**select, needed, reserved);
        let mut shards = BTreeMap::<ShardId, Vec<Access>>::new();
        let mut hidden = HashMap::<ShardId, HashSet<Arc<[u8]>>>::new();
        let Choice {
            accesses,
            direction,
        } = choose_places(table, select, needed, lookup);
        let mut has_all_own = false;
        let mut in_index = HashSet::new();
        for access in accesses {
            if let Access::Row(key) = &access
                && let Some(row) = own.get(key)
            {
                own.look_at(key, row);
                if let Some(value) = &row.value {
                    own_part.add_stored(table, value, None)?;
                }
                continue;
            }
            let everything = RowRange::default();
            let rows = match &access {
                Access::Everything => Some((None, &everything)),
                Access::Rows { place, range } => Some((*place, range)),
                // A shard that can't use the index looks at everything.
                Access::Index { .. } if !has_all_own => {
                    has_all_own = true;
                    Some((None, &everything))
                }
                Access::Index { .. } | Access::Row(_) => None,
            };
            if let Some((place, range)) = rows {
                for (key, row) in own.of(table, place, range) {
                    let keys = hidden.entry(key.shard(count)).or_default();
                    keys.insert(key.key.clone());
                    own.look_at(key, row);
                    if let Some(value) = &row.value {
                        own_part.add_stored(table, value, None)?;
                    }
                }
            }
            match access.shard(count) {
                // Different places can have the same entries to look at, because an entry doesn't always say
                // what its place is. On one shard, that would find each row twice.
                Some(shard) => {
                    if let Access::Index { range, .. } = &access
                        && !in_index.insert((shard, range.clone()))
                    {
                        continue;
                    }
                    shards.entry(shard).or_default().push(access);
                }
                None => {
                    for shard in count.shards() {
                        shards.entry(shard).or_default().push(access.clone());
                    }
                }
            }
        }
        Ok(Self {
            direction,
            own_part: own_part.finish(),
            shards,
            hidden,
        })
    }

    /// What to ask each shard.
    fn scans(
        &mut self,
        select: &Arc<Select>,
        needed: Option<usize>,
        at: ReadAt,
        memory: Option<&Meter>,
        is_whole: bool,
    ) -> Vec<(ShardId, Arc<Scan>)> {
        let direction = self.direction;
        let scans = std::mem::take(&mut self.shards).into_iter();
        let scans = scans.map(|(shard, accesses)| {
            let scan = Scan {
                select: select.clone(),
                accesses,
                needed,
                at,
                is_limited: memory.is_some(),
                memory: memory.cloned(),
                direction,
                hidden: self.hidden.remove(&shard).unwrap_or_default(),
                is_whole,
            };
            (shard, Arc::new(scan))
        });
        scans.collect()
    }
}

fn no_columns(_: usize) -> Value {
    unreachable!("there is no table")
}

impl Select {
    /// All rows of a table.
    fn simple(table: &Arc<Table>, output: Vec<Expr>) -> Self {
        Self {
            tables: vec![Relation::Table(table.clone())],
            joined: None,
            filter: None,
            grouping: None,
            having: None,
            output,
            columns: Vec::new(),
            order: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    fn fill(&mut self, params: &[Value], now: &Value) {
        let grouping = self.grouping.iter_mut().flat_map(|g| {
            let args = g.aggregates.iter_mut().filter_map(|a| a.arg.as_mut());
            g.keys.iter_mut().chain(args)
        });
        let all = self
            .output
            .iter_mut()
            .chain(&mut self.filter)
            .chain(&mut self.having)
            .chain(&mut self.limit)
            .chain(&mut self.offset)
            .chain(self.order.iter_mut().filter_map(|o| match &mut o.by {
                SortKey::Output(_) => None,
                SortKey::Expr(e) => Some(e),
            }))
            .chain(grouping);
        all.for_each(|e| e.fill(params, now));
        if let Some(joined) = &mut self.joined {
            joined.fill(params, now);
        }
    }
}

#[cfg(test)]
mod tests;
