//! Runs a SELECT. Each shard filters its rows and does as much of the sorting and summing as it
//! can on its own, and the results are then put together.

use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Deref;
use std::sync::Arc;

use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

use super::bind::{Aggregate, AggregateKind};
use super::catalog::{Relation, Table, decode_row, place_of};
use super::change::OwnRows;
use super::error::{SqlError, code};
use super::expr::{CompareOp, Expr, Row, add, divide};
use super::memory::{Meter, Reserved, size_of_values};
use super::plan::{GroupPlan, Order, Select, SortKey};
use super::value::{Type, Value, check_numeric, integer, out_of_range};
use super::{Database, join, read_error};
use crate::numbers::{RowPlace, ShardCount, Time};
use crate::pace::Pace;
use crate::shard::Scope;
use crate::state::State;
use crate::store::Direction;
use crate::types::{RowKey, RowRange, ShardId};

mod access;
mod part;
mod scan;

use access::{Access, MAX_ACCESSES, choose_accesses, key_direction};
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
    try_readings(Reading::Now, |reading| {
        run_once(db, select, params, now, own, reading)
    })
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
    select.fill(params, now);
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
    if limit == Some(0) {
        return Ok(Vec::new());
    }
    // No more than these are needed from any shard.
    let needed = limit.map(|n| n.saturating_add(offset));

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
    let mut rows = merge(&select, parts, needed)?;
    rows.drain(..offset.min(rows.len()));
    if let Some(limit) = limit {
        rows.truncate(limit);
    }
    Ok(rows)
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
            for row in db.catalog().schema_rows(table) {
                if part.add(&|i| row[i].clone())?.is_full() {
                    break;
                }
            }
            return Ok(vec![part.finish()]);
        }
    };

    let count = db.ledger.shard_count();
    let reserved = memory.map(|m| m.reserve(0)).transpose()?;
    let mut own_part = Part::new(&**select, needed, reserved);
    let mut shards = BTreeMap::<ShardId, Vec<Access>>::new();
    let mut hidden = HashMap::<ShardId, HashSet<Arc<[u8]>>>::new();
    for access in choose_accesses(table, select.filter.as_ref(), lookup) {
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
            _ => None,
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
            Some(shard) => shards.entry(shard).or_default().push(access),
            None => {
                for shard in count.shards() {
                    shards.entry(shard).or_default().push(access.clone());
                }
            }
        }
    }
    let own_part = own_part.finish();
    if shards.is_empty() {
        return Ok(vec![own_part]);
    }
    let read_at = match at {
        Some(at) => ReadAt::AsOf(at),
        // One shard is at one time anyway.
        None if shards.len() == 1 && reading == Reading::Now => ReadAt::Latest,
        None => ReadAt::AsOf(db.ledger.snapshot().map_err(read_error)?),
    };
    let direction = key_direction(select);
    let questions = shards.into_iter().map(|(shard, accesses)| {
        let scan = Scan {
            select: select.clone(),
            accesses,
            needed,
            at: read_at,
            is_limited: memory.is_some(),
            memory: memory.cloned(),
            direction,
            hidden: hidden.remove(&shard).unwrap_or_default(),
            is_whole: reading == Reading::Whole,
        };
        (shard, Arc::new(scan))
    });
    let parts = db.ledger.ask_each(questions).map_err(read_error)?;
    std::iter::once(Ok(own_part)).chain(parts).collect()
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
