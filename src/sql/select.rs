//! Runs a SELECT. Each shard filters its rows and does as much of the sorting and summing as it
//! can on its own, and the results are then put together.

use std::cell::OnceCell;
use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Deref;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};
use tokio::task::{block_in_place, yield_now};

use super::bind::{Aggregate, AggregateKind, ListPlan};
use super::catalog::{Catalog, Relation, Table, TableIndex, place_of};
use super::change::{OwnRows, length};
use super::error::{SqlError, code};
use super::expr::{Columns, CompareOp, Expr, Row, add, check_text_len, divide};
use super::interrupt::{self, Interrupt};
use super::memory::{Meter, Reserved, size_of_values};
use super::plan::{GroupPlan, Order, Select, SortKey};
use super::system::{CatalogFunction, Known, System};
use super::value::{Type, Value, check_numeric, integer, out_of_range};
use super::{Database, join, read_error};
use crate::actor::CantLook;
use crate::indexes::{Usable, after_all, put_value, shortened, take_value};
use crate::numbers::{RowPlace, ShardCount, TableNumber, Time};
use crate::old_rows::Pin;
use crate::pace::Pace;
use crate::shard::Scope;
use crate::state::{NearEntries, NearRows, PastRow, State};
use crate::store::Direction;
use crate::types::{Error, RowKey, RowRange, ShardId};

mod access;
mod by_key;
mod computed;
mod dependent;
mod distinct;
mod ends;
pub(super) mod explain;
mod in_order;
mod large;
mod list;
mod operation;
mod part;
mod partners;
mod scan;
pub(super) mod subquery;
mod window;

use access::{Access, Choice, MAX_ACCESSES, choose_places, key_cells};
pub(super) use access::{Lookup, can_look_up, complete_keys, cost};
pub(super) use dependent::{MAX_FINDING, exist_alone};
use distinct::Distinct;
pub(super) use large::LargePlaces;
pub(crate) use list::List;
use list::Taken;
pub(crate) use part::PartResult;
pub(super) use part::{Part, Progress};
use part::{check_row_size, check_values, compare, merge, merge_counted, sort_by};
#[cfg(test)]
pub(super) use partners::joined as with_partners;
use scan::Covering;
pub(crate) use scan::{ReadAt, Running, Scan};
pub(super) use subquery::is_of_values;
use subquery::{Answers, answer_alone, run_with};

/// `now` is the time at which the transaction started. `own` has the rows that it has changed.
pub(crate) fn run(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<Vec<Vec<Value>>, SqlError> {
    Ok(run_with_answers(db, select, params, now, None, own)?.rows)
}

/// The same, and what came out of the subqueries. With `memory`, its result counts there.
pub(super) fn run_with_answers(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    memory: Option<&Meter>,
    own: &OwnRows,
) -> Result<Output, SqlError> {
    if memory.is_none()
        && let Some(rows) = run_by_key(db, select, params, now, own)
    {
        return Ok(Output {
            rows,
            ..Output::default()
        });
    }
    run_in_general(db, select, params, now, memory, own)
}

/// The result of a query for the row with a complete key, if that takes no waiting.
pub(super) fn run_by_key(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Option<Vec<Vec<Value>>> {
    by_key::look(db, select, params, now, own)
}

/// See [`by_key::guess`].
pub(super) fn guess_by_key(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Option<Vec<Vec<Value>>> {
    by_key::guess(db, select, params, now, own)
}

/// The same for every kind of query.
fn run_in_general(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    memory: Option<&Meter>,
    own: &OwnRows,
) -> Result<Output, SqlError> {
    try_readings_of(own.as_of.as_deref(), (db, own), Kind::Now, |reading| {
        let mut select = select.clone();
        select.fill(params, now, &|function| know(db, Some(own), function));
        run_filled(db, select, None, memory, own, reading)
    })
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
    let quick = run_quickly(db, select, params, now, own).await?;
    let has_many_keys = matches!(quick, Quick::HasManyKeys);
    let first = match quick {
        Quick::Done(rows) => return Ok(rows),
        Quick::NotTried | Quick::HasManyKeys => Kind::Now,
        Quick::NeedsPause => Kind::AsOfOneTime,
    };
    // This waits for the shards, and may have many rows to sort.
    let read = |reading| {
        let mut select = select.clone();
        select.fill(params, now, &|function| know(db, Some(own), function));
        let memory = makes_lists(&select).then_some(&db.join_memory);
        Ok(run_filled(db, select, None, memory, own, reading)?.rows)
    };
    let read = || try_readings_of(own.as_of.as_deref(), (db, own), first, read);
    match waits_by_itself(select, own) && !has_many_keys {
        true => read(),
        false => block_in_place(read),
    }
}

/// Whether this thread is only kept from other clients by those parts of a query that can take long, because these say so
/// themselves. That is cheaper for a small join.
fn waits_by_itself(select: &Select, own: &OwnRows) -> bool {
    let is_table = |relation: &Relation| matches!(relation, Relation::Table(_));
    let Some(joined) = &select.joined else {
        return false;
    };
    let mut exprs = (select.of_result())
        .chain(select.of_rows())
        .chain(joined.conditions());
    select.tables.iter().all(is_table)
        && select.subqueries.is_empty()
        && select.with.is_empty()
        && !makes_lists(select)
        && !exprs.any(|e| e.looks_up() || e.can_take_long())
        && own.len() <= MAX_QUICK_ROWS
        && own.bytes() <= MAX_QUICK_BYTES
}

/// Whether it keeps something of every row for `array_agg` or `string_agg`, which has to count as memory.
fn makes_lists(select: &Select) -> bool {
    let aggregates = select.grouping.iter().flat_map(|g| &g.aggregates);
    aggregates
        .into_iter()
        .any(|aggregate| aggregate.listing.is_some())
}

/// How often to look again at a shard that is busy, before it gets a message. Usually it is done in no time. And whoever
/// sends a message makes it busy for the others, so if everybody did that at once, they would keep doing it.
const MAX_LOOKS: usize = 10;

enum Quick {
    Done(Vec<Vec<Value>>),
    /// It could be much work for this thread, or it reads several shards and one of them is busy.
    NotTried,
    /// It takes long to work out which rows it needs.
    HasManyKeys,
    /// The shard has too much to read for [`Reading::Now`].
    NeedsPause,
}

/// Looks at the shards itself if they have nothing to do. If this waits for one, the thread can do something else.
async fn run_quickly(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<Quick, SqlError> {
    if let Some(rows) = by_key::look(db, select, params, now, own) {
        return Ok(Quick::Done(rows));
    }
    if !select.subqueries.is_empty() || !select.with.is_empty() || makes_lists(select) {
        return Ok(Quick::NotTried);
    }
    match &select.tables[..] {
        [Relation::Table(_)] => {}
        // Such as SELECT 1. Whatever looks at tables here or takes numbers can have to wait.
        [] if !(select.of_result())
            .chain(select.of_rows())
            .any(|e| e.looks_up() || e.can_take_long()) =>
        {
            let mut select = select.clone();
            select.fill(params, now, &|function| know(db, Some(own), function));
            let found = run_filled(db, select, None, None, own, Reading::Now)?;
            return Ok(Quick::Done(found.rows));
        }
        _ => return Ok(Quick::NotTried),
    }
    // If this gave up after it has worked these out, they would be worked out again.
    let mut bounds = select.limit.iter().chain(&select.offset);
    if bounds.any(|e| e.has(Expr::is_random)) {
        return Ok(Quick::NotTried);
    }
    if own.len() > MAX_QUICK_ROWS || own.bytes() > MAX_QUICK_BYTES {
        return Ok(Quick::NotTried);
    }
    let mut select = select.clone();
    select.fill(params, now, &|function| know(db, Some(own), function));
    let Some(bounds) = Bounds::of(db, &mut select)? else {
        return Ok(Quick::Done(Vec::new()));
    };
    if select.must_run_here(db) {
        return Ok(Quick::NotTried);
    }
    let Some(mut ends) = ends::of(&select) else {
        return look_quickly(db, select, bounds, own).await;
    };
    // Several have to be read at one time.
    let Some(end) = ends.pop().filter(|_| ends.is_empty()) else {
        return Ok(Quick::NotTried);
    };
    let one = Bounds {
        offset: 0,
        limit: Some(1),
    };
    Ok(match look_quickly(db, end, one, own).await? {
        Quick::Done(rows) => {
            let part = ends::group_of(&mut select, vec![rows], None)?;
            Quick::Done(bounds.finish(&select, vec![part], None)?.0)
        }
        other => other,
    })
}

/// The same for a query of one table whose parameters are filled in.
async fn look_quickly(
    db: &Database,
    select: Select,
    bounds: Bounds,
    own: &OwnRows,
) -> Result<Quick, SqlError> {
    let Relation::Table(table) = &select.tables[0] else {
        unreachable!("it was one before");
    };
    let table = &table.clone();
    let as_of = own.as_of.as_deref().map(Pin::time);
    // The general way says why it can't be read.
    if as_of.is_some_and(|at| own.catalog(db).is_later(table, at)) {
        return Ok(Quick::NotTried);
    }
    if key_cells(table, select.filter.as_ref()) > MAX_QUICK_CELLS {
        return Ok(Quick::HasManyKeys);
    }
    if in_order::is_worth_it(&select, bounds.offset) {
        return Ok(Quick::NotTried);
    }
    let count = db.ledger.shard_count();
    let select = Arc::new(select);
    let mut places = Places::find(table, &select, bounds.needed(), None, None, own, count)?;
    if as_of.is_some() {
        places.note_looks(table, own);
    }
    let read_at = as_of.map_or(ReadAt::Latest, ReadAt::AsOf);
    let mut scans = places.scans(&select, bounds.needed(), read_at, None, false);
    let mut parts = vec![places.own_part];
    if !scans.is_empty() {
        let too_much = match as_of {
            Some(_) => Quick::NotTried,
            None => Quick::NeedsPause,
        };
        let place = large::place_of(table, &scans);
        if place.is_some_and(|place| db.large_places.has(place)) {
            return Ok(too_much);
        }
        let mut look = db.ledger.look(&scans);
        for _ in 0..MAX_LOOKS {
            if !matches!(look, Err(CantLook::Now)) {
                break;
            }
            yield_now().await;
            look = db.ledger.look(&scans);
        }
        let found = match look {
            Ok(found) => found,
            Err(_) if scans.len() > 1 => return Ok(Quick::NotTried),
            Err(_) => {
                let (shard, scan) = scans.remove(0);
                let part = interrupt::or_interrupted(ask_and_look(db, shard, scan)).await?;
                let part = part.map_err(read_error)?;
                part.map(|part| vec![part])
            }
        };
        match found {
            Err(e) if e.code == code::SERIALIZATION => {
                if let Some(place) = place {
                    db.large_places.set(place, true);
                }
                return Ok(too_much);
            }
            found => parts.extend(found?),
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
        block_in_place(|| bounds.finish(&select, parts, None))
    } else {
        bounds.finish(&select, parts, None)
    };
    rows.map(|(rows, _)| Quick::Done(rows))
}

/// How long to wait for a busy shard before looking at it again.
const LOOK_AGAIN: Duration = Duration::from_millis(1);

/// Asks a shard that is busy, and looks at it now and then until it answers. With a large change, it only gets to its messages
/// after all steps of that, but between them everybody can look at it.
async fn ask_and_look(
    db: &Database,
    shard: ShardId,
    scan: Arc<Scan>,
) -> Result<Result<PartResult, SqlError>, Error> {
    // Programs that use the library without a server may have no timer.
    if tokio::runtime::Handle::try_current().is_err() {
        return db.ledger.ask(shard, scan).await;
    }
    let scans = [(shard, scan.clone())];
    let mut answer = pin!(db.ledger.ask(shard, scan));
    loop {
        let Some(looker) = db.ledger.wait_to_look(shard) else {
            return answer.await;
        };
        tokio::select! {
            biased;
            answer = &mut answer => return answer,
            () = looker.is_free() => {}
            () = tokio::time::sleep(LOOK_AGAIN) => {}
        }
        match db.ledger.look(&scans) {
            Ok(parts) => return Ok(parts.map(|mut parts| parts.remove(0))),
            Err(CantLook::Now) => {}
            Err(CantLook::Ever) => return answer.await,
        }
    }
}

/// The same for a statement of a transaction, which can have a time that it reads everything as of.
fn try_readings_of<T>(
    as_of: Option<&Pin>,
    (db, own): (&Database, &OwnRows),
    first: Kind,
    read: impl Fn(Reading) -> Result<T, SqlError>,
) -> Result<T, SqlError> {
    let Some(pin) = as_of else {
        return try_readings((db, own), first, read);
    };
    read(Reading::AsOf(pin.time())).map_err(|e| {
        // The shards have forgotten what was there. A later time would be another one.
        if (&e.code, &e.message) != (&too_old().code, &too_old().message) {
            return e;
        }
        let message = "too much has changed since the transaction began to read";
        SqlError::new(code::SERIALIZATION, message).hint("Run the transaction again.")
    })
}

fn try_readings<T>(
    (db, own): (&Database, &OwnRows),
    first: Kind,
    read: impl Fn(Reading) -> Result<T, SqlError>,
) -> Result<T, SqlError> {
    // A shard remembers what was replaced in the last seconds, so this rarely takes many tries.
    let mut tries = vec![first, Kind::AsOfOneTime, Kind::AsOfOneTime];
    tries.extend([Kind::Whole; 7]);
    let mut result = Err(too_old());
    // What a subquery has done with locks in one try doesn't count if there is another.
    let locks = own.numbers.as_ref().map(|numbers| &numbers.locks);
    let locks = locks.map(|locks| (locks, locks.mark()));
    for (index, kind) in tries.into_iter().enumerate() {
        if let Some((locks, mark)) = locks
            && index > 0
        {
            locks.go_back(mark);
        }
        result = Reading::new(db, kind).and_then(&read);
        if !matches!(&result, Err(e) if e.code == code::SERIALIZATION) {
            break;
        }
    }
    result
}

/// Finds the rows with these keys, and returns all their columns and then the posting time, or null if the
/// transaction has written the row. A key has the values of the columns in [`Table::key`].
///
/// Each row is as it is now on its shard, but they may not fit together. The commit has to check each of them anyway. So
/// this only asks the shards that can have them. But with `REPEATABLE READ`, it finds them as they were.
pub(super) fn rows_with_keys(
    db: &Database,
    table: &Arc<Table>,
    keys: Vec<Vec<Value>>,
    own: &OwnRows,
) -> Result<Vec<Vec<Value>>, SqlError> {
    find_rows(db, table, keys, own, own.as_of.as_deref())
}

/// The same as they are now in any case.
pub(super) fn present_rows_with_keys(
    db: &Database,
    table: &Arc<Table>,
    keys: Vec<Vec<Value>>,
    own: &OwnRows,
) -> Result<Vec<Vec<Value>>, SqlError> {
    find_rows(db, table, keys, own, None)
}

fn find_rows(
    db: &Database,
    table: &Arc<Table>,
    keys: Vec<Vec<Value>>,
    own: &OwnRows,
    as_of: Option<&Pin>,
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
        let rows = try_readings_of(as_of, (db, own), Kind::Each, |reading| {
            let parts = fetch(db, &select, None, Some(&lookup), None, own, reading)?;
            merge(&select, parts, None)
        });
        found.extend(rows?);
    }
    Ok(found)
}

/// Reads some columns of the next rows on a shard, in the order of their keys, beginning with `start`. Leaves out rows
/// that `index` has no entry for, whose columns must come first. After the columns comes the posting time.
///
/// If there are fewer than `count`, these were the last.
pub(super) fn next_rows(
    db: &Database,
    table: &Arc<Table>,
    (shard, start): (ShardId, Vec<u8>),
    (columns, index): (&[usize], &TableIndex),
    count: usize,
) -> Result<Vec<Vec<Value>>, SqlError> {
    let columns = columns.iter().copied().chain([table.columns.len()]);
    let output: Vec<_> = columns.map(Expr::Column).collect();
    let is_set = |e: &Expr| Expr::Not(Box::new(Expr::IsNull(Box::new(e.clone()))));
    let filter = output[..index.columns.len()].iter().map(is_set);
    let filter = filter.chain(index.only.map(Expr::Column));
    let filter = filter.reduce(|a, b| Expr::And(Box::new(a), Box::new(b)));
    let select = Select {
        filter,
        ..Select::simple(table, output)
    };
    let select = Arc::new(select);
    let scan = Scan {
        select: select.clone(),
        accesses: vec![Access::Rows {
            place: None,
            range: RowRange { start, end: None },
        }],
        needed: Some(count),
        at: ReadAt::AsOf(db.ledger.time_to_read().map_err(read_error)?),
        is_limited: false,
        memory: None,
        direction: Some(Direction::Ascending),
        hidden: HashSet::new(),
        is_whole: false,
        needs_index: false,
        first_of_each: None,
        interrupt: Interrupt::current(),
    };
    let parts = db.ledger.ask_each(vec![(shard, Arc::new(scan))]);
    let parts = parts.map_err(read_error)?;
    merge(&select, parts.into_iter().collect::<Result<_, _>>()?, None)
}

/// Whether more than one row has these values in these columns now.
pub(super) fn is_there_twice(
    db: &Database,
    table: &Arc<Table>,
    index: &TableIndex,
    values: &[Value],
) -> Result<bool, SqlError> {
    let mut select = Select::simple(table, vec![Expr::Const(Value::Bool(true))]);
    select.filter = has_entry(index, values);
    select.limit = Some(Expr::Const(Value::Int(2)));
    let rows = run(db, &select, &[], &Value::Null, &OwnRows::default())?;
    Ok(rows.len() == 2)
}

/// The condition that a row has an entry with these values in an index.
pub(super) fn has_entry(index: &TableIndex, values: &[Value]) -> Option<Expr> {
    let equal = has_values(&index.columns, values);
    let conditions = equal.into_iter().chain(index.only.map(Expr::Column));
    conditions.reduce(|a, b| Expr::And(Box::new(a), Box::new(b)))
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
            sets: Vec::new(),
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
    let rows = try_readings((db, own), Kind::AsOfOneTime, |reading| {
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

/// How to try a SELECT.
#[derive(Clone, Copy)]
enum Kind {
    Now,
    Each,
    AsOfOneTime,
    Whole,
}

/// How a SELECT reads the shards. Everything in it is read in the same way.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Reading {
    /// One shard doesn't need a time if it is quick.
    Now,
    /// The same for all of them, if their rows don't have to fit together.
    Each,
    /// So that it can pause.
    AsOf(Time),
    /// The same without a pause, for rows that change faster than it can read them.
    Whole(Time),
}

impl Reading {
    fn new(db: &Database, kind: Kind) -> Result<Self, SqlError> {
        let snapshot = || db.ledger.time_to_read().map_err(read_error);
        Ok(match kind {
            Kind::Now => Self::Now,
            Kind::Each => Self::Each,
            Kind::AsOfOneTime => Self::AsOf(snapshot()?),
            Kind::Whole => Self::Whole(snapshot()?),
        })
    }

    /// The same for several things that have to be read at one time.
    pub fn at_one_time(self, db: &Database) -> Result<Self, SqlError> {
        match self {
            Self::Now | Self::Each => Self::new(db, Kind::AsOfOneTime),
            _ => Ok(self),
        }
    }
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

/// What comes out of a query.
#[derive(Default)]
pub(super) struct Output {
    pub rows: Vec<Vec<Value>>,
    /// That of the rows, if it counts.
    pub memory: Option<Reserved>,
    pub answers: Answers,
}

/// Runs a SELECT whose parameters are filled in, up to `most` rows. With `memory`, its result counts there.
fn run_filled(
    db: &Database,
    mut select: Select,
    most: Option<usize>,
    memory: Option<&Meter>,
    own: &OwnRows,
    mut reading: Reading,
) -> Result<Output, SqlError> {
    let mut answers = Answers::default();
    if !select.with.is_empty() {
        reading = reading.at_one_time(db)?;
        run_with(db, &mut select, own, reading)?;
    }
    if !select.subqueries.is_empty() {
        reading = reading.at_one_time(db)?;
        answers = answer_alone(db, &mut select, own, reading)?;
    }
    // Shards on other nodes would have to send all rows, and can tell what is in them without that.
    if !select.subqueries.is_empty()
        && db.ledger.places().are_all_here()
        && let Some(joined) = partners::joined(&select)
    {
        let output = run_filled(db, joined, most, memory, own, reading);
        // What the result depends on isn't only the rows that the statement itself has found.
        own.keep_looked_at();
        match output {
            Ok(output) => return Ok(Output { answers, ..output }),
            // One row after another can need less, and doesn't look at values that don't matter.
            Err(e)
                if is_of_values(&e)
                    || [code::OUT_OF_MEMORY, code::TOO_LARGE].contains(&&*e.code) => {}
            Err(e) => return Err(e),
        }
    }
    let Some(mut bounds) = Bounds::of(db, &mut select)? else {
        return Ok(Output {
            answers,
            ..Output::default()
        });
    };
    bounds.need_at_most(most);
    if !select.subqueries.is_empty() {
        let (rows, memory) = dependent::run(db, select, bounds, memory, own, reading)?;
        return Ok(Output {
            rows,
            memory,
            answers,
        });
    }
    let needed = bounds.needed();
    if let Some(ends) = ends::of(&select) {
        let part = ends::run(db, &mut select, ends, memory, own, reading)?;
        let (rows, memory) = bounds.finish(&select, vec![part], memory)?;
        return Ok(Output {
            rows,
            memory,
            answers,
        });
    }

    let parts = match select.joined.take() {
        Some(joined) if select.tables.len() > 1 => {
            join::run(db, &mut select, joined, needed, own, reading)?
        }
        _ if select.tables.is_empty() => {
            let reserved = memory.map(|m| m.reserve(0)).transpose()?;
            let mut part = Part::new(&select, needed, reserved);
            part.add(&no_columns)?;
            vec![part.finish()]
        }
        _ => {
            let shared = Arc::new(select);
            let offset = &mut bounds.offset;
            let parts = fetch_after(db, &shared, needed, offset, None, memory, own, reading)?;
            select = Arc::unwrap_or_clone(shared);
            parts
        }
    };
    let count = parts.iter().map(PartResult::len).sum::<usize>();
    let finish = || bounds.finish(&select, parts, memory);
    let (rows, memory) = match count > MAX_QUICK_ROWS {
        true => block_in_place(finish),
        false => finish(),
    }?;
    Ok(Output {
        rows,
        memory,
        answers,
    })
}

/// The table as all shards know it, or `None` if it is new, was dropped, or has another definition by now.
///
/// In the last case, the query was planned for the old one, and only its version makes the shards refuse that. A view that has
/// changed shows in nothing else. A transaction can read by an older definition on purpose, see [`Table::newer`].
///
/// Nor does it work if somebody has added a column, except with `is_alone`: the columns of the tables after this one, and the
/// posting time, would then be somewhere else than in the plan.
///
/// It doesn't have the indexes that the transaction makes itself. The shards don't have them either, and there somebody
/// else's index can have the same number.
fn with_newest_indexes(
    catalog: &Catalog,
    table: &Table,
    is_alone: impl FnOnce() -> bool,
) -> Option<Arc<Table>> {
    // Somebody else can have made another table with the name and the number of a new one.
    let newest = catalog.newest(table).filter(|_| !table.is_new)?;
    // It is older if the transaction itself alters the table.
    let is_known = newest.version <= table.version || table.newer == Some(newest.version);
    let columns = newest.columns.len() + usize::from(table.shows_time);
    let fits = match columns.cmp(&table.columns.len()) {
        // The transaction itself is just adding one.
        Ordering::Less => false,
        Ordering::Equal => true,
        Ordering::Greater => is_alone(),
    };
    if !is_known || !fits {
        return None;
    }
    Some(match table.shows_time {
        true => Arc::new(newest.with_time()),
        false => newest.clone(),
    })
}

/// How many rows a SELECT leaves out, and how many it returns at most. These can't depend on subqueries.
pub(super) fn bounds_of(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<(usize, Option<usize>), SqlError> {
    let mut only = Select {
        limit: select.limit.clone(),
        offset: select.offset.clone(),
        ..Select::of_columns(Vec::new())
    };
    only.fill(params, now, &|function| know(db, Some(own), function));
    let bounds = Bounds::of(db, &mut only)?;
    Ok(bounds.map_or((0, Some(0)), |bounds| (bounds.offset, bounds.limit)))
}

/// Whether nothing comes after the columns of the table, not even its posting time.
fn reads_one_table(select: &Select) -> bool {
    let [Relation::Table(table)] = &select.tables[..] else {
        return false;
    };
    let mut read = select.of_rows().into_iter().flat_map(Expr::columns);
    !table.shows_time
        && select.subqueries.is_empty()
        && read.all(|index| index < table.columns.len())
}

/// Which rows of the result a SELECT returns.
struct Bounds {
    offset: usize,
    limit: Option<usize>,
}

impl Bounds {
    /// Returns `None` if the SELECT returns no rows at all. Also makes it use the newest indexes.
    fn of(db: &Database, select: &mut Select) -> Result<Option<Self>, SqlError> {
        // A prepared statement can be older than an index.
        let catalog = db.catalog();
        for index in 0..select.tables.len() {
            if let Relation::Table(table) = &select.tables[index]
                && let Some(newest) =
                    with_newest_indexes(&catalog, table, || reads_one_table(select))
            {
                select.tables[index] = Relation::Table(newest);
            }
        }
        let value = |e: &Option<Expr>| match e {
            None => Ok(Value::Null),
            Some(e) => e.eval(&no_columns),
        };
        let offset = Self::offset(value(&select.offset)?)?;
        let limit = Self::limit(value(&select.limit)?)?;
        Ok((limit != Some(0)).then_some(Self { offset, limit }))
    }

    /// Null is the same as no OFFSET.
    fn offset(value: Value) -> Result<usize, SqlError> {
        Ok(Self::number(value, "OFFSET", "2201X")?.unwrap_or(0))
    }

    /// Null is the same as no LIMIT.
    fn limit(value: Value) -> Result<Option<usize>, SqlError> {
        Self::number(value, "LIMIT", code::INVALID_LIMIT)
    }

    fn number(value: Value, what: &str, code: &'static str) -> Result<Option<usize>, SqlError> {
        match value {
            Value::Null => Ok(None),
            Value::Int(n) => match usize::try_from(n) {
                Ok(n) => Ok(Some(n)),
                Err(_) => Err(SqlError::new(code, format!("{what} must not be negative"))),
            },
            other => unreachable!("{other:?} is not a number"),
        }
    }

    fn need_at_most(&mut self, most: Option<usize>) {
        if let Some(most) = most {
            self.limit = Some(self.limit.map_or(most, |limit| limit.min(most)));
        }
    }

    /// No more rows than these are needed from any shard.
    fn needed(&self) -> Option<usize> {
        self.limit.map(|n| n.saturating_add(self.offset))
    }

    fn finish(
        &self,
        select: &Select,
        parts: Vec<PartResult>,
        meter: Option<&Meter>,
    ) -> Result<(Vec<Vec<Value>>, Option<Reserved>), SqlError> {
        let (mut rows, memory) = merge_counted(select, parts, self.needed(), meter)?;
        rows.drain(..self.offset.min(rows.len()));
        if let Some(limit) = self.limit {
            rows.truncate(limit);
        }
        Ok((rows, memory))
    }
}

/// Runs a SELECT from one table on the shards that have its rows, and returns their parts.
///
/// With `memory`, the rows count there, as for a join.
pub(super) fn fetch(
    db: &Database,
    select: &Arc<Select>,
    needed: Option<usize>,
    lookup: Option<&Lookup>,
    memory: Option<&Meter>,
    own: &OwnRows,
    reading: Reading,
) -> Result<Vec<PartResult>, SqlError> {
    fetch_after(db, select, needed, &mut 0, lookup, memory, own, reading)
}

/// The same without the first `offset` rows, which are among those `needed`. Afterwards, `offset` is the number of those
/// that are still in the result.
#[expect(clippy::too_many_arguments)]
fn fetch_after(
    db: &Database,
    select: &Arc<Select>,
    needed: Option<usize>,
    offset: &mut usize,
    lookup: Option<&Lookup>,
    memory: Option<&Meter>,
    own: &OwnRows,
    mut reading: Reading,
) -> Result<Vec<PartResult>, SqlError> {
    // A check of a foreign key looks at the present rows, also in such a table.
    if let (Some(pin), Relation::Table(table)) = (&own.as_of, &select.tables[0])
        && reading == Reading::AsOf(pin.time())
        && own.catalog(db).is_later(table, pin.time())
    {
        let message = format!(
            "the table \"{}\" was made or emptied after the transaction began to read",
            table.name
        );
        return Err(SqlError::new(code::SERIALIZATION, message).hint("Run the transaction again."));
    }
    let rewritten = match &select.tables[0] {
        Relation::Table(table) if table.computed().next().is_some() => {
            let mut select = Select::clone(select);
            select.use_computed();
            Some(Arc::new(select))
        }
        _ => None,
    };
    let select = rewritten.as_ref().unwrap_or(select);
    let table = match &select.tables[0] {
        Relation::Table(_) if select.must_run_here(db) => {
            return fetch_for_names(db, select, needed, lookup, memory, own, reading);
        }
        Relation::Table(table) => table,
        Relation::Schema(table) => {
            let reserved = memory.map(|m| m.reserve(0)).transpose()?;
            let mut part = Part::new(&**select, needed, reserved);
            let rows = match &own.numbers {
                Some(numbers) if table.name == "pg_settings" => numbers.settings_rows(table),
                Some(numbers) if table.name == "pg_stat_activity" => {
                    table.activity_rows(db, &numbers.actor(), &own.catalog(db).users)
                }
                _ if table.name == "pg_locks" => table.lock_rows(db),
                _ => system(db, Some(own))?.rows(table),
            };
            for row in rows {
                if part.add(&&row[..])?.is_full() {
                    break;
                }
            }
            return Ok(vec![part.finish()]);
        }
        Relation::Query(query) => {
            let mut inner = query.select.clone();
            inner.add_conditions(select.filter.as_ref());
            if let Some(lookup) = lookup {
                for (index, column) in lookup.columns.iter().enumerate() {
                    if let Some(origin) = query.select.origin(*column) {
                        let values = lookup.keys.iter().map(|key| key[index].clone());
                        let set = Arc::new(values.collect());
                        inner.add_condition(Expr::InSet(Expr::Column(origin).into(), set));
                    }
                }
            }
            // All of its rows are here at once, so they count although the rows of a table don't.
            let output = run_filled(db, inner, None, Some(&db.join_memory), own, reading)?;
            let reserved = memory.map(|m| m.reserve(0)).transpose()?;
            let mut part = Part::new(&**select, needed, reserved);
            for row in output.rows {
                if part.add(&&row[..])?.is_full() {
                    break;
                }
            }
            return Ok(vec![part.finish()]);
        }
        Relation::With(reader) => {
            let kept = reader.rows.as_ref().expect("it runs before its readers");
            let reserved = memory.map(|m| m.reserve(0)).transpose()?;
            let mut part = Part::new(&**select, needed, reserved);
            for row in kept.rows.as_ref().map_err(SqlError::clone)? {
                if part.add(&&row[..])?.is_full() {
                    break;
                }
            }
            return Ok(vec![part.finish()]);
        }
        Relation::Operation(operation) => {
            // It can have the rows of a table many times.
            let reserved = memory.unwrap_or(&db.join_memory).reserve(0)?;
            let part = Part::new(&**select, needed, Some(reserved));
            return Ok(vec![operation::run(db, operation, part, own, reading)?]);
        }
        Relation::Windowed(windowed) => {
            let reserved = memory.unwrap_or(&db.join_memory).reserve(0)?;
            let part = Part::new(&**select, needed, Some(reserved));
            return Ok(vec![window::run(db, windowed, part, own, reading)?]);
        }
        Relation::Computed(computed) => {
            let reserved = memory.unwrap_or(&db.join_memory).reserve(0)?;
            let mut part = Part::new(&**select, needed, Some(reserved));
            computed::run(computed, &mut part)?;
            return Ok(vec![part.finish()]);
        }
    };

    let count = db.ledger.shard_count();
    let mut places = Places::find(table, select, needed, lookup, memory, own, count)?;
    if let Some(pin) = &own.as_of
        && reading == Reading::AsOf(pin.time())
    {
        places.note_looks(table, own);
    }
    if places.shards.is_empty() {
        return Ok(vec![places.own_part]);
    }
    let is_whole = matches!(reading, Reading::Whole(_));
    let mut scans = places.scans(select, needed, ReadAt::Latest, memory, is_whole);
    let has_own = places.own_part.len() > 0 || !places.hidden.is_empty();
    let mut has_skipped = false;
    if !is_whole && !has_own && in_order::is_worth_it(select, *offset) {
        let at = match reading {
            Reading::AsOf(at) => at,
            _ => db.ledger.time_to_read().map_err(read_error)?,
        };
        if let Some(skipped) = in_order::skip(db, select, &mut scans, *offset, at)? {
            *offset -= skipped;
            reading = Reading::AsOf(at);
            has_skipped = true;
        }
    }
    let read_at = match reading {
        Reading::Now | Reading::Each => {
            if let Ok(parts) = db.ledger.look(&scans) {
                let parts = parts?;
                learn_of_indexes(db, table, &parts);
                return Ok(std::iter::once(places.own_part).chain(parts).collect());
            }
            match scans.len() {
                // One shard is at one time anyway.
                1 => ReadAt::Latest,
                _ if reading == Reading::Each => ReadAt::Latest,
                _ => ReadAt::AsOf(db.ledger.time_to_read().map_err(read_error)?),
            }
        }
        Reading::AsOf(at) | Reading::Whole(at) => ReadAt::AsOf(at),
    };
    for (_, scan) in &mut scans {
        Arc::make_mut(scan).at = read_at;
    }
    if has_skipped && let Ok(Ok(parts)) = db.ledger.look(&scans) {
        // What is left is often only a page.
        learn_of_indexes(db, table, &parts);
        return Ok(std::iter::once(places.own_part).chain(parts).collect());
    }
    let place = large::place_of(table, &scans);
    let (parts, was_quick) = db.ledger.scan_each(scans).map_err(read_error)?;
    if was_quick && let Some(place) = place {
        db.large_places.set(place, false);
    }
    let parts = parts.into_iter().collect::<Result<Vec<_>, _>>()?;
    learn_of_indexes(db, table, &parts);
    Ok(std::iter::once(places.own_part).chain(parts).collect())
}

/// Does the same as [`fetch`] for a SELECT that looks something up in the system tables for each row. Other nodes don't
/// get what is known about these, so this reads the columns, and does the rest here.
fn fetch_for_names(
    db: &Database,
    select: &Select,
    needed: Option<usize>,
    lookup: Option<&Lookup>,
    memory: Option<&Meter>,
    own: &OwnRows,
    reading: Reading,
) -> Result<Vec<PartResult>, SqlError> {
    let mut rest = select.clone();
    let conditions = rest.filter.take().into_iter().flat_map(Expr::conditions);
    // One that can fail must not see a row that an earlier one leaves out, see `Select::add_conditions`.
    let (mut here, mut there) = (Vec::new(), Vec::new());
    for condition in conditions {
        match condition.looks_up() || !here.is_empty() && !condition.cannot_fail() {
            true => here.push(condition),
            false => there.push(condition),
        }
    }
    rest.filter = Expr::all(here);
    let of_rows = rest.of_rows();
    let columns: BTreeSet<_> = of_rows.into_iter().flat_map(Expr::columns).collect();
    let mut base = Select {
        tables: vec![rest.tables[0].clone()],
        filter: Expr::all(there),
        output: columns.iter().copied().map(Expr::Column).collect(),
        ..Select::nothing()
    };
    // If the shards can sort the rows and leave out none that are needed, only those of the result come here.
    let mut most = None;
    if rest.filter.is_none() && rest.grouping.is_none() && rest.distinct_on == 0 {
        let order = rest.order.iter().map(|o| {
            let by = match &o.by {
                SortKey::Output(index) => &rest.output[*index],
                SortKey::Expr(e) => e,
            };
            // Another one would be made here.
            let is_same = !by.looks_up() && !by.has(Expr::is_random);
            is_same.then(|| Order {
                by: SortKey::Expr(by.clone()),
                ..o.clone()
            })
        });
        if let Some(order) = order.collect() {
            base.order = order;
            most = needed;
        }
    }

    let meter = Some(memory.unwrap_or(&db.join_memory));
    let base = Arc::new(base);
    let parts = fetch(db, &base, most, lookup, meter, own, reading)?;
    let (rows, _memory) = merge_counted(&base, parts, most, meter)?;
    let places: HashMap<_, _> = columns.into_iter().zip(0..).collect();
    let reserved = memory.map(|m| m.reserve(0)).transpose()?;
    let mut part = Part::new(&rest, needed, reserved);
    for row in rows {
        if part.add(&|i| row[places[&i]].clone())?.is_full() {
            break;
        }
    }
    Ok(vec![part.finish()])
}

/// Makes sure that the next query can use an index that this one couldn't. This only blocks the thread if
/// another node has made or dropped an index.
fn learn_of_indexes(db: &Database, table: &Table, parts: &[PartResult]) {
    if parts.iter().any(|part| part.lacks_index) {
        // Another node can have dropped the index.
        if db.has_other_nodes() {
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
    if db.has_other_nodes() && parts.iter().any(|part| part.has_new_index) && is_newest() {
        // The answer is right without the index, also if the shard with the tables is away.
        let _ = db.reload_catalog();
    }
}

/// Where the rows of a SELECT from one table are.
struct Places {
    /// See [`Scan::direction`].
    direction: Option<Direction>,
    /// See [`Scan::first_of_each`].
    first_of_each: Option<(usize, Direction)>,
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
        let mut has_all_own = false;
        let mut in_index = HashSet::new();
        let Choice {
            accesses,
            direction,
            first_of_each,
            ..
        } = choose_places(table, select, needed, lookup);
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
            if table.is_new {
                continue;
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
            first_of_each,
            own_part: own_part.finish(),
            shards,
            hidden,
        })
    }

    /// With `SERIALIZABLE`, the commit will check that all of this is still the same.
    fn note_looks(&self, table: &Table, own: &OwnRows) {
        let Some(looks) = &own.looks else {
            return;
        };
        for (shard, accesses) in &self.shards {
            let accesses = accesses.iter();
            looks.add(*shard, accesses.map(|access| access.look(table.number)));
        }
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
        let interrupt = Interrupt::current();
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
                needs_index: false,
                first_of_each: self.first_of_each,
                interrupt: interrupt.clone(),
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
    pub fn simple(table: &Arc<Table>, output: Vec<Expr>) -> Self {
        Self {
            tables: vec![Relation::Table(table.clone())],
            output,
            ..Self::nothing()
        }
    }

    /// Without tables and output, for others to begin with.
    pub(super) fn nothing() -> Self {
        Self {
            with: Vec::new(),
            tables: Vec::new(),
            joined: None,
            filter: None,
            grouping: None,
            having: None,
            output: Vec::new(),
            columns: Vec::new(),
            order: Vec::new(),
            distinct_on: 0,
            limit: None,
            offset: None,
            subqueries: Vec::new(),
            first_of_each: None,
        }
    }

    /// The expressions that see the rows in FROM, for a query without subqueries. With a grouping, the others see the
    /// groups.
    fn of_rows(&self) -> Vec<&Expr> {
        let mut found: Vec<_> = self.filter.iter().collect();
        match &self.grouping {
            Some(grouping) => {
                found.extend(&grouping.keys);
                found.extend(grouping.aggregates.iter().flat_map(Aggregate::all_exprs));
            }
            None => found.extend(self.of_result()),
        }
        found
    }

    /// Those that see the rows in FROM, or the groups if there are any.
    fn of_result(&self) -> impl Iterator<Item = &Expr> {
        let order = self.order.iter().filter_map(|o| match &o.by {
            SortKey::Output(_) => None,
            SortKey::Expr(e) => Some(e),
        });
        self.output.iter().chain(&self.having).chain(order)
    }

    /// Whether the shards can't do it. Those of other nodes don't get what is known about all tables. And whoever takes
    /// a number from a sequence can have to wait for a commit, which a shard can't do while it reads.
    fn must_run_here(&self, db: &Database) -> bool {
        let is_for_here = |e: &Expr| match db.has_other_nodes() {
            true => e.looks_up(),
            false => e.uses_session(),
        };
        self.of_rows().into_iter().any(is_for_here) || self.of_result().any(is_for_here)
    }

    /// Puts in the parameters and the time of the statement, also in the queries within.
    fn fill(&mut self, params: &[Value], now: &Value, know: &dyn Fn(CatalogFunction) -> Known) {
        // The tables are looked up once for all.
        let known = OnceCell::new();
        let know = |function: CatalogFunction| match function.needs_tables() {
            false => know(function),
            true => known.get_or_init(|| know(function)).clone(),
        };
        self.visit(|e| e.fill_with(params, now, Some(&know)));
        self.visit_inner(|select| select.fill(params, now, &know));
    }
}

/// What a function needs to know, see [`Known`].
pub(super) fn know(db: &Database, own: Option<&OwnRows>, function: CatalogFunction) -> Known {
    if function.needs_tables() {
        return Known::System(system(db, own));
    }
    if function.is_user() {
        let numbers = own.and_then(|own| own.numbers.as_ref());
        let name = numbers.map(|numbers| match function {
            CatalogFunction::SessionUser => numbers.session_user(),
            _ => numbers.actor().name.as_str().into(),
        });
        return name.map_or(Known::Nothing, Known::User);
    }
    match own.and_then(|own| own.numbers.clone()) {
        Some(numbers) => {
            let catalog = own.map_or_else(|| db.catalog(), |own| own.catalog(db));
            Known::Numbers(numbers, catalog)
        }
        None => Known::Nothing,
    }
}

/// What a transaction sees in the system tables, also of what other nodes did before now.
pub(super) fn system(db: &Database, own: Option<&OwnRows>) -> Result<Arc<System>, SqlError> {
    if db.has_other_nodes() {
        block_in_place(|| db.reload_catalog()).map_err(read_error)?;
    }
    let catalog = own.map_or_else(|| db.catalog(), |own| own.catalog(db));
    if let Some(own) = own {
        own.shows(&catalog);
    }
    Ok(catalog.system().clone())
}

#[cfg(test)]
mod tests;
