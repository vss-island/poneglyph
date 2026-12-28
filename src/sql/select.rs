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
#[cfg(test)]
use super::catalog::{Catalog, Column};
use super::catalog::{Table, TableId, decode_row};
use super::change::OwnRows;
use super::error::{SqlError, code};
use super::expr::{CompareOp, Expr, Row, add, divide};
use super::memory::{Meter, Reserved, size_of_values};
use super::plan::{Order, Select, SortKey, Source};
use super::value::{Type, Value, check_numeric, integer, out_of_range};
use super::{Database, join, read_error};
use crate::pace::Pace;
use crate::question::{Answer, Question};
use crate::shard::Scope;
use crate::state::{Row as StoredRow, State};
use crate::store::Direction;
use crate::types::{AccountBalance, AccountId, PostedTransfer, RowKey, ShardId, TransferId};

/// Where the rows that can match are.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum Access {
    Account(AccountId),
    Transfer(TransferId),
    /// The transfers with an account on one side, from one time to another, both included. All of
    /// them are on the account's shard.
    TransfersOf {
        account: AccountId,
        is_debit: bool,
        first: u64,
        last: u64,
    },
    Row(RowKey),
    Everything,
}

impl Access {
    /// The only shard with these rows, or `None` if they are on all.
    fn shard(&self, count: u16) -> Option<ShardId> {
        Some(match self {
            Self::Account(id) | Self::TransfersOf { account: id, .. } => id.shard(count),
            Self::Transfer(id) => id.shard(count),
            Self::Row(key) => key.shard(count),
            Self::Everything => return None,
        })
    }

    /// Whether it can be more than one row.
    fn is_large(&self) -> bool {
        matches!(self, Self::TransfersOf { .. } | Self::Everything)
    }
}

/// Asks only for rows whose `columns` have the values of one of the `keys`. Others can come too.
pub(super) struct Lookup {
    pub columns: Vec<usize>,
    pub keys: Vec<Vec<Value>>,
    pub _memory: Reserved,
}

/// A shard's part of a SELECT.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Scan {
    /// From one table. The parameters are filled in.
    select: Arc<Select>,
    /// No row is in two of them.
    accesses: Vec<Access>,
    /// The number of rows that the whole result needs.
    needed: Option<usize>,
    /// Leaves out what was posted after this time.
    at: u64,
    /// Whether the result counts as memory of a join.
    is_limited: bool,
    /// Where it counts. A scan from another node has none, and is limited by itself.
    #[serde(skip)]
    memory: Option<Meter>,
    /// The keys of rows that the transaction has changed itself, so that these are out of date.
    hidden: HashSet<Arc<[u8]>>,
    /// Must not pause, however long it takes.
    is_whole: bool,
}

/// `now` is the time at which the transaction started. `own` has the rows that it has changed.
pub(crate) fn run(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<Vec<Vec<Value>>, SqlError> {
    // A shard remembers what was replaced in the last seconds, so this rarely takes many tries.
    let mut tries = vec![Reading::Now, Reading::AsOfOneTime, Reading::AsOfOneTime];
    tries.extend([Reading::Whole; 7]);
    let mut result = Err(too_old());
    for reading in tries {
        result = run_once(db, select, params, now, own, reading);
        if !matches!(&result, Err(e) if e.code == code::SERIALIZATION) {
            break;
        }
    }
    result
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
    join: Option<(u64, &Meter)>,
    own: &OwnRows,
    reading: Reading,
) -> Result<Vec<PartResult>, SqlError> {
    let (at, memory) = join.unzip();
    let Source { table, at: past } = &select.tables[0];
    if matches!(table.id, TableId::SchemaTables | TableId::SchemaColumns) {
        let reserved = memory.map(|m| m.reserve(0)).transpose()?;
        let mut part = Part::new(&**select, needed, reserved);
        if db.has_other_nodes {
            db.reload_catalog().map_err(read_error)?;
        }
        for row in db.catalog().schema_rows(table.id) {
            if part.add(&|i| row[i].clone())?.is_full() {
                break;
            }
        }
        return Ok(vec![part.finish()]);
    }

    let past = past.as_ref().map(|e| e.eval(&no_columns)).transpose()?;
    let count = db.ledger.shard_count();
    let reserved = memory.map(|m| m.reserve(0)).transpose()?;
    let mut own_part = Part::new(&**select, needed, reserved);
    let mut shards = BTreeMap::<ShardId, Vec<Access>>::new();
    let mut hidden = HashMap::<ShardId, HashSet<Arc<[u8]>>>::new();
    for access in choose_accesses(table, select.filter.as_ref(), lookup) {
        if let Access::Row(key) = &access
            && let Some(row) = own.get(key)
        {
            if let Some(value) = &row.value {
                own_part.add_stored(table, value, None)?;
            }
            continue;
        }
        if access == Access::Everything {
            for (key, row) in own.of(table) {
                let keys = hidden.entry(key.shard(count)).or_default();
                keys.insert(key.key.clone());
                if let Some(value) = &row.value {
                    own_part.add_stored(table, value, None)?;
                }
            }
        }
        match access.shard(count) {
            Some(shard) => shards.entry(shard).or_default().push(access),
            None => {
                shards = (0..count)
                    .map(|n| (ShardId(n), vec![access.clone()]))
                    .collect()
            }
        }
    }
    let own_part = own_part.finish();
    if shards.is_empty() {
        return Ok(vec![own_part]);
    }
    let now = || match at {
        Some(at) => Ok(at),
        None => db.ledger.snapshot().map_err(read_error),
    };
    let read_at = match past {
        // One shard is at one time anyway.
        None if shards.len() == 1 && at.is_none() && reading == Reading::Now => u64::MAX,
        None => now()?,
        Some(Value::Timestamptz(past)) => past_or_now(past, now)?,
        // Nothing was there at an unknown time.
        Some(_) => 0,
    };
    let questions = shards.into_iter().map(|(shard, accesses)| {
        let scan = Scan {
            select: select.clone(),
            accesses,
            needed,
            at: read_at,
            is_limited: memory.is_some(),
            memory: memory.cloned(),
            hidden: hidden.remove(&shard).unwrap_or_default(),
            is_whole: reading == Reading::Whole,
        };
        (shard, Question::Scan(Arc::new(scan)))
    });
    let answers = db.ledger.ask_each(questions).map_err(read_error)?;
    let parts = answers.into_iter().map(|answer| match answer {
        Answer::Scan(part) => part,
        _ => unreachable!("{answer:?} doesn't answer a scan"),
    });
    std::iter::once(Ok(own_part)).chain(parts).collect()
}

/// The last nanosecond that counts for `accounts_at(past)`, or now if that is in the future.
///
/// The answer for a past time must never change, so it is read at exactly that time. The rest of its
/// microsecond belongs to it, because times are shown without their last three digits.
fn past_or_now(
    past: i64,
    snapshot: impl FnOnce() -> Result<u64, SqlError>,
) -> Result<u64, SqlError> {
    let past = first_nano(past.saturating_add(1)).saturating_sub(1);
    let is_past = |now: u64| past <= now.saturating_add(1_000);
    if is_past(crate::actor::now()) {
        return Ok(past);
    }
    // The clock of any shard can be ahead of this machine's, and a client may have seen its times.
    let now = snapshot()?;
    Ok(if is_past(now) { past } else { now })
}

fn no_columns(_: usize) -> Value {
    unreachable!("there is no table")
}

impl Select {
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
            .chain(self.tables.iter_mut().filter_map(|t| t.at.as_mut()))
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

/// Finds the smallest places to look, from conditions such as `id = …` and from what a join looks
/// up. The conditions are still checked for every row, so this only has to include all rows that
/// can match.
fn choose_accesses(table: &Table, filter: Option<&Expr>, lookup: Option<&Lookup>) -> Vec<Access> {
    let mut known = Known::new(table, filter);
    let own = known.access(table);
    let lookup = lookup.filter(|_| own.is_large());
    let Some(Lookup { columns, keys, .. }) = lookup else {
        return vec![own];
    };
    let mut accesses = Vec::new();
    let mut seen = HashSet::new();
    for key in keys {
        for (column, value) in columns.iter().zip(key) {
            known.values[*column] = Some(value.clone());
        }
        let access = known.access(table);
        if access == Access::Everything {
            return vec![own];
        }
        if seen.insert(access.clone()) {
            accesses.push(access);
        }
    }
    accesses
}

/// How many rows of a table a query has to read, as far as one can tell without looking. Lower is
/// better.
pub(super) fn cost(table: &Table, filter: Option<&Expr>) -> usize {
    let access = Known::new(table, filter).access(table);
    let is_long = table.id == TableId::Transfers;
    match (access, filter) {
        (Access::Account(_) | Access::Transfer(_) | Access::Row(_), _) => 0,
        (Access::TransfersOf { .. }, _) => 1,
        (Access::Everything, Some(_)) => 2 + usize::from(is_long),
        (Access::Everything, None) => 4 + usize::from(is_long),
    }
}

/// Whether rows can be found by the values of these columns, and those that the filter gives.
pub(super) fn can_look_up(table: &Table, filter: Option<&Expr>, columns: &[usize]) -> bool {
    let has = |name| table.column(name).is_some_and(|c| columns.contains(&c));
    match table.id {
        TableId::Accounts | TableId::AccountsAt => has("id"),
        TableId::Transfers => has("id") || has("debit_account") || has("credit_account"),
        TableId::User(_) => {
            let known = Known::new(table, filter);
            let mut key = table.key.iter();
            key.all(|i| columns.contains(i) || known.values[*i].is_some())
        }
        TableId::SchemaTables | TableId::SchemaColumns => false,
    }
}

/// What a filter says about the columns of all rows that can match.
struct Known {
    values: Vec<Option<Value>>,
    /// The range of `posted_at`.
    first: u64,
    last: u64,
}

impl Known {
    fn new(table: &Table, filter: Option<&Expr>) -> Self {
        let mut known = Self {
            values: vec![None; table.columns.len()],
            first: 0,
            last: u64::MAX,
        };
        let mut conditions: Vec<&Expr> = filter.into_iter().collect();
        while let Some(condition) = conditions.pop() {
            match condition {
                Expr::And(a, b) => conditions.extend([&**a, &**b]),
                Expr::Compare(op, a, b) => {
                    known.compare(table, a, *op, b);
                    known.compare(table, b, op.swapped(), a);
                }
                Expr::Between(value, low, high) => {
                    known.compare(table, value, CompareOp::GreaterOrEqual, low);
                    known.compare(table, value, CompareOp::LessOrEqual, high);
                }
                _ => {}
            }
        }
        known
    }

    fn compare(&mut self, table: &Table, column: &Expr, op: CompareOp, value: &Expr) {
        let Expr::Column(index) = *column else {
            return;
        };
        let Some(Ok(value)) = value.constant() else {
            return;
        };
        if let (TableId::Transfers, Value::Timestamptz(at)) = (table.id, &value) {
            let (from, to) = nanos_that_match(op, *at);
            (self.first, self.last) = (self.first.max(from), self.last.min(to));
        }
        if op == CompareOp::Equal && !value.is_null() {
            self.values[index] = Some(value);
        }
    }

    fn access(&self, table: &Table) -> Access {
        let id = |column: &str| match &self.values[table.column(column)?] {
            Some(Value::Uuid(id)) => Some(*id),
            _ => None,
        };
        let found = match table.id {
            TableId::Accounts | TableId::AccountsAt => {
                id("id").map(|id| Access::Account(id.into()))
            }
            TableId::Transfers => {
                let of = |column, is_debit| {
                    id(column).map(|id| Access::TransfersOf {
                        account: id.into(),
                        is_debit,
                        first: self.first,
                        last: self.last,
                    })
                };
                id("id")
                    .map(|id| Access::Transfer(id.into()))
                    .or_else(|| of("debit_account", true))
                    .or_else(|| of("credit_account", false))
            }
            TableId::User(number) => {
                let complete = table.key.iter().all(|i| self.values[*i].is_some());
                complete.then(|| {
                    let values = self.values.iter().map(|v| v.clone().unwrap_or(Value::Null));
                    Access::Row(table.row_key(number, &values.collect::<Vec<_>>()))
                })
            }
            TableId::SchemaTables | TableId::SchemaColumns => None,
        };
        found.unwrap_or(Access::Everything)
    }
}

/// The first nanosecond of a microsecond. Nothing in a ledger is from before 1970.
fn first_nano(micros: i64) -> u64 {
    u64::try_from(micros).unwrap_or(0).saturating_mul(1_000)
}

/// The first and last time in nanoseconds that can match a comparison with `at`, which is in
/// microseconds. A column shows a time without its last three digits.
fn nanos_that_match(op: CompareOp, at: i64) -> (u64, u64) {
    let (first, after) = (first_nano(at), first_nano(at.saturating_add(1)));
    match op {
        CompareOp::Equal => (first, after),
        CompareOp::NotEqual => (0, u64::MAX),
        CompareOp::Less | CompareOp::LessOrEqual => (0, after),
        CompareOp::Greater | CompareOp::GreaterOrEqual => (first, u64::MAX),
    }
}

/// The direction in which a history has to be read so that its rows come in the right order, or
/// `None` if they have to be sorted.
fn history_direction(select: &Select) -> Option<Direction> {
    let ([order], None) = (&*select.order, &select.grouping) else {
        return None;
    };
    let by = match &order.by {
        SortKey::Expr(e) => e,
        SortKey::Output(index) => &select.output[*index],
    };
    let table = &select.tables.first()?.table;
    let is_time = matches!(by, Expr::Column(i) if Some(*i) == table.column("posted_at"));
    is_time.then_some(if order.descending {
        Direction::Descending
    } else {
        Direction::Ascending
    })
}

/// Scans for the simulation, which doesn't speak SQL. They return all columns.
#[cfg(test)]
impl Scan {
    fn all_columns(table: Arc<Table>, access: Access, at: u64) -> Self {
        let output = (0..table.columns.len()).map(Expr::Column);
        let select = Select {
            output: output.collect(),
            tables: vec![Source { table, at: None }],
            joined: None,
            filter: None,
            grouping: None,
            having: None,
            columns: Vec::new(),
            order: Vec::new(),
            limit: None,
            offset: None,
        };
        Self {
            select: Arc::new(select),
            accesses: vec![access],
            needed: None,
            at,
            is_limited: false,
            memory: None,
            hidden: HashSet::new(),
            is_whole: false,
        }
    }

    pub fn accounts(at: u64) -> Self {
        let catalog = Catalog::new([]);
        let table = catalog.table("accounts").unwrap();
        Self::all_columns(table.clone(), Access::Everything, at)
    }

    pub fn transfers(at: u64) -> Self {
        let catalog = Catalog::new([]);
        let table = catalog.table("transfers").unwrap();
        Self::all_columns(table.clone(), Access::Everything, at)
    }

    /// The transfers that an account has paid or received, by time.
    pub fn history(account: AccountId, is_debit: bool, descending: bool, at: u64) -> Self {
        let mut scan = Self::transfers(at);
        scan.accesses = vec![Access::TransfersOf {
            account,
            is_debit,
            first: 0,
            last: u64::MAX,
        }];
        Arc::get_mut(&mut scan.select).unwrap().order.push(Order {
            by: SortKey::Output(4),
            descending,
            nulls_first: false,
        });
        scan
    }

    /// A table with so many whole numbers in each row.
    pub fn rows(number: u32, columns: usize, at: u64) -> Self {
        let column = |i| Column::new(&format!("c{i}"), Type::Int8);
        let table = Table {
            id: TableId::User(number),
            name: "test".into(),
            columns: (0..columns).map(column).collect(),
            key: vec![0],
        };
        Self::all_columns(Arc::new(table), Access::Everything, at)
    }
}

impl Scan {
    pub fn scope(&self) -> Scope {
        match self.accesses.as_slice() {
            [Access::Account(id) | Access::TransfersOf { account: id, .. }]
                if self.at != u64::MAX =>
            {
                Scope::AccountSnapshot(*id, self.at)
            }
            _ if self.at != u64::MAX => Scope::Snapshot(self.at),
            [Access::Account(id) | Access::TransfersOf { account: id, .. }] => Scope::Account(*id),
            [Access::Transfer(id)] => Scope::Transfer(*id),
            [Access::Row(key)] => Scope::Row(key.clone()),
            _ => Scope::All,
        }
    }
}

/// A [`Scan`] on its way through a shard.
pub(crate) struct Running {
    scan: Arc<Scan>,
    /// Not there before the first step, and after the last one.
    part: Option<Part<Arc<Select>>>,
    /// The access that is being read, and how far.
    access: usize,
    seen: Seen,
}

/// How far a scan has come in one access.
#[derive(Clone)]
enum Seen {
    Nothing,
    /// So many of the accounts.
    Accounts(usize),
    /// Up to this one, in the order of the ids.
    Transfers(TransferId),
    /// All with an earlier time, or a later one if the scan goes backwards.
    Until(u64),
    /// Up to the one with this key.
    Rows(Arc<[u8]>),
}

enum Step {
    /// The access has nothing more.
    Done,
    /// More rows can't change the result.
    Full,
    Pause(Seen),
}

impl Running {
    pub fn new(scan: Arc<Scan>) -> Self {
        Self {
            scan,
            part: None,
            access: 0,
            seen: Seen::Nothing,
        }
    }

    /// Runs on a shard's thread. Returns `None` if it has to pause. Then it must be called again.
    pub fn run(&mut self, state: &State, pace: &Pace) -> Option<Result<PartResult, SqlError>> {
        let whole = Pace::to_the_end();
        let pace = if self.scan.is_whole { &whole } else { pace };
        match self.step(state, pace) {
            // What was read has no time, so later rows may not fit to it.
            Ok(false) if self.scan.at == u64::MAX => Some(Err(took_too_long())),
            Ok(false) => None,
            Ok(true) => self.part.take().map(|part| Ok(part.finish())),
            Err(e) => Some(Err(e)),
        }
    }

    /// Returns whether it is done.
    fn step(&mut self, state: &State, pace: &Pace) -> Result<bool, SqlError> {
        let scan = &self.scan;
        let part = match &mut self.part {
            Some(part) => part,
            none => {
                let memory = if scan.is_limited {
                    Some(scan.memory.clone().unwrap_or_default().reserve(0)?)
                } else {
                    None
                };
                none.insert(Part::new(scan.select.clone(), scan.needed, memory))
            }
        };
        while let Some(access) = scan.accesses.get(self.access) {
            match scan.add(state, access, &self.seen, part, pace)? {
                Step::Done => {
                    self.access += 1;
                    self.seen = Seen::Nothing;
                }
                Step::Full => return Ok(true),
                Step::Pause(seen) => {
                    self.seen = seen;
                    return Ok(false);
                }
            }
            if self.access < scan.accesses.len() && pace.is_over() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl Scan {
    /// Adds the rows that are in one place, except for those that it has seen.
    fn add(
        &self,
        state: &State,
        access: &Access,
        seen: &Seen,
        part: &mut Part<Arc<Select>>,
        pace: &Pace,
    ) -> Result<Step, SqlError> {
        let table = &self.select.tables[0].table;
        let at = self.at;
        let account_column = match table.id {
            TableId::AccountsAt => account_at_column,
            _ => account_column,
        };
        let is_full = match (table.id, access) {
            (TableId::Accounts | TableId::AccountsAt, Access::Account(id)) => {
                match state.account_at(*id, at)? {
                    Some(account) => part.add(&|i| account_column(&account, i))?.is_full(),
                    None => false,
                }
            }
            (TableId::Accounts | TableId::AccountsAt, _) => {
                let mut count = match seen {
                    Seen::Accounts(count) => *count,
                    _ => 0,
                };
                for account in state.accounts_at(at, count) {
                    count += 1;
                    if let Some(account) = account?
                        && part.add(&|i| account_column(&account, i))?.is_full()
                    {
                        return Ok(Step::Full);
                    }
                    if pace.is_over() {
                        return Ok(Step::Pause(Seen::Accounts(count)));
                    }
                }
                false
            }
            (TableId::Transfers, Access::Transfer(id)) => {
                match state.transfer(*id)?.filter(|t| t.posted_at <= at) {
                    Some(transfer) => part.add(&|i| transfer_column(&transfer, i))?.is_full(),
                    None => false,
                }
            }
            (
                TableId::Transfers,
                Access::TransfersOf {
                    account,
                    is_debit,
                    first,
                    last,
                },
            ) => {
                let direction =
                    history_direction(&self.select).filter(|_| self.accesses.len() == 1);
                part.is_ordered = direction.is_some();
                let direction = direction.unwrap_or(Direction::Ascending);
                let (mut first, mut last) = (*first, at.min(*last));
                match (seen, direction) {
                    (Seen::Until(time), Direction::Ascending) => first = *time,
                    (Seen::Until(time), Direction::Descending) => last = *time,
                    _ => {}
                }
                let mut previous = None;
                let mut must_pause = false;
                for entry in state.history(*account, first, last, direction) {
                    let transfer = entry?.transfer;
                    // Several can have the same time, and it can only go on with all of them.
                    let time = transfer.posted_at;
                    if must_pause && previous != Some(time) {
                        return Ok(Step::Pause(Seen::Until(time)));
                    }
                    previous = Some(time);
                    // Another place may have the transfers on the other side.
                    if *is_debit == (transfer.transfer.debit == *account)
                        && part.add(&|i| transfer_column(&transfer, i))?.is_full()
                    {
                        return Ok(Step::Full);
                    }
                    must_pause = must_pause || pace.is_over();
                }
                false
            }
            (TableId::Transfers, _) => {
                let after = match seen {
                    Seen::Transfers(id) => Some(*id),
                    _ => None,
                };
                // A transfer is stored on up to three shards, and counts only on that of its id. The
                // others take time too, and there can be many in a row.
                for transfer in state.transfers(after)? {
                    let transfer = transfer?;
                    if state.is_own(&transfer)
                        && transfer.posted_at <= at
                        && part.add(&|i| transfer_column(&transfer, i))?.is_full()
                    {
                        return Ok(Step::Full);
                    }
                    if pace.is_over() {
                        return Ok(Step::Pause(Seen::Transfers(transfer.transfer.id)));
                    }
                }
                false
            }
            (TableId::User(_), _) if !state.has_rows_at(at) => return Err(too_old()),
            (TableId::User(_), Access::Row(key)) => match state.row_at(key, at)? {
                Some(row) => part
                    .add_stored(table, &row.value, Some(row.posted_at))?
                    .is_full(),
                None => false,
            },
            (TableId::User(number), _) => {
                let after = match seen {
                    Seen::Rows(key) => Some(&**key),
                    _ => None,
                };
                let mut add = |key: &Arc<[u8]>, row: &StoredRow| {
                    if row.posted_at > at || self.hidden.contains(key) {
                        return Ok(false);
                    }
                    let added = part.add_stored(table, &row.value, Some(row.posted_at));
                    added.map(|progress| progress.is_full())
                };
                let mut last = None;
                for found in state.rows(number, after)? {
                    let (key, row) = found?;
                    if add(&key, &row)? {
                        return Ok(Step::Full);
                    }
                    if pace.is_over() {
                        last = Some(key);
                        break;
                    }
                }
                // The next step has a later state, so this one must finish all keys that it passes.
                for (key, row) in state.replaced_rows(number, at, after, last.as_deref()) {
                    if add(&key, row)? {
                        return Ok(Step::Full);
                    }
                }
                if let Some(last) = last {
                    return Ok(Step::Pause(Seen::Rows(last)));
                }
                false
            }
            (TableId::SchemaTables | TableId::SchemaColumns, _) => unreachable!("not on a shard"),
        };
        Ok(if is_full { Step::Full } else { Step::Done })
    }
}

/// The columns are in the order of [`Table::accounts`].
fn account_column(a: &AccountBalance, index: usize) -> Value {
    match index {
        0 => Value::Uuid(a.account.id.into()),
        1 => Value::Int(a.account.ledger.0.into()),
        2 => Value::Text(super::insert::limit_name(a.account.limit).into()),
        3 => {
            let credits = BigDecimal::from(a.credits_posted);
            Value::Numeric(credits - BigDecimal::from(a.debits_posted))
        }
        4 => a.debits_posted.into(),
        5 => a.credits_posted.into(),
        6 => a.debits_pending.into(),
        7 => a.credits_pending.into(),
        8 => Value::from_nanos(a.opened_at),
        _ => unreachable!("accounts has nine columns"),
    }
}

/// The columns are in the order of [`Table::accounts_at`].
fn account_at_column(a: &AccountBalance, index: usize) -> Value {
    // That has no pending amounts.
    account_column(a, if index < 6 { index } else { index + 2 })
}

/// The columns are in the order of [`Table::transfers`].
fn transfer_column(t: &PostedTransfer, index: usize) -> Value {
    match index {
        0 => Value::Uuid(t.transfer.id.into()),
        1 => Value::Uuid(t.transfer.debit.into()),
        2 => Value::Uuid(t.transfer.credit.into()),
        3 => t.transfer.amount.into(),
        4 => Value::from_nanos(t.posted_at),
        _ => unreachable!("transfers has five columns"),
    }
}

/// An output row with the values that it is sorted by. If the output can't be computed, that only
/// matters if the row is in the result.
type Sortable = (Vec<Value>, Result<Vec<Value>, SqlError>);
type Groups = HashMap<Vec<Value>, Vec<Total>>;

/// The result so far on one shard.
pub(super) struct Part<S> {
    select: S,
    needed: Option<usize>,
    /// The rows come in the order of the result.
    is_ordered: bool,
    rows: Vec<Sortable>,
    groups: Groups,
    /// For joins, the size of the result.
    memory: Option<Reserved>,
}

#[derive(PartialEq)]
pub(super) enum Progress {
    More,
    /// More rows can't change the result.
    Full,
}

impl Progress {
    pub fn is_full(&self) -> bool {
        *self == Self::Full
    }
}

impl<S: Deref<Target = Select>> Part<S> {
    pub fn new(select: S, needed: Option<usize>, memory: Option<Reserved>) -> Self {
        Self {
            select,
            needed,
            is_ordered: false,
            rows: Vec::new(),
            groups: HashMap::new(),
            memory,
        }
    }

    /// Adds the stored form of a row. The column after the last one is its posting time.
    fn add_stored(
        &mut self,
        table: &Table,
        stored: &[u8],
        posted_at: Option<u64>,
    ) -> Result<Progress, SqlError> {
        let row = decode_row(stored, table.columns.len()).ok_or_else(|| {
            let message = format!("a stored row of \"{}\" can't be read", table.name);
            SqlError::new(code::CORRUPT, message)
        })?;
        self.add(&|i| match row.get(i) {
            Some(value) => value.clone(),
            None => posted_at.map_or(Value::Null, |at| Value::Int(at as i64)),
        })
    }

    pub fn add(&mut self, row: Row) -> Result<Progress, SqlError> {
        if let Some(filter) = &self.select.filter
            && !filter.holds(row)?
        {
            return Ok(Progress::More);
        }
        if let Some(grouping) = &self.select.grouping {
            let key = grouping.keys.iter().map(|e| e.eval(row));
            let key = key.collect::<Result<Vec<_>, _>>()?;
            let totals = match self.groups.entry(key) {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => {
                    if let Some(memory) = &mut self.memory {
                        // The table of groups can be half empty.
                        let entry = 2 * size_of::<(Vec<Value>, Vec<Total>)>();
                        let totals = grouping.aggregates.len() * size_of::<Total>();
                        memory.grow(entry + size_of_values(e.key()) + totals)?;
                    }
                    e.insert(grouping.aggregates.iter().map(Total::new).collect())
                }
            };
            for (total, aggregate) in totals.iter_mut().zip(&grouping.aggregates) {
                match &aggregate.arg {
                    None => total.add(Value::Bool(true))?,
                    Some(arg) => {
                        let before = total.size_of_best();
                        total.add(arg.eval(row)?)?;
                        if let Some(memory) = &mut self.memory {
                            memory.grow(total.size_of_best().saturating_sub(before))?;
                        }
                    }
                }
            }
            return Ok(Progress::More);
        }
        let sorted = !self.select.order.is_empty() && !self.is_ordered;
        let is_full = |rows: &Vec<_>| self.needed.is_some_and(|n| rows.len() >= n);
        if !sorted && is_full(&self.rows) {
            return Ok(Progress::Full); // For LIMIT 0
        }
        let row = sortable(&self.select, row)?;
        if let Some(memory) = &mut self.memory {
            memory.grow(size_of_row(&row))?;
        }
        self.rows.push(row);
        // Now and then, drop the rows that are too late in the order to be in the result.
        if sorted
            && self
                .needed
                .is_some_and(|n| self.rows.len() / 2 > n.max(1_000))
        {
            sort(&self.select.order, &mut self.rows, self.needed);
            if let Some(memory) = &mut self.memory {
                memory.shrink_to(self.rows.iter().map(size_of_row).sum());
            }
        }
        Ok(if !sorted && is_full(&self.rows) {
            Progress::Full
        } else {
            Progress::More
        })
    }

    /// The number of rows that it holds.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// The rows are in no order yet. [`merge`] sorts them, because a shard can't pause meanwhile.
    pub fn finish(mut self) -> PartResult {
        if self.needed.is_some_and(|n| self.rows.len() > n) {
            sort(&self.select.order, &mut self.rows, self.needed);
        }
        PartResult {
            rows: self.rows,
            groups: self.groups,
            memory: self.memory,
        }
    }
}

/// What a shard sends back.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct PartResult {
    rows: Vec<Sortable>,
    groups: Groups,
    /// Not set for what another node has sent.
    #[serde(skip)]
    memory: Option<Reserved>,
}

impl PartResult {
    #[cfg(test)]
    pub fn into_values(self) -> Vec<Vec<Value>> {
        self.rows.into_iter().map(|(_, row)| row.unwrap()).collect()
    }

    /// Returns the rows, and the memory that they count for in a join.
    pub fn into_rows(self, meter: &Meter) -> Result<(Vec<Vec<Value>>, Reserved), SqlError> {
        let memory = match self.memory {
            Some(memory) => memory,
            None => meter.reserve(self.rows.iter().map(size_of_row).sum())?,
        };
        let rows = self.rows.into_iter().map(|(_, output)| output);
        Ok((rows.collect::<Result<_, _>>()?, memory))
    }
}

fn sortable(select: &Select, row: Row) -> Result<Sortable, SqlError> {
    let output = select.output.iter().map(|e| e.eval(row));
    let output: Result<Vec<_>, _> = output.collect();
    let order = select.order.iter().map(|o| match (&o.by, &output) {
        (SortKey::Expr(e), _) => e.eval(row),
        (SortKey::Output(index), Ok(output)) => Ok(output[*index].clone()),
        // Another column may be the problem, and this one may still decide the row's place.
        (SortKey::Output(index), Err(_)) => select.output[*index].eval(row),
    });
    Ok((order.collect::<Result<_, _>>()?, output))
}

/// The memory of a row in a list, which can be half empty.
fn size_of_row((order, output): &Sortable) -> usize {
    let output = output.as_ref().map_or(0, |values| size_of_values(values));
    2 * size_of::<Sortable>() + size_of_values(order) + output
}

fn sort(order: &[Order], rows: &mut Vec<Sortable>, needed: Option<usize>) {
    if !order.is_empty() {
        rows.sort_by(|(a, _), (b, _)| {
            let values = a.iter().zip(b).zip(order);
            let compared = values.map(|((a, b), order)| compare(a, b, order));
            compared.fold(Ordering::Equal, Ordering::then)
        });
    }
    if let Some(needed) = needed {
        rows.truncate(needed);
    }
}

fn compare(a: &Value, b: &Value, order: &Order) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (false, false) if order.descending => b.order(a),
        (false, false) => a.order(b),
        (true, true) => Ordering::Equal,
        (a_is_null, _) if a_is_null == order.nulls_first => Ordering::Less,
        _ => Ordering::Greater,
    }
}

/// Puts the results of all shards together, up to `needed` rows.
fn merge(
    select: &Select,
    parts: Vec<PartResult>,
    needed: Option<usize>,
) -> Result<Vec<Vec<Value>>, SqlError> {
    let mut rows = Vec::new();
    let mut groups = Groups::new();
    let mut memory = None; // A join has only one part.
    for part in parts {
        memory = memory.or(part.memory);
        rows.extend(part.rows);
        for (key, totals) in part.groups {
            match groups.entry(key) {
                Entry::Vacant(e) => {
                    e.insert(totals);
                }
                Entry::Occupied(mut e) => {
                    for (total, other) in e.get_mut().iter_mut().zip(totals) {
                        total.merge(other)?;
                    }
                }
            }
        }
    }
    if let Some(grouping) = &select.grouping {
        if grouping.keys.is_empty() && groups.is_empty() {
            // Without GROUP BY there is always one result, even for no rows.
            let totals = grouping.aggregates.iter().map(Total::new);
            groups.insert(Vec::new(), totals.collect());
        }
        for (mut group, totals) in groups {
            for (total, aggregate) in totals.into_iter().zip(&grouping.aggregates) {
                group.push(total.result(aggregate)?);
            }
            let row = |i: usize| group[i].clone();
            if let Some(having) = &select.having
                && !having.holds(&row)?
            {
                continue;
            }
            let row = sortable(select, &row)?;
            if let Some(memory) = &mut memory {
                memory.grow(size_of_row(&row))?;
            }
            rows.push(row);
        }
    }
    sort(&select.order, &mut rows, needed);
    rows.into_iter().map(|(_, output)| output).collect()
}

/// An aggregate that is being computed.
#[derive(Debug, Serialize, Deserialize)]
struct Total {
    kind: AggregateKind,
    /// The number of values that were not null.
    count: u64,
    /// For sums of integers.
    integer: i128,
    #[serde(with = "numeric")]
    numeric: BigDecimal,
    /// The smallest or largest value.
    best: Option<Value>,
}

/// Sends a [`BigDecimal`] as a [`Value`].
mod numeric {
    use super::{BigDecimal, Deserialize, Serialize, Value};

    pub fn serialize<S: serde::Serializer>(n: &BigDecimal, s: S) -> Result<S::Ok, S::Error> {
        Value::Numeric(n.clone()).serialize(s)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<BigDecimal, D::Error> {
        match Value::deserialize(d)? {
            Value::Numeric(n) => Ok(n),
            _ => Err(serde::de::Error::custom("not a numeric")),
        }
    }
}

impl Total {
    fn new(aggregate: &Aggregate) -> Self {
        Self {
            kind: aggregate.kind,
            count: 0,
            integer: 0,
            numeric: BigDecimal::default(),
            best: None,
        }
    }

    fn add(&mut self, value: Value) -> Result<(), SqlError> {
        if value.is_null() {
            return Ok(());
        }
        self.count += 1;
        match (self.kind, value) {
            (AggregateKind::Count, _) => {}
            // It would take 2^64 rows to overflow this.
            (AggregateKind::Sum | AggregateKind::Avg, Value::Int(n)) => {
                self.integer += i128::from(n)
            }
            (AggregateKind::Sum | AggregateKind::Avg, Value::Numeric(n)) => {
                self.numeric = check_numeric(add(std::mem::take(&mut self.numeric), n))?;
            }
            (AggregateKind::Min | AggregateKind::Max, value) => self.keep_best(value),
            (kind, value) => unreachable!("{kind:?} of {value:?}"),
        }
        Ok(())
    }

    fn keep_best(&mut self, value: Value) {
        let better = match self.kind {
            AggregateKind::Min => Ordering::Less,
            _ => Ordering::Greater,
        };
        if self
            .best
            .as_ref()
            .is_none_or(|best| value.order(best) == better)
        {
            self.best = Some(value);
        }
    }

    fn size_of_best(&self) -> usize {
        self.best
            .as_ref()
            .map_or(0, |v| size_of_values(std::slice::from_ref(v)))
    }

    fn merge(&mut self, other: Self) -> Result<(), SqlError> {
        self.count += other.count;
        self.integer += other.integer;
        self.numeric = check_numeric(add(std::mem::take(&mut self.numeric), other.numeric))?;
        if let Some(value) = other.best {
            self.keep_best(value);
        }
        Ok(())
    }

    fn result(self, aggregate: &Aggregate) -> Result<Value, SqlError> {
        Ok(match self.kind {
            AggregateKind::Count => Value::Int(self.count as i64),
            _ if self.count == 0 => Value::Null,
            AggregateKind::Sum if aggregate.ty == Type::Int8 => {
                let sum = i64::try_from(self.integer);
                integer(sum.map_err(|_| out_of_range(Type::Int8))?, Type::Int8)?
            }
            AggregateKind::Sum => Value::Numeric(self.numeric),
            AggregateKind::Avg => Value::Numeric(divide(&self.numeric, &self.count.into())),
            AggregateKind::Min | AggregateKind::Max => self.best.unwrap_or(Value::Null),
        })
    }
}
