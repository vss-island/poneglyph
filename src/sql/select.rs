//! Runs a SELECT. Each shard filters its rows and does as much of the sorting and summing as it
//! can on its own, and the results are then put together.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use bigdecimal::BigDecimal;
use serde::{Deserialize, Serialize};

use super::bind::{Aggregate, AggregateKind};
use super::catalog::{Table, TableId, decode_row};
use super::error::{SqlError, code};
use super::expr::{CompareOp, Expr, Row, add, divide};
use super::plan::{Order, Select, SortKey, Source};
use super::value::{Type, Value, check_numeric, integer, out_of_range};
use super::{Database, read_error};
use crate::question::{Answer, Question};
use crate::shard::Scope;
use crate::state::State;
use crate::store::Direction;
use crate::types::{AccountBalance, AccountId, PostedTransfer, RowKey, ShardId, TransferId};

/// Where the rows that can match are.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum Access {
    Account(AccountId),
    /// The account as it was at [`Scan::at`].
    AccountAt(AccountId),
    Transfer(TransferId),
    /// The transfers of one account from one time to another, both included. All of them are on the
    /// account's shard.
    TransfersOf(AccountId, u64, u64),
    Row(RowKey),
    Everything,
}

/// A shard's part of a SELECT.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Scan {
    /// The parameters are filled in.
    select: Arc<Select>,
    access: Access,
    /// The number of rows that the whole result needs.
    needed: Option<usize>,
    /// If it looks at everything or at the past, it leaves out what was posted after this time.
    at: u64,
}

/// `now` is the time at which the transaction started.
pub(crate) fn run(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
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

    let select = Arc::new(select);
    let mut parts = Vec::new();
    match &select.from {
        None => {
            let mut part = Part::new(&select, needed);
            part.add(&no_columns)?;
            parts.push(part.finish());
        }
        Some(Source { table, .. })
            if matches!(table.id, TableId::SchemaTables | TableId::SchemaColumns) =>
        {
            let mut part = Part::new(&select, needed);
            if db.has_other_nodes {
                db.reload_catalog().map_err(read_error)?;
            }
            for row in db.catalog().schema_rows(table.id) {
                if part.add(&|i| row[i].clone())?.is_full() {
                    break;
                }
            }
            parts.push(part.finish());
        }
        Some(Source { table, at: past }) => {
            let past = past.as_ref().map(|e| e.eval(&no_columns)).transpose()?;
            let access = choose_access(table, select.filter.as_ref());
            let count = db.ledger.shard_count();
            let shard = match &access {
                Access::Account(id) | Access::AccountAt(id) | Access::TransfersOf(id, ..) => {
                    Some(id.shard(count))
                }
                Access::Transfer(id) => Some(id.shard(count)),
                Access::Row(key) => Some(key.shard(count)),
                Access::Everything => None,
            };
            let shards = shard.map_or(0..count, |s| s.0..s.0 + 1).map(ShardId);
            let at = match past {
                // One shard is at one time anyway.
                None if shards.len() == 1 => u64::MAX,
                None => db.ledger.snapshot().map_err(read_error)?,
                Some(Value::Timestamptz(past)) => past_or_now(db, past)?,
                // Nothing was there at an unknown time.
                Some(_) => 0,
            };
            let scan = Scan {
                select: select.clone(),
                access,
                needed,
                at,
            };
            let answers = db.ledger.ask_all(shards, &Question::Scan(Arc::new(scan)));
            for answer in answers.map_err(read_error)? {
                let Answer::Scan(part) = answer else {
                    unreachable!("{answer:?} doesn't answer a scan");
                };
                parts.push(part?);
            }
        }
    }
    let mut rows = merge(&select, parts, needed)?;
    rows.drain(..offset.min(rows.len()));
    if let Some(limit) = limit {
        rows.truncate(limit);
    }
    Ok(rows)
}

/// The last nanosecond that counts for `accounts_at(past)`, or now if that is in the future.
///
/// The answer for a past time must never change, so it is read at exactly that time. The rest of its
/// microsecond belongs to it, because times are shown without their last three digits.
fn past_or_now(db: &Database, past: i64) -> Result<u64, SqlError> {
    let past = first_nano(past.saturating_add(1)).saturating_sub(1);
    let is_past = |now: u64| past <= now.saturating_add(1_000);
    if is_past(crate::actor::now()) {
        return Ok(past);
    }
    // The clock of any shard can be ahead of this machine's, and a client may have seen its times.
    let now = db.ledger.snapshot().map_err(read_error)?;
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
            .chain(self.from.iter_mut().filter_map(|f| f.at.as_mut()))
            .chain(self.order.iter_mut().filter_map(|o| match &mut o.by {
                SortKey::Output(_) => None,
                SortKey::Expr(e) => Some(e),
            }))
            .chain(grouping);
        all.for_each(|e| e.fill(params, now));
    }
}

/// Finds the smallest place to look, from conditions such as `id = …`. The filter is still checked
/// for every row, so this only has to include all rows that can match.
fn choose_access(table: &Table, filter: Option<&Expr>) -> Access {
    let mut known: Vec<Option<Value>> = vec![None; table.columns.len()];
    let (mut first, mut last) = (0, u64::MAX);
    let mut conditions: Vec<&Expr> = filter.into_iter().collect();
    let mut compare = |column: &Expr, op, value: &Expr| {
        let Expr::Column(index) = *column else {
            return;
        };
        let Some(Ok(value)) = value.constant() else {
            return;
        };
        if let (TableId::Transfers, Value::Timestamptz(at)) = (table.id, &value) {
            let (from, to) = nanos_that_match(op, *at);
            (first, last) = (first.max(from), last.min(to));
        }
        if op == CompareOp::Equal && !value.is_null() {
            known[index] = Some(value);
        }
    };
    while let Some(condition) = conditions.pop() {
        match condition {
            Expr::And(a, b) => conditions.extend([&**a, &**b]),
            Expr::Compare(op, a, b) => {
                compare(a, *op, b);
                compare(b, op.swapped(), a);
            }
            Expr::Between(value, low, high) => {
                compare(value, CompareOp::GreaterOrEqual, low);
                compare(value, CompareOp::LessOrEqual, high);
            }
            _ => {}
        }
    }
    let id = |column: &str| match &known[table.column(column)?] {
        Some(Value::Uuid(id)) => Some(*id),
        _ => None,
    };
    let found = match table.id {
        TableId::Accounts => id("id").map(|id| Access::Account(id.into())),
        TableId::AccountsAt => id("id").map(|id| Access::AccountAt(id.into())),
        TableId::Transfers => {
            let of = |column| id(column).map(|id| Access::TransfersOf(id.into(), first, last));
            id("id")
                .map(|id| Access::Transfer(id.into()))
                .or_else(|| of("debit_account"))
                .or_else(|| of("credit_account"))
        }
        TableId::User(number) => {
            let complete = table.key.iter().all(|i| known[*i].is_some());
            complete.then(|| {
                let values: Vec<_> = known
                    .into_iter()
                    .map(|v| v.unwrap_or(Value::Null))
                    .collect();
                Access::Row(table.row_key(number, &values))
            })
        }
        TableId::SchemaTables | TableId::SchemaColumns => None,
    };
    found.unwrap_or(Access::Everything)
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
    let table = &select.from.as_ref()?.table;
    let is_time = matches!(by, Expr::Column(i) if Some(*i) == table.column("posted_at"));
    is_time.then_some(if order.descending {
        Direction::Descending
    } else {
        Direction::Ascending
    })
}

impl Scan {
    pub fn scope(&self) -> Scope {
        match &self.access {
            Access::Account(id) | Access::TransfersOf(id, ..) => Scope::Account(*id),
            Access::AccountAt(id) => Scope::AccountSnapshot(*id, self.at),
            Access::Transfer(id) => Scope::Transfer(*id),
            Access::Row(key) => Scope::Row(key.clone()),
            Access::Everything if self.at == u64::MAX => Scope::All,
            Access::Everything => Scope::Snapshot(self.at),
        }
    }

    /// Runs on a shard's thread.
    pub fn run(&self, state: &State) -> Result<PartResult, SqlError> {
        scan(state, self)
    }
}

fn scan(state: &State, scan: &Scan) -> Result<PartResult, SqlError> {
    let Scan {
        select,
        access,
        needed,
        at,
    } = scan;
    let at = *at;
    let mut part = Part::new(select, *needed);
    let table = &select.from.as_ref().expect("a scan needs a table").table;
    match (table.id, access) {
        (TableId::Accounts, Access::Account(id)) => {
            if let Some(account) = state.account(*id) {
                part.add(&|i| account_column(account, i))?;
            }
        }
        (TableId::Accounts, _) => {
            for account in state.accounts_at(at) {
                let account = account?;
                if part.add(&|i| account_column(&account, i))?.is_full() {
                    break;
                }
            }
        }
        (TableId::AccountsAt, Access::AccountAt(id)) => {
            if let Some(account) = state.account_at(*id, at)? {
                part.add(&|i| account_at_column(&account, i))?;
            }
        }
        (TableId::AccountsAt, _) => {
            for account in state.accounts_at(at) {
                let account = account?;
                if part.add(&|i| account_at_column(&account, i))?.is_full() {
                    break;
                }
            }
        }
        (TableId::Transfers, Access::Transfer(id)) => {
            if let Some(transfer) = state.transfer(*id)? {
                part.add(&|i| transfer_column(&transfer, i))?;
            }
        }
        (TableId::Transfers, Access::TransfersOf(account, first, last)) => {
            let direction = history_direction(select);
            part.is_ordered = direction.is_some();
            let direction = direction.unwrap_or(Direction::Ascending);
            for entry in state.history(*account, *first, *last, direction) {
                let transfer = entry?.transfer;
                if part.add(&|i| transfer_column(&transfer, i))?.is_full() {
                    break;
                }
            }
        }
        (TableId::Transfers, _) => {
            // A transfer is stored on up to three shards, and counts only on that of its id.
            for transfer in state.own_transfers()? {
                let transfer = transfer?;
                if transfer.posted_at > at {
                    continue;
                }
                if part.add(&|i| transfer_column(&transfer, i))?.is_full() {
                    break;
                }
            }
        }
        (TableId::User(_), Access::Row(key)) => {
            if let Some(row) = state.row(key)? {
                part.add_stored(table, &row.value)?;
            }
        }
        (TableId::User(number), _) => {
            for row in state.rows(number)? {
                let row = row?;
                if row.posted_at > at {
                    continue;
                }
                if part.add_stored(table, &row.value)?.is_full() {
                    break;
                }
            }
        }
        (TableId::SchemaTables | TableId::SchemaColumns, _) => unreachable!("not on a shard"),
    }
    Ok(part.finish())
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
struct Part<'a> {
    select: &'a Select,
    needed: Option<usize>,
    /// The rows come in the order of the result.
    is_ordered: bool,
    rows: Vec<Sortable>,
    groups: Groups,
}

#[derive(PartialEq)]
enum Progress {
    More,
    /// More rows can't change the result.
    Full,
}

impl Progress {
    fn is_full(&self) -> bool {
        *self == Self::Full
    }
}

impl<'a> Part<'a> {
    fn new(select: &'a Select, needed: Option<usize>) -> Self {
        Self {
            select,
            needed,
            is_ordered: false,
            rows: Vec::new(),
            groups: HashMap::new(),
        }
    }

    fn add_stored(&mut self, table: &Table, stored: &[u8]) -> Result<Progress, SqlError> {
        let row = decode_row(stored, table.columns.len()).ok_or_else(|| {
            let message = format!("a stored row of \"{}\" can't be read", table.name);
            SqlError::new(code::CORRUPT, message)
        })?;
        self.add(&|i| row[i].clone())
    }

    fn add(&mut self, row: Row) -> Result<Progress, SqlError> {
        if let Some(filter) = &self.select.filter
            && !filter.holds(row)?
        {
            return Ok(Progress::More);
        }
        if let Some(grouping) = &self.select.grouping {
            let key = grouping.keys.iter().map(|e| e.eval(row));
            let key = key.collect::<Result<Vec<_>, _>>()?;
            let totals = self.groups.entry(key).or_insert_with(|| {
                let totals = grouping.aggregates.iter().map(Total::new);
                totals.collect()
            });
            for (total, aggregate) in totals.iter_mut().zip(&grouping.aggregates) {
                match &aggregate.arg {
                    None => total.add(Value::Bool(true))?,
                    Some(arg) => total.add(arg.eval(row)?)?,
                }
            }
            return Ok(Progress::More);
        }
        let sorted = !self.select.order.is_empty() && !self.is_ordered;
        let is_full = |rows: &Vec<_>| self.needed.is_some_and(|n| rows.len() >= n);
        if !sorted && is_full(&self.rows) {
            return Ok(Progress::Full); // For LIMIT 0
        }
        self.rows.push(sortable(self.select, row)?);
        // Now and then, drop the rows that are too late in the order to be in the result.
        if sorted
            && self
                .needed
                .is_some_and(|n| self.rows.len() / 2 > n.max(1_000))
        {
            sort(&self.select.order, &mut self.rows, self.needed);
        }
        Ok(if !sorted && is_full(&self.rows) {
            Progress::Full
        } else {
            Progress::More
        })
    }

    fn finish(mut self) -> PartResult {
        sort(&self.select.order, &mut self.rows, self.needed);
        PartResult {
            rows: self.rows,
            groups: self.groups,
        }
    }
}

/// What a shard sends back.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct PartResult {
    rows: Vec<Sortable>,
    groups: Groups,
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
    for part in parts {
        rows.extend(part.rows);
        for (key, totals) in part.groups {
            match groups.entry(key) {
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(totals);
                }
                std::collections::hash_map::Entry::Occupied(mut e) => {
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
            rows.push(sortable(select, &row)?);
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
