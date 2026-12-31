//! UPDATE and DELETE, and the rows that a transaction has changed so far.
//!
//! A statement first reads the rows that it changes, because the client wants to know how many there
//! are. At the commit, the shards do the same again with the rows that are there then. So the
//! transaction has the same effect as if all its statements had run at that moment, and changes of
//! others in the meantime do no harm. If a row doesn't meet the condition any more, the client has heard
//! a wrong number of rows, and the transaction is refused.
//!
//! That is only right as long as the client knows nothing else about the new rows. Once a statement has
//! returned them or could have, the write says which version of the row it is about, and is refused
//! if there is another one.
//!
//! Only the results of subqueries stay as they were when the statement ran.

use std::collections::{BTreeMap, HashSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};

use super::catalog::{Catalog, Pending, Reference, Table, TableIndex, encode_row};
use super::error::SqlError;
use super::expr::Expr;
use super::memory::Reserved;
use super::name::Name;
use super::plan::{Change, MAX_CHANGED, Subquery};
use super::select::{self, subquery::Answers};
use super::sequence::Numbers;
use super::session::next_view;
use super::undo::Undo;
use super::value::Value;
use super::{Database, ledger_error};
use crate::looks::Looks;
use crate::numbers::{RowPlace, Time};
use crate::old_rows::Pin;
use crate::types::{Reject, RowKey, RowRange};

/// A row that a statement has found, and what becomes of it.
pub(crate) struct Found {
    pub old: Vec<Value>,
    /// `None` if it is to be deleted.
    pub new: Option<Vec<Value>>,
    /// The posting time of the row, or `None` if this transaction has written it.
    pub posted_at: Option<Time>,
    /// The step that does this, among those of the statement.
    pub step: usize,
    /// The stored form of the row to insert if this one is gone at the commit.
    pub otherwise: Option<Arc<[u8]>>,
    /// The columns of the other tables in the statement, for `RETURNING`.
    pub others: Vec<Value>,
}

/// Finds the rows that a statement changes. `own` has the earlier changes of the transaction. Also returns the
/// results of the subqueries, and the memory of the rows, which must be kept as long as they are.
pub(crate) fn find(
    db: &Database,
    change: &Change,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<(Vec<Found>, Answers, Option<Reserved>), SqlError> {
    let memory = Some(&db.join_memory);
    let output = select::run_with_answers(db, &change.rows, params, now, memory, own)?;
    let (rows, answers) = (output.rows, output.answers);
    if rows.len() > MAX_CHANGED {
        return Err(ledger_error(Reject::TransactionTooLarge.into()));
    }
    Ok((found_in(change, rows)?, answers, output.memory))
}

/// The same for a statement about the row with a complete key, if that takes no waiting.
pub(crate) fn find_quickly(
    db: &Database,
    change: &Change,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Option<Result<Vec<Found>, SqlError>> {
    // The new row is checked here too.
    let mut checks = change.table.checks.iter();
    let mut generated = change.table.generated();
    if change.is_joined()
        || checks.any(|check| check.condition.can_take_long())
        || generated.any(|(_, generated)| generated.value.can_take_long())
    {
        return None;
    }
    let rows = select::run_by_key(db, &change.rows, params, now, own)?;
    Some(found_in(change, rows))
}

/// The same for an UPDATE in a transaction that goes on, if the shard can do it again at the commit with whatever is there then.
/// So it doesn't matter if somebody has changed the row a moment ago. If anything speaks against the change, somebody else has
/// to look at the row as it is now. Before the transaction looks at the row again, it must do so too, see
/// `src/sql/session/guesses.rs`.
pub(crate) fn guess(
    db: &Database,
    change: &Change,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Option<Vec<Found>> {
    if change.set.is_none() || change.returning.is_some() || change.is_merge {
        return None;
    }
    let mut checks = change.table.checks.iter();
    let mut generated = change.table.generated();
    if checks.any(|check| check.condition.can_take_long())
        || generated.any(|(_, generated)| generated.value.can_take_long())
    {
        return None;
    }
    // Without a step, the row must not have changed.
    let step = Step::new(change, params, now, &Answers::default())?;
    let len = step.len()?;
    let rows = select::guess_by_key(db, &change.rows, params, now, own)?;
    let found = found_in(change, rows).ok()?;
    let works = found.iter();
    let work = works.map(|row| len + step.work(&row.old, row.new.as_deref()));
    own.has_room_for(work.sum()).then_some(found)
}

fn found_in(change: &Change, rows: Vec<Vec<Value>>) -> Result<Vec<Found>, SqlError> {
    let columns = &change.table.columns;
    let found = rows.into_iter().map(|mut old| {
        let mut values = old.split_off(columns.len()).into_iter();
        let posted_at = match values.next() {
            Some(Value::Int(at)) => Some(Time::new(at as u64)),
            _ => None,
        };
        let mut new = None;
        if let Some(targets) = &change.set {
            let new = new.insert(old.clone());
            for (index, value) in targets.iter().zip(&mut values) {
                new[*index] = change.table.check(*index, value)?;
            }
            change.table.finish_row(new)?;
        }
        Ok(Found {
            old,
            new,
            posted_at,
            step: 0,
            otherwise: None,
            others: values.collect(),
        })
    });
    found.collect()
}

/// What an UPDATE or DELETE does to each of its rows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Step {
    pub(super) table: Arc<Table>,
    pub(super) filter: Option<Expr>,
    /// The columns that it sets, or `None` if it deletes the row.
    pub(super) set: Option<Vec<(usize, Expr)>>,
    /// The columns that the expressions name, as often as they do.
    reads: Vec<usize>,
}

impl Step {
    /// `None` if a shard can't do it alone: if it can move a row to another key or set a foreign key, or if it
    /// has subqueries that depend on the row.
    pub fn new(change: &Change, params: &[Value], now: &Value, answers: &Answers) -> Option<Self> {
        if change.is_joined() {
            return None;
        }
        // Shards can't run them.
        if change.rows.subqueries.iter().any(Subquery::is_dependent) {
            return None;
        }
        let table = &change.table;
        let set = match &change.set {
            // The entries of the row have to go as well, and they depend on its values.
            None if table.uniques().next().is_some() => return None,
            None => None,
            Some(targets) if targets.iter().any(|index| table.is_special(*index)) => return None,
            Some(targets) => {
                let values = change.rows.output[table.columns.len() + 1..]
                    .iter()
                    .cloned();
                Some(targets.iter().copied().zip(values).collect::<Vec<_>>())
            }
        };
        let step = Self::with(table, change.rows.filter.clone(), set, |expr| {
            expr.fill(params, now);
            expr.answer(answers);
        });
        (!step.needs_session()).then_some(step)
    }

    /// Sets columns, or deletes the row, whatever is in it.
    pub fn unconditional(table: &Arc<Table>, set: Option<Vec<(usize, Expr)>>) -> Self {
        Self::with(table, None, set, |_| ())
    }

    /// Whether it deletes the row.
    pub fn is_deletion(&self) -> bool {
        self.set.is_none()
    }

    /// Leaves the row as it is, if it has these values in an index.
    ///
    /// It isn't about the constraints of the table, which an old row may break as long as they are new.
    pub fn nothing_if(table: &Table, index: &TableIndex, values: &[Value]) -> Self {
        let mut table = table.clone();
        table.checks.clear();
        let filter = select::has_entry(index, values);
        Self::with(&Arc::new(table), filter, Some(Vec::new()), |_| ())
    }

    /// What `ON CONFLICT DO UPDATE` does if `new` is in conflict with a row.
    pub fn on_conflict(
        table: &Arc<Table>,
        set: &[(usize, Expr)],
        filter: Option<&Expr>,
        (params, now, answers): (&[Value], &Value, &Answers),
        new: &[Value],
    ) -> Self {
        let first = table.columns.len() + 1;
        let set = Some(set.to_vec());
        Self::with(table, filter.cloned(), set, |expr| {
            expr.fill(params, now);
            expr.answer(answers);
            expr.visit(&mut |e| {
                if let Expr::Column(index) = e
                    && let Some(index) = index.checked_sub(first)
                {
                    *e = Expr::Const(new[index].clone());
                }
            });
        })
    }

    /// `fill` puts in what is the same for all rows.
    fn with(
        table: &Arc<Table>,
        filter: Option<Expr>,
        set: Option<Vec<(usize, Expr)>>,
        fill: impl Fn(&mut Expr),
    ) -> Self {
        let mut step = Self {
            table: table.clone(),
            filter,
            set,
            reads: Vec::new(),
        };
        let values = step.set.iter_mut().flatten().map(|(_, value)| value);
        for expr in step.filter.iter_mut().chain(values) {
            fill(expr);
            step.reads.extend(expr.columns());
        }
        step
    }

    pub fn filter(&self) -> Option<&Expr> {
        self.filter.as_ref()
    }

    /// Whether shards must not do it, because it needs to know all tables, or because it can hold up others for long.
    pub fn needs_session(&self) -> bool {
        let values = self.set.iter().flatten().map(|(_, value)| value);
        let checks = self.table.checks.iter().map(|check| &check.condition);
        let generated = self
            .table
            .generated()
            .map(|(_, generated)| &generated.value);
        let checks = checks.chain(generated);
        let mut exprs = self.filter.iter().chain(values).chain(checks);
        exprs.any(|e| e.looks_up() || e.can_take_long())
    }

    /// Whether it can move a row to another key or set a foreign key.
    pub fn sets_keys(&self) -> bool {
        let mut targets = self.set.iter().flatten().map(|(target, _)| target);
        targets.any(|target| self.table.is_special(*target))
    }

    /// The bytes that it takes in a message, or `None` if it is too large to send along.
    pub fn len(&self) -> Option<usize> {
        postcard::serialize_with_flavor(self, Length(0)).ok()
    }

    /// The work of computing the change of a row, see [`MAX_WORK`]. An expression can name a long text
    /// many times, even if little comes out.
    pub(super) fn work_before(&self, old: &[Value]) -> usize {
        let read = self.reads.iter().filter_map(|index| old.get(*index));
        read.map(length).sum()
    }

    /// The work of making a row with these values.
    fn work_after(&self, new: &[Value]) -> usize {
        let values: usize = new.iter().map(|value| 8 + length(value)).sum();
        values + self.work_of_checks(new)
    }

    /// The work of looking whether a row meets the conditions of its table, and of working out its other columns.
    pub(super) fn work_of_checks(&self, new: &[Value]) -> usize {
        let generated = self.table.generated();
        let generated = generated.flat_map(|(_, generated)| generated.value.columns());
        let read = self.table.checks.iter().flat_map(|check| &check.reads);
        let read = read.copied().chain(generated);
        read.filter_map(|index| new.get(index)).map(length).sum()
    }

    /// All the work with a row that a shard does for this step.
    pub fn work(&self, old: &[Value], new: Option<&[Value]>) -> usize {
        self.work_before(old) + new.map_or(0, |new| self.work_after(new))
    }

    #[cfg(test)]
    pub fn of(table: Arc<Table>, filter: Option<Expr>, set: Option<Vec<(usize, Expr)>>) -> Self {
        Self {
            table,
            filter,
            set,
            reads: Vec::new(),
        }
    }

    /// Adds these amounts to whole numbers in a row, if one of them isn't less than a limit.
    #[cfg(test)]
    pub fn adding(columns: usize, amounts: &[(usize, i64)], at_least: (usize, i64)) -> Self {
        use super::expr::{ArithOp, CompareOp};
        use super::value::Type::Int8;
        use crate::numbers::TableNumber;
        let number = |n| Box::new(Expr::Const(Value::Int(n)));
        let column = |index| Box::new(Expr::Column(index));
        let sum = |index, n| Expr::Arith(ArithOp::Add, column(index), number(n), Int8);
        let set = amounts.iter().map(|(index, n)| (*index, sum(*index, *n)));
        let (index, limit) = at_least;
        let filter = Expr::Compare(CompareOp::GreaterOrEqual, column(index), number(limit));
        Self {
            table: Arc::new(Table::of_numbers(TableNumber::new(4), columns)),
            filter: Some(filter),
            set: Some(set.collect()),
            reads: Vec::new(),
        }
    }

    /// The same step in a table with a `CHECK`.
    #[cfg(test)]
    pub fn with_check(mut self, sql: &str) -> Self {
        use super::catalog::Check;
        use super::plan::check_condition;
        let condition = check_condition(&self.table, sql).unwrap();
        let check = Check::new("c".into(), sql.into(), condition);
        Arc::make_mut(&mut self.table).checks.push(check);
        self
    }

    /// The new values of a row, or `None` within if the row goes away. `None` if the change is not
    /// about this row.
    pub fn apply(
        &self,
        old: &[Value],
        posted_at: Option<Time>,
    ) -> Result<Option<Option<Vec<Value>>>, SqlError> {
        let row = |index: usize| match old.get(index) {
            Some(value) => value.clone(),
            None => posted_at.map_or(Value::Null, |at| Value::Int(at.get() as i64)),
        };
        if let Some(filter) = &self.filter
            && !filter.holds(&row)?
        {
            return Ok(None);
        }
        let Some(set) = &self.set else {
            return Ok(Some(None));
        };
        let mut new = old.to_vec();
        for (index, value) in set {
            new[*index] = self.table.check(*index, value.eval(&row)?)?;
        }
        self.table.finish_row(&mut new)?;
        Ok(Some(Some(new)))
    }
}

/// Counts the bytes of a message up to [`MAX_STEP`], so that the values of a large subquery aren't all gone
/// through for every row.
struct Length(usize);

impl postcard::ser_flavors::Flavor for Length {
    type Output = usize;

    fn try_extend(&mut self, data: &[u8]) -> postcard::Result<()> {
        self.0 += data.len();
        match self.0 <= MAX_STEP {
            true => Ok(()),
            false => Err(postcard::Error::SerializeBufferFull),
        }
    }

    fn try_push(&mut self, byte: u8) -> postcard::Result<()> {
        self.try_extend(&[byte])
    }

    fn finalize(self) -> postcard::Result<usize> {
        Ok(self.0)
    }
}

/// Changes a stored row in several steps, and returns its new stored form, or `None` within if it
/// is deleted. Returns `None` if not all of the steps can be made.
///
/// Shards call this, so it must not take long and must not panic.
pub(crate) fn work_out<'a>(
    steps: impl Iterator<Item = Option<&'a Step>>,
    stored: &[u8],
    posted_at: Time,
) -> Option<Option<Arc<[u8]>>> {
    let work = || {
        let mut posted_at = Some(posted_at);
        let mut row: Option<Vec<Value>> = None;
        let mut done = 0;
        for step in steps {
            let step = step?;
            let old = match row.take() {
                Some(row) => row,
                // Only the first step sees the time. After that, the row is the transaction's own.
                None => step.table.decode_row(stored)?,
            };
            // The row can be much larger than when the transaction read it. If it isn't, this must not
            // refuse what the session has allowed, because that would happen again every time.
            done += step.work_before(&old);
            if done > 2 * MAX_WORK {
                return None;
            }
            match step.apply(&old, posted_at.take()).ok()?? {
                Some(new) => {
                    done += step.work_after(&new);
                    row = Some(new);
                }
                // Nothing can change a deleted row, so this was the last step.
                None => return Some(None),
            }
        }
        Some(Some(encode_row(&row?)))
    };
    // The client can still find out what is wrong by running the statement again.
    catch_unwind(AssertUnwindSafe(work)).ok().flatten()
}

/// The most bytes that a [`Step`] can take in a message.
const MAX_STEP: usize = 64 << 10;

/// The most work that a transaction can leave to the shards, as the bytes of the steps and rows that
/// they have to go through. More than that would hold up others. Rows can grow until the commit, so a
/// shard does up to twice as much for one.
pub(super) const MAX_WORK: usize = 4 << 20;

/// The bytes of a value that can be long, or 0 for others.
pub(super) fn length(value: &Value) -> usize {
    match value {
        Value::Text(text) => text.len(),
        Value::Bytea(bytes) => bytes.len(),
        Value::Jsonb(json) => json.as_str().len(),
        Value::Numeric(n) => n.as_bigint_and_scale().0.bits() as usize / 8,
        Value::Array(items) => items.iter().map(|item| 9 + length(item)).sum(),
        _ => 0,
    }
}

/// The rows of ordinary tables that a transaction has written and not committed yet.
#[derive(Default)]
pub(crate) struct OwnRows {
    rows: Undo<BTreeMap<RowKey, OwnRow>>,
    /// What it changes about the tables at the commit, and the tables as they are after that.
    changed: Option<(Pending, Arc<Catalog>)>,
    /// The open rows that the current statement has looked at.
    looked_at: Mutex<Vec<RowKey>>,
    /// Those that its subqueries have looked at.
    kept: Mutex<Vec<RowKey>>,
    /// What the connection knows about sequences. `None` if no statement of a client reads these rows.
    pub(super) numbers: Option<Arc<Numbers>>,
    /// When everything is read as of, with `REPEATABLE READ`.
    pub as_of: Option<Arc<Pin>>,
    /// Where it has looked for rows as of then, with `SERIALIZABLE`.
    pub looks: Option<Arc<Looks>>,
    /// Whether it has read system tables with new tables in them. Then its rows can have the numbers of these.
    /// Its copies share this, because statements read from them too.
    has_shown_new: Arc<AtomicBool>,
    /// How much work it has left to the shards so far, see [`MAX_WORK`].
    work: usize,
    /// The size of all rows that were put here, also of those that later ones have replaced.
    bytes: usize,
}

/// How [`OwnRows`] were at a savepoint.
pub(crate) struct OwnMark {
    rows: usize,
    changed: Option<(Pending, Arc<Catalog>)>,
    looked_at: Vec<RowKey>,
    kept: Vec<RowKey>,
    work: usize,
    bytes: usize,
}

fn copy_of(rows: &Mutex<Vec<RowKey>>) -> Vec<RowKey> {
    let rows = rows.lock().unwrap_or_else(PoisonError::into_inner);
    rows.clone()
}

impl Clone for OwnRows {
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            changed: self.changed.clone(),
            looked_at: Mutex::new(copy_of(&self.looked_at)),
            kept: Mutex::new(copy_of(&self.kept)),
            numbers: self.numbers.clone(),
            as_of: self.as_of.clone(),
            looks: self.looks.clone(),
            has_shown_new: self.has_shown_new.clone(),
            work: self.work,
            bytes: self.bytes,
        }
    }
}

/// What a transaction has found with a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Version {
    /// A row with this posting time.
    PostedAt(Time),
    /// No row.
    Missing,
}

impl Version {
    /// As in a [`Write::ChangeRow`](crate::types::Write::ChangeRow).
    pub fn expected(self) -> Option<Time> {
        match self {
            Self::PostedAt(at) => Some(at),
            Self::Missing => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct OwnRow {
    /// The place of its write in the transaction.
    pub write: usize,
    /// The stored form of the row as it is now, or `None` if it is deleted.
    pub value: Option<Arc<[u8]>>,
    /// If its write is a [`Write::Update`], the version that `value` comes from. The shard will change
    /// whichever version it has, so the client must not get to know this one.
    ///
    /// [`Write::Update`]: crate::types::Write::Update
    pub open: Option<Version>,
}

impl OwnRows {
    /// Those of a transaction that has done nothing yet, on this connection.
    pub fn with(numbers: &Arc<Numbers>) -> Self {
        Self {
            numbers: Some(numbers.clone()),
            ..Self::default()
        }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Remembers how everything is now, for [`Self::go_back`].
    pub fn mark(&mut self) -> OwnMark {
        OwnMark {
            rows: self.rows.mark(),
            changed: self.changed.clone(),
            looked_at: copy_of(&self.looked_at),
            kept: copy_of(&self.kept),
            work: self.work,
            bytes: self.bytes,
        }
    }

    pub fn go_back(&mut self, mark: &OwnMark) {
        self.rows.go_back(mark.rows);
        self.changed = mark.changed.clone();
        self.looked_at = Mutex::new(mark.looked_at.clone());
        self.kept = Mutex::new(mark.kept.clone());
        self.work = mark.work;
        self.bytes = mark.bytes;
    }

    /// Forgets all marks.
    pub fn forget_marks(&mut self) {
        self.rows.forget();
    }

    /// How many changes it keeps because of the marks.
    pub fn noted(&self) -> usize {
        self.rows.noted()
    }

    /// The rows that had an [`OwnRow::open`] at a mark and don't have it now.
    pub fn closed_since(&self, mark: &OwnMark) -> HashSet<RowKey> {
        let mut seen = HashSet::new();
        // The first change of a row says how it was at the mark.
        let changes = self.rows.since(mark.rows).iter();
        let closed = changes.filter(|(key, old)| {
            let is_open = |row: &OwnRow| row.open.is_some();
            seen.insert(key)
                && old.as_ref().is_some_and(is_open)
                && !self.rows.get(key).is_some_and(is_open)
        });
        closed.map(|(key, _)| key.clone()).collect()
    }

    /// All tables as the transaction sees them.
    pub fn catalog(&self, db: &Database) -> Arc<Catalog> {
        let catalog = match &self.changed {
            Some((_, catalog)) => catalog.clone(),
            None => db.catalog(),
        };
        match &self.numbers {
            Some(numbers) => catalog.for_path(&numbers.path()),
            None => catalog,
        }
    }

    /// From now on, [`Self::catalog`] is the same until the transaction changes it. Returns `false` if it was already.
    pub fn hold_catalog(&mut self, db: &Database) -> bool {
        let is_first = self.changed.is_none();
        if is_first {
            self.changed = Some((Pending::default(), self.catalog(db)));
        }
        is_first
    }

    /// Undoes [`Self::hold_catalog`] after a statement that has changed nothing.
    pub fn let_go_of_catalog(&mut self) {
        self.changed = None;
    }

    /// Takes over the rights that others have changed since the transaction changed a table. Each statement begins with this.
    pub fn renew_rights(&mut self, db: &Database) {
        if let Some((_, catalog)) = &mut self.changed
            && let Some(newer) = catalog.with_rights_of(&db.catalog(), next_view())
        {
            *catalog = newer.into();
        }
    }

    /// Whether the commit will fail, because others have changed the tables, users or rights since the transaction did.
    pub fn is_too_old(&self, db: &Database) -> bool {
        let changed = self.changed.as_ref();
        changed.is_some_and(|(pending, catalog)| catalog.is_too_old(&db.catalog(), pending))
    }

    /// Must be called when the client can get to know the numbers of the tables in this catalog.
    pub fn shows(&self, catalog: &Catalog) {
        if catalog.new_number(0).is_some() {
            self.has_shown_new.store(true, Ordering::Relaxed);
        }
    }

    pub fn has_shown_new(&self) -> bool {
        self.has_shown_new.load(Ordering::Relaxed)
    }

    /// Whether the transaction makes, drops or alters tables.
    pub fn has_changed_tables(&self) -> bool {
        self.changed.is_some()
    }

    pub fn has_dropped(&self, table: &Table) -> bool {
        let changed = self.changed.as_ref();
        changed.is_some_and(|(pending, _)| pending.dropped.contains(&table.number))
    }

    /// Whether it gives the table another definition.
    pub fn has_altered(&self, table: &Table) -> bool {
        let changed = self.changed.as_ref();
        changed.is_some_and(|(pending, _)| pending.redefined.contains_key(&table.number))
    }

    /// The names that a table and its foreign key have after what the transaction has done to them, or `None` if it has
    /// dropped one of them. The table must be as it was before.
    pub fn still_refers(&self, table: &Table, reference: &Reference) -> Option<(Name, String)> {
        let changed = self.changed.as_ref().filter(|(pending, catalog)| {
            let number = &table.number;
            // A new table of the transaction can have the same number as this one.
            catalog.place_among_new(*number).is_none()
                && (pending.dropped.contains(number) || pending.redefined.contains_key(number))
        });
        let Some((_, catalog)) = changed else {
            return Some((table.name.clone(), reference.name.clone()));
        };
        // The other table can't have got another name, because the transaction has changed its rows.
        let mut referrers = catalog.referrers(&reference.table);
        let (table, reference) =
            referrers.find(|(t, r)| t.number == table.number && r.columns == reference.columns)?;
        Some((table.name.clone(), reference.name.clone()))
    }

    /// What it changes about the tables so far.
    pub fn pending(&self) -> Pending {
        let changed = self.changed.as_ref();
        changed.map_or_else(Pending::default, |(pending, _)| pending.clone())
    }

    /// `catalog` has the tables after all of `pending`.
    pub fn change_tables(&mut self, pending: Pending, catalog: Arc<Catalog>) {
        self.changed = Some((pending, catalog));
    }

    pub fn get(&self, key: &RowKey) -> Option<&OwnRow> {
        self.rows.get(key)
    }

    /// The same as [`Self::get`]. New rows often come in the order of their keys, and then this saves a search.
    pub fn get_for_new(&self, key: &RowKey) -> Option<&OwnRow> {
        match self.rows.last_key_value() {
            Some((last, _)) if last < key => None,
            _ => self.get(key),
        }
    }

    #[cfg(test)]
    pub fn first_key(&self) -> Option<&RowKey> {
        self.rows.keys().next()
    }

    /// Everything that a savepoint brings back.
    #[cfg(test)]
    pub fn state(&self) -> String {
        let lists = (copy_of(&self.looked_at), copy_of(&self.kept));
        let changed = self.changed.as_ref();
        let changed = changed.map(|(pending, all)| (pending, Arc::as_ptr(all)));
        format!(
            "{:?} {changed:?} {lists:?} {} {}",
            *self.rows, self.work, self.bytes
        )
    }

    /// About how much there is to read, or more.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn put(&mut self, key: RowKey, row: OwnRow) {
        self.bytes += key.key.len() + row.value.as_ref().map_or(0, |value| value.len());
        self.rows.insert(key, row);
    }

    /// Notes that a statement has used the contents of a row.
    pub fn look_at(&self, key: &RowKey, row: &OwnRow) {
        if row.open.is_some() {
            let looked_at = self.looked_at.lock();
            let mut looked_at = looked_at.unwrap_or_else(PoisonError::into_inner);
            looked_at.push(key.clone());
        }
    }

    /// The open rows that were looked at since the last call.
    pub fn take_looked_at(&mut self) -> HashSet<RowKey> {
        let looked_at = self.looked_at.get_mut();
        let looked_at = looked_at.unwrap_or_else(PoisonError::into_inner);
        looked_at.drain(..).collect()
    }

    /// What checks at the commit that nothing has changed where it has looked.
    pub fn writes_of_looks(&self) -> Vec<crate::types::Write> {
        match (&self.looks, &self.as_of) {
            (Some(looks), Some(pin)) => looks.writes(pin.time()),
            _ => Vec::new(),
        }
    }

    /// Notes the rows that were looked at in others.
    pub fn add_looks(&mut self, others: &mut Self) {
        for (to, from) in [
            (&mut self.looked_at, &mut others.looked_at),
            (&mut self.kept, &mut others.kept),
        ] {
            let to = to.get_mut().unwrap_or_else(PoisonError::into_inner);
            to.append(from.get_mut().unwrap_or_else(PoisonError::into_inner));
        }
    }

    /// Notes that all rows that were looked at so far matter for more than their own change.
    pub fn keep_looked_at(&self) {
        let mut looked_at = self
            .looked_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        kept.append(&mut looked_at);
    }

    /// The rows that [`Self::keep_looked_at`] was about since the last call.
    pub fn take_kept(&mut self) -> HashSet<RowKey> {
        let kept = self.kept.get_mut().unwrap_or_else(PoisonError::into_inner);
        kept.drain(..).collect()
    }

    fn has_room_for(&self, work: usize) -> bool {
        self.work + work <= MAX_WORK
    }

    /// Whether a shard can do this much more at the commit. If so, that counts.
    pub fn leave_to_shard(&mut self, work: usize) -> bool {
        // It would change a row that somebody else has changed since.
        if self.as_of.is_some() {
            return false;
        }
        let fits = self.has_room_for(work);
        if fits {
            self.work += work;
        }
        fits
    }

    /// The rows of one table whose keys are in a range, and only those at `place` if it is given.
    pub fn of<'a>(
        &'a self,
        table: &Table,
        place: Option<RowPlace>,
        range: &'a RowRange,
    ) -> impl Iterator<Item = (&'a RowKey, &'a OwnRow)> {
        let first = |table, place, key: &[u8]| RowKey {
            table,
            place,
            key: key.into(),
        };
        let number = table.number;
        let rows = match place {
            None => self.rows.range(
                first(number, RowPlace::new(0), &[])..first(number.next(), RowPlace::new(0), &[]),
            ),
            // There can be many small ranges.
            Some(place) => self.rows.range(first(number, place, &range.start)..),
        };
        let rows = rows.take_while(move |(key, _)| {
            place.is_none_or(|place| {
                (key.table, key.place) == (number, place)
                    && range.end.as_ref().is_none_or(|end| *key.key < **end)
            })
        });
        rows.filter(|(key, _)| range.contains(&key.key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_length_of_a_step_is_known_up_to_the_limit() {
        let table = Arc::new(Table::of_numbers(crate::numbers::TableNumber::new(4), 1));
        let step = |bytes: usize| {
            let text = Expr::Const(Value::Text("x".repeat(bytes)));
            Step::unconditional(&table, Some(vec![(0, text)]))
        };
        let encoded = |step: &Step| postcard::to_stdvec(step).unwrap().len();
        let rest = encoded(&step(MAX_STEP)) - MAX_STEP;
        for bytes in [0, 1_000, MAX_STEP - rest] {
            let step = step(bytes);
            assert_eq!(step.len(), Some(encoded(&step)));
        }
        assert_eq!(step(MAX_STEP - rest + 1).len(), None);
    }
}
