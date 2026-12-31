//! Runs the subqueries of a statement and puts their results together.

use std::collections::VecDeque;
use std::time::Instant;

use super::dependent::check_time;
use super::*;
use crate::sql::expr::are_same_rows;
use crate::sql::plan::{Kept, Named, Step, SubqueryKind, With};

/// The results of all subqueries of a query.
#[derive(Default)]
pub(crate) struct Answers {
    /// `None` for those that depend on the row, which have a result for each.
    list: Vec<Option<Answer>>,
    /// What the values and sets take.
    _memory: Vec<Reserved>,
}

pub(crate) enum Answer {
    Value(Value),
    Set(Arc<ValueSet>),
    /// Postgres runs a subquery only when it needs the result. So it matters only then that it has failed.
    Failed(Box<SqlError>),
}

impl Answers {
    #[cfg(test)]
    pub fn of(list: Vec<Answer>) -> Self {
        Self {
            list: list.into_iter().map(Some).collect(),
            _memory: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    pub fn get(&self, index: usize) -> Option<&Answer> {
        self.list[index].as_ref()
    }
}

impl Answer {
    /// The memory that it takes.
    pub fn size(&self) -> usize {
        let elsewhere = match self {
            Self::Value(value) => size_of_values(std::slice::from_ref(value)),
            // The table can be half empty.
            Self::Set(set) => {
                let values = set.values.iter().chain(&set.incomplete);
                values
                    .map(|v| 2 * size_of_values(std::slice::from_ref(v)))
                    .sum()
            }
            // It can name a long text.
            Self::Failed(e) => size_of::<SqlError>() + e.message.len(),
        };
        size_of::<Self>() + elsewhere
    }
}

/// The values that `IN` looks for.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct ValueSet {
    /// Without null.
    values: HashSet<Value>,
    has_null: bool,
    /// Rows with a null in them, which can't be found by their values.
    incomplete: HashSet<Value>,
}

impl FromIterator<Value> for ValueSet {
    fn from_iter<I: IntoIterator<Item = Value>>(values: I) -> Self {
        let mut values: HashSet<_> = values.into_iter().collect();
        let has_null = values.remove(&Value::Null);
        Self {
            values,
            has_null,
            incomplete: HashSet::new(),
        }
    }
}

impl ValueSet {
    pub fn values(&self) -> &HashSet<Value> {
        &self.values
    }

    /// The same for the values of [`Expr::Row`]s.
    pub fn of_rows(rows: impl IntoIterator<Item = Value>) -> Self {
        let is_complete =
            |row: &Value| !matches!(row, Value::Array(items) if items.contains(&Value::Null));
        let (values, incomplete) = rows.into_iter().partition(is_complete);
        Self {
            values,
            has_null: false,
            incomplete,
        }
    }

    /// The result of `IN` for a row.
    pub fn contains_row(&self, items: Vec<Value>) -> Value {
        let row = Value::Array(items.into());
        let Value::Array(items) = &row else {
            unreachable!("it was just made");
        };
        if self.values.contains(&row) {
            return Value::Bool(true);
        }
        let is_open = |other: &Value| match other {
            Value::Array(others) => are_same_rows(items, others).is_none(),
            _ => unreachable!("all of them are rows"),
        };
        let is_open = self.incomplete.iter().any(is_open)
            || items.contains(&Value::Null) && self.values.iter().any(is_open);
        match is_open {
            true => Value::Null,
            false => Value::Bool(false),
        }
    }

    /// The result of `IN`, which is null if it isn't known.
    pub fn contains(&self, value: &Value) -> Value {
        if self.values.is_empty() && !self.has_null {
            Value::Bool(false)
        } else if value.is_null() {
            Value::Null
        } else if self.values.contains(value) {
            Value::Bool(true)
        } else if self.has_null {
            Value::Null
        } else {
            Value::Bool(false)
        }
    }
}

/// Runs the queries in the `WITH` of a query, and puts in their rows. Those that need something that isn't known
/// yet stay in it.
pub(super) fn run_with(
    db: &Database,
    select: &mut Select,
    own: &OwnRows,
    reading: Reading,
) -> Result<(), SqlError> {
    let mut rest = VecDeque::from(std::mem::take(&mut select.with));
    while let Some(mut with) = rest.pop_front() {
        // It can also read one before it that has to wait.
        if with.needs_outer() || with.waits() {
            select.with.push(with);
            continue;
        }
        let With {
            result,
            select: query,
            step,
        } = with;
        let output = match step {
            None => run_filled(db, query, None, Some(&db.join_memory), own, reading),
            Some(step) => {
                let most = select.needs_first_of(&result)?;
                repeat(db, (query, step), most, own, reading)
            }
        };
        let kept = match output {
            Ok(mut output) => {
                if let Some(memory) = &mut output.memory {
                    memory.shrink_to(usize::MAX);
                }
                Kept {
                    rows: Ok(output.rows),
                    _memory: output.memory,
                }
            }
            Err(e) if is_of_values(&e) => Kept {
                rows: Err(e),
                _memory: None,
            },
            Err(e) => return Err(e),
        };
        let kept = Arc::new(kept);
        select.fill_with(&result, &kept);
        for later in &mut rest {
            later.select.fill_with(&result, &kept);
            if let Some(step) = &mut later.step {
                step.select.fill_with(&result, &kept);
            }
        }
    }
    Ok(())
}

/// Runs a query that reads its own rows, until there are no new ones, or `most`.
fn repeat(
    db: &Database,
    (first, step): (Select, Step),
    most: Option<usize>,
    own: &OwnRows,
    reading: Reading,
) -> Result<Output, SqlError> {
    let started = Instant::now();
    let mut memory = db.join_memory.reserve(0)?;
    let mut known = HashSet::new();
    let mut rows = Vec::new();
    let mut next = first;
    loop {
        // Without those that are there already, there can be fewer.
        let of_these = most.filter(|_| step.is_all);
        let mut output = run_filled(db, next, of_these, Some(&db.join_memory), own, reading)?;
        if !step.is_all {
            let mut size = 0;
            output.rows.retain(|row| {
                let is_new = !known.contains(row);
                if is_new {
                    // The table can be half empty.
                    size += 2 * (size_of::<Vec<Value>>() + size_of_values(row));
                    known.insert(row.clone());
                }
                is_new
            });
            memory.grow(size)?;
        }
        if output.rows.is_empty() {
            break;
        }
        let size = |row: &Vec<Value>| size_of::<Vec<Value>>() + size_of_values(row);
        memory.grow(output.rows.iter().map(size).sum())?;
        rows.extend(output.rows.iter().cloned());
        if most.is_some_and(|most| rows.len() >= most) {
            break;
        }
        check_time(started, "a recursive query")?;
        let last = Arc::new(Kept {
            rows: Ok(output.rows),
            _memory: output.memory,
        });
        next = step.select.clone();
        next.fill_with(&step.last, &last);
    }
    // What the result depends on isn't only the rows that the statement itself has found.
    own.keep_looked_at();
    Ok(Output {
        rows,
        memory: Some(memory),
        ..Output::default()
    })
}

impl With {
    fn needs_outer(&mut self) -> bool {
        let step = self.step.as_mut();
        self.select.needs_outer() || step.is_some_and(|step| step.select.needs_outer())
    }

    /// Whether it reads one before it that hasn't run yet.
    fn waits(&mut self) -> bool {
        let step = self.step.as_mut();
        self.select.waits_for_with([])
            || step.is_some_and(|step| step.select.waits_for_with([step.last.clone()]))
    }
}

impl Select {
    /// How many rows of a query in its `WITH` are enough, if this only shows the first ones. So that one can go on for ever.
    fn needs_first_of(&self, of: &Arc<Named>) -> Result<Option<usize>, SqlError> {
        let [Relation::With(reader)] = &self.tables[..] else {
            return Ok(None);
        };
        let shows_all = Arc::ptr_eq(&reader.of, of)
            && self.filter.is_none()
            && self.grouping.is_none()
            && self.order.is_empty()
            && self.subqueries.is_empty();
        // A subquery has no result yet, and `nextval` must not run twice.
        let known = |e: &Option<Expr>| match e {
            None => Some(Ok(Value::Null)),
            Some(e) => e.constant(),
        };
        let (true, Some(limit), Some(offset)) =
            (shows_all, known(&self.limit), known(&self.offset))
        else {
            return Ok(None);
        };
        let offset = Bounds::offset(offset?)?;
        let limit = Bounds::limit(limit?)?;
        Ok(limit.map(|limit| limit.saturating_add(offset)))
    }
}

/// Runs the subqueries of a query that don't depend on its rows, and puts in their results. The others stay in
/// it, with new numbers.
pub(super) fn answer_alone(
    db: &Database,
    select: &mut Select,
    own: &OwnRows,
    reading: Reading,
) -> Result<Answers, SqlError> {
    let mut answers = Answers::default();
    let mut numbers = Vec::new();
    for mut query in std::mem::take(&mut select.subqueries) {
        numbers.push(select.subqueries.len());
        // A value of the row around `select` may not be known yet either.
        let is_unknown = |e: &Expr| e.has(|e| matches!(e, Expr::Column(_) | Expr::Outer(_)));
        if query.args.iter().any(is_unknown) || query.select.waits_for_with([]) {
            select.subqueries.push(query);
            answers.list.push(None);
            continue;
        }
        let args = query.args.iter().map(|e| e.eval(&no_columns));
        let args = args.collect::<Result<Vec<_>, _>>()?;
        query.select.fill_outer(&args);
        let (answer, memory) = answer_one(db, query.select, query.kind, own, reading)?;
        answers._memory.extend(memory);
        answers.list.push(Some(answer));
    }
    if answers.is_empty() {
        return Ok(answers);
    }
    // What the result depends on isn't only the rows that the statement itself has found.
    own.keep_looked_at();
    select.visit(|e| {
        e.answer(&answers);
        e.visit(&mut |e| {
            if let Expr::Subquery(index) | Expr::InSubquery(_, index) = e {
                *index = numbers[*index];
            }
        });
    });
    Ok(answers)
}

/// Runs one subquery. Also returns the memory of the result.
pub(super) fn answer_one(
    db: &Database,
    select: Select,
    kind: SubqueryKind,
    own: &OwnRows,
    reading: Reading,
) -> Result<(Answer, Option<Reserved>), SqlError> {
    let output = run_filled(db, select, kind.most(), Some(&db.join_memory), own, reading);
    let (rows, memory) = match output {
        Ok(output) => (Ok(output.rows), output.memory),
        Err(e) => (Err(e), None),
    };
    Ok((to_answer(rows, kind)?, memory))
}

/// Whether something is wrong with the values, and not with the database.
pub(in crate::sql) fn is_of_values(e: &SqlError) -> bool {
    e.code.starts_with("21") || e.code.starts_with("22")
}

/// Turns the rows of a subquery into its result.
pub(super) fn to_answer(
    rows: Result<Vec<Vec<Value>>, SqlError>,
    kind: SubqueryKind,
) -> Result<Answer, SqlError> {
    let rows = match rows {
        Err(e) if is_of_values(&e) => return Ok(Answer::Failed(Box::new(e))),
        rows => rows?,
    };
    if kind == SubqueryKind::Table {
        let rows = rows.into_iter().map(|row| Value::Array(row.into()));
        return Ok(Answer::Value(Value::Array(rows.collect())));
    }
    let mut values = rows.into_iter().map(|mut row| row.pop());
    Ok(match kind {
        SubqueryKind::Exists => Answer::Value(Value::Bool(values.next().is_some())),
        SubqueryKind::Value => {
            let value = values.next().flatten().unwrap_or(Value::Null);
            if values.next().is_some() {
                let message = "more than one row returned by a subquery used as an expression";
                return Ok(Answer::Failed(Box::new(SqlError::new(
                    code::CARDINALITY,
                    message,
                ))));
            }
            Answer::Value(value)
        }
        SubqueryKind::Set => Answer::Set(Arc::new(values.flatten().collect())),
        SubqueryKind::Rows => Answer::Set(Arc::new(ValueSet::of_rows(values.flatten()))),
        SubqueryKind::Array => Answer::Value(Value::array(values.flatten().collect())?),
        SubqueryKind::Table => unreachable!("it was made above"),
    })
}

impl SubqueryKind {
    /// How many rows are enough to know the result. One row more shows that there are too many.
    pub(super) fn most(self) -> Option<usize> {
        match self {
            Self::Value => Some(2),
            Self::Exists => Some(1),
            Self::Set | Self::Rows | Self::Array | Self::Table => None,
        }
    }
}
