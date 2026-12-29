//! Runs the subqueries of a statement and puts their results together.

use super::*;
use crate::sql::plan::{Subquery, SubqueryKind};

/// The results of all subqueries of a query.
#[derive(Default)]
pub(crate) struct Answers {
    list: Vec<Answer>,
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
            list,
            _memory: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    pub fn get(&self, index: usize) -> &Answer {
        &self.list[index]
    }
}

/// The values that `IN` looks for.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct ValueSet {
    /// Without null.
    values: HashSet<Value>,
    has_null: bool,
}

impl FromIterator<Value> for ValueSet {
    fn from_iter<I: IntoIterator<Item = Value>>(values: I) -> Self {
        let mut values: HashSet<_> = values.into_iter().collect();
        let has_null = values.remove(&Value::Null);
        Self { values, has_null }
    }
}

impl ValueSet {
    pub fn values(&self) -> &HashSet<Value> {
        &self.values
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

/// Runs the subqueries of a statement that isn't a SELECT itself. All of them see the same moment.
pub(in crate::sql) fn answer(
    db: &Database,
    subqueries: &[Subquery],
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<Answers, SqlError> {
    if subqueries.is_empty() {
        return Ok(Answers::default());
    }
    try_readings(db, Kind::AsOfOneTime, |reading| {
        let mut subqueries = subqueries.to_vec();
        for subquery in &mut subqueries {
            subquery.select.fill(params, now);
        }
        answer_at(db, subqueries, own, reading)
    })
}

pub(super) fn answer_at(
    db: &Database,
    subqueries: Vec<Subquery>,
    own: &OwnRows,
    reading: Reading,
) -> Result<Answers, SqlError> {
    let mut answers = Answers::default();
    let is_empty = subqueries.is_empty();
    for Subquery { select, kind } in subqueries {
        // One row more shows that there are too many.
        let most = match kind {
            SubqueryKind::Value => Some(2),
            SubqueryKind::Exists => Some(1),
            SubqueryKind::Set => None,
        };
        let output = run_filled(db, select, most, Some(&db.join_memory), own, reading);
        let answer = output.and_then(|output| {
            let mut values = output.rows.into_iter().map(|mut row| row.pop());
            Ok(match kind {
                SubqueryKind::Exists => Answer::Value(Value::Bool(values.next().is_some())),
                SubqueryKind::Value => {
                    let value = values.next().flatten().unwrap_or(Value::Null);
                    if values.next().is_some() {
                        let message =
                            "more than one row returned by a subquery used as an expression";
                        return Err(SqlError::new(code::CARDINALITY, message));
                    }
                    answers._memory.extend(output.memory);
                    Answer::Value(value)
                }
                SubqueryKind::Set => {
                    answers._memory.extend(output.memory);
                    Answer::Set(Arc::new(values.flatten().collect()))
                }
            })
        });
        answers.list.push(match answer {
            // Something is wrong with the values, and not with the database.
            Err(e) if e.code.starts_with("21") || e.code.starts_with("22") => {
                Answer::Failed(Box::new(e))
            }
            answer => answer?,
        });
    }
    if !is_empty {
        // What the result depends on isn't only the rows that the statement itself has found.
        own.keep_looked_at();
    }
    Ok(answers)
}
