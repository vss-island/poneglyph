//! The rows of `VALUES` and of functions in FROM.

use super::*;
use crate::sql::functions::shifted;
use crate::sql::interval::Interval;
use crate::sql::plan::{Computed, SetFunction, Source};

/// The most numbers that `generate_series` counts, because nothing can stop it.
const MAX_SERIES: usize = 10_000_000;

/// Adds the rows to the part until it has enough.
pub(super) fn run<S: Deref<Target = Select>>(
    computed: &Computed,
    part: &mut Part<S>,
) -> Result<(), SqlError> {
    let (function, args, is_numbered) = match &computed.source {
        Source::Values(rows) => {
            for row in rows {
                let row = row.iter().map(|e| e.eval(&no_columns));
                let row = row.collect::<Result<Vec<_>, _>>()?;
                if part.add(&|i: usize| row[i].clone())?.is_full() {
                    break;
                }
            }
            return Ok(());
        }
        Source::Function {
            function,
            args,
            is_numbered,
        } => (function, args, *is_numbered),
    };
    let args = args.iter().map(|e| e.eval(&no_columns));
    let args = args.collect::<Result<Vec<_>, _>>()?;
    let sets = Items::of_all(*function, &args)?;
    let count = sets.iter().map(Items::len).max().unwrap_or(0);
    for index in 0..count {
        check_series(index)?;
        let row = |i: usize| match sets.get(i) {
            Some(items) => items.get(index),
            None => Value::Int(index as i64 + 1),
        };
        debug_assert!(is_numbered || part.select.tables[0].columns().len() == sets.len());
        if part.add(&row)?.is_full() {
            break;
        }
    }
    Ok(())
}

/// Must be called before each row that functions return.
pub(super) fn check_series(index: usize) -> Result<(), SqlError> {
    if index < MAX_SERIES {
        return Ok(());
    }
    let message = format!("generate_series can't return more than {MAX_SERIES} numbers");
    Err(SqlError::new(code::TOO_LARGE, message))
}

/// What a function returns.
pub(super) enum Items<'a> {
    List(&'a [Value]),
    Position,
    /// The values of a column of these rows.
    Field(&'a [Value], usize),
    /// The first number, the step to the next one, how many there are, and what makes a value of one.
    Numbers(i64, i64, usize, fn(i64) -> Value),
    /// Moments whose distance isn't always the same, because it has months.
    Moments(Vec<Value>),
}

/// How many rows a function returns, if that is known before it runs.
pub(super) fn count(function: SetFunction, args: &[Expr]) -> Option<usize> {
    let args = args.iter().map(|e| e.constant()?.ok());
    let args = args.collect::<Option<Vec<_>>>()?;
    let sets = Items::of_all(function, &args).ok()?;
    sets.iter().map(Items::len).max()
}

impl<'a> Items<'a> {
    /// What the function returns for these arguments, with an own list for each column.
    fn of_all(function: SetFunction, args: &'a [Value]) -> Result<Vec<Self>, SqlError> {
        match function {
            SetFunction::Unnest => args
                .iter()
                .map(|array| Self::of(function, &[array]))
                .collect(),
            _ => {
                let args: Vec<_> = args.iter().collect();
                Ok(vec![Self::of(function, &args)?])
            }
        }
    }

    pub fn of(function: SetFunction, args: &[&'a Value]) -> Result<Self, SqlError> {
        Ok(match (function, args) {
            (SetFunction::Position, _) => Self::Position,
            (SetFunction::Unnest, [Value::Array(items)]) => Self::List(items),
            (SetFunction::Field(column), [Value::Array(rows)]) => Self::Field(rows, column),
            (SetFunction::Series, [Value::Int(first), Value::Int(last), Value::Int(step)]) => {
                if *step == 0 {
                    let message = "step size cannot equal zero";
                    return Err(SqlError::new(code::INVALID_PARAMETER, message));
                }
                Self::numbers(*first, *last, *step, Value::Int)
            }
            (SetFunction::Series, [first, last, Value::Interval(step)]) => {
                let (first, last, make) = match (first, last) {
                    (Value::Timestamp(first), Value::Timestamp(last)) => {
                        (*first, *last, Value::Timestamp as fn(i64) -> Value)
                    }
                    (Value::Timestamptz(first), Value::Timestamptz(last)) => {
                        (*first, *last, Value::Timestamptz as fn(i64) -> Value)
                    }
                    _ => return Ok(Self::List(&[])),
                };
                let direction = step.cmp(&Interval::default());
                if direction.is_eq() {
                    let message = "step size cannot equal zero";
                    return Err(SqlError::new(code::INVALID_PARAMETER, message));
                }
                let is_empty = first.cmp(&last) == direction;
                if !is_empty && args[..2].iter().any(|value| value.infinite().is_some()) {
                    return Err(SqlError::unsupported("a series that never ends"));
                }
                if step.months == 0
                    && let Some(step) = shifted(0, *step)
                {
                    return Ok(Self::numbers(first, last, step, make));
                }
                let mut moments = Vec::new();
                let mut at = first;
                while at == last || at.cmp(&last) != direction {
                    moments.push(make(at));
                    if moments.len() > MAX_SERIES {
                        break;
                    }
                    at = shifted(at, *step).ok_or_else(|| {
                        SqlError::new(code::DATETIME_OUT_OF_RANGE, "timestamp out of range")
                    })?;
                }
                Self::Moments(moments)
            }
            // One of the arguments is null, or there is never anything.
            _ => Self::List(&[]),
        })
    }

    fn numbers(first: i64, last: i64, step: i64, make: fn(i64) -> Value) -> Self {
        let distance = i128::from(last) - i128::from(first);
        let steps = distance / i128::from(step);
        // The sign is lost if there is less than one step.
        let is_empty = distance != 0 && (distance < 0) != (step < 0);
        let count = if is_empty { 0 } else { steps + 1 };
        // Nobody gets further than to the one that is too many, but a LIMIT can come before that.
        let count = count.min(MAX_SERIES as i128 + 1);
        Self::Numbers(first, step, count as usize, make)
    }

    pub fn len(&self) -> usize {
        match self {
            Self::List(items) | Self::Field(items, _) => items.len(),
            Self::Position => 0,
            Self::Numbers(_, _, count, _) => *count,
            Self::Moments(moments) => moments.len(),
        }
    }

    /// The value for this row. It is null if other functions return more rows.
    pub fn get(&self, index: usize) -> Value {
        match self {
            Self::List(items) => items.get(index).cloned().unwrap_or(Value::Null),
            Self::Field(rows, column) => match &rows[index] {
                Value::Array(row) => row[*column].clone(),
                _ => unreachable!("each of them is a row"),
            },
            Self::Position => Value::Int(index as i64 + 1),
            Self::Moments(moments) => moments.get(index).cloned().unwrap_or(Value::Null),
            Self::Numbers(first, step, count, make) if index < *count => {
                // The product can be too large for the type, but the sum isn't, so this comes out right.
                make(first.wrapping_add(step.wrapping_mul(index as i64)))
            }
            Self::Numbers(..) => Value::Null,
        }
    }
}
