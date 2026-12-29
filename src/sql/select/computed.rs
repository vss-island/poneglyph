//! The rows of `VALUES` and of functions in FROM.

use super::*;
use crate::sql::plan::{Computed, SetFunction, Source};

/// The most numbers that `generate_series` counts, because nothing can stop it.
const MAX_SERIES: i64 = 10_000_000;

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
                if part.add(&|i| row[i].clone())?.is_full() {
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
    match function {
        SetFunction::Nothing => {}
        SetFunction::Series => {
            let [Value::Int(first), Value::Int(last), Value::Int(step)] = args[..] else {
                return Ok(()); // One of them is null.
            };
            if step == 0 {
                let message = "step size cannot equal zero";
                return Err(SqlError::new(code::INVALID_PARAMETER, message));
            }
            let mut next = Some(first);
            let mut number = 0;
            while let Some(n) = next.filter(|n| if step > 0 { *n <= last } else { *n >= last }) {
                number += 1;
                if number > MAX_SERIES {
                    let message =
                        format!("generate_series can't return more than {MAX_SERIES} numbers");
                    return Err(SqlError::new(code::TOO_LARGE, message));
                }
                let row = |i| Value::Int(if i == 0 { n } else { number });
                if part.add(&row)?.is_full() {
                    break;
                }
                next = n.checked_add(step);
            }
        }
        SetFunction::Unnest => {
            let arrays = args.iter().map(|array| match array {
                Value::Array(items) => &items[..],
                _ => &[],
            });
            let arrays: Vec<_> = arrays.collect();
            let count = arrays.iter().map(|items| items.len()).max().unwrap_or(0);
            for index in 0..count {
                let row = |i: usize| match arrays.get(i) {
                    Some(items) => items.get(index).cloned().unwrap_or(Value::Null),
                    None => Value::Int(index as i64 + 1),
                };
                debug_assert!(is_numbered || part.select.tables[0].columns().len() == args.len());
                if part.add(&row)?.is_full() {
                    break;
                }
            }
        }
    }
    Ok(())
}
