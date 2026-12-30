//! Turns an INSERT into rows.

use super::catalog::{Table, encode_row};
use super::error::{NamedRow, SqlError};
use super::expr::Expr;
use super::ledger_error;
use super::memory::{Reserved, size_of_values};
use super::plan::{Insert, MAX_CHANGED, OnConflict};
use super::select::subquery::Answers;
use super::value::Value;
use crate::shard::MAX_TRANSACTION;
use crate::types::{Reject, RowKey};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct NewRow {
    pub key: RowKey,
    /// The row as it is stored.
    pub stored: Arc<[u8]>,
    /// The values of all columns.
    pub values: Arc<[Value]>,
}

/// `found` has the rows of the query of `INSERT … SELECT`. What is kept of the new rows counts in `memory`, unless all
/// of them have to fit into the transaction.
pub(crate) fn rows(
    insert: &Insert,
    params: &[Value],
    now: &Value,
    found: Vec<Vec<Value>>,
    answers: &Answers,
    memory: &mut Reserved,
) -> Result<Vec<NewRow>, SqlError> {
    let table = &insert.table;
    let too_large = || ledger_error(Reject::TransactionTooLarge.into());
    // The query stops there, so there may be more.
    if found.len() > MAX_CHANGED {
        return Err(too_large());
    }
    // With ON CONFLICT, those that are there already may not be written.
    let writes_all = matches!(insert.on_conflict, OnConflict::Fail);
    let mut rows = Vec::with_capacity(insert.values.as_ref().map_or(found.len(), Vec::len));
    // What their writes take at least.
    let mut size = 0;
    let mut add = |values: Vec<Result<Value, SqlError>>| {
        let values = values.into_iter().enumerate();
        let values = values.map(|(index, value)| table.check(index, value?));
        let values = values.collect::<Result<Vec<_>, _>>()?;
        table.check_row(&values)?;
        let row = NewRow {
            key: table.row_key(&values),
            stored: encode_row(&values),
            values: values.into(),
        };
        // A query can find far more than there is memory for.
        let stored = row.key.key.len() + row.stored.len();
        size += stored;
        if !writes_all {
            memory.grow(size_of::<NewRow>() + stored + size_of_values(&row.values))?;
        } else if size > MAX_TRANSACTION {
            return Err(too_large());
        }
        rows.push(row);
        Ok(())
    };
    let Some(exprs) = &insert.values else {
        for row in found {
            add(row.into_iter().map(Ok).collect())?;
        }
        return Ok(rows);
    };
    let time = Value::Timestamptz(chrono::Utc::now().timestamp_micros());
    for exprs in exprs {
        let values = exprs.iter().map(|expr| {
            // Most are, above all with COPY.
            if let Expr::Const(value) = expr {
                return Ok(value.clone());
            }
            let mut expr = expr.clone();
            expr.fill_statement_time(&time);
            expr.fill(params, now);
            expr.answer(answers);
            expr.eval(&|_| unreachable!("VALUES has no columns"))
        });
        add(values.collect())?;
    }
    Ok(rows)
}

/// Describes a row for an error message, by its table and key.
pub(crate) fn describe_key(table: &Table, values: &[Value]) -> NamedRow {
    let names: Vec<_> = table.key.iter().map(|i| &*table.columns[*i].name).collect();
    let values: Vec<_> = table.key.iter().map(|i| values[*i].to_string()).collect();
    let (names, values) = (names.join(", "), values.join(", "));
    NamedRow::new(&table.name, &names, &values)
}
