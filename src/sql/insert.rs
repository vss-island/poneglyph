//! Turns an INSERT into rows.

use super::catalog::{Table, encode_row};
use super::error::SqlError;
use super::ledger_error;
use super::plan::Insert;
use super::select::subquery::Answers;
use super::value::Value;
use crate::shard::MAX_TRANSACTION;
use crate::types::{Reject, RowKey};
use std::sync::Arc;

pub(crate) struct NewRow {
    pub key: RowKey,
    /// The row as it is stored.
    pub stored: Arc<[u8]>,
    /// The values of all columns.
    pub values: Vec<Value>,
}

/// `found` has the rows of the query of `INSERT … SELECT`.
pub(crate) fn rows(
    insert: &Insert,
    params: &[Value],
    now: &Value,
    found: Vec<Vec<Value>>,
    answers: &Answers,
) -> Result<Vec<NewRow>, SqlError> {
    let table = &insert.table;
    let mut rows = Vec::new();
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
            values,
        };
        size += row.key.key.len() + row.stored.len();
        // A query can find far more than there is memory for.
        if size > MAX_TRANSACTION {
            return Err(ledger_error(Reject::TransactionTooLarge.into()));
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
    for exprs in exprs {
        let values = exprs.iter().map(|expr| {
            let mut expr = expr.clone();
            expr.fill(params, now);
            expr.answer(answers);
            expr.eval(&|_| unreachable!("VALUES has no columns"))
        });
        add(values.collect())?;
    }
    Ok(rows)
}

/// Describes a row for an error message, by its table and key.
pub(crate) fn describe_key(table: &Table, values: &[Value]) -> String {
    let names: Vec<_> = table.key.iter().map(|i| &*table.columns[*i].name).collect();
    let values: Vec<_> = table.key.iter().map(|i| values[*i].to_string()).collect();
    let (names, values) = (names.join(", "), values.join(", "));
    format!("\"{}\" ({names})=({values})", table.name)
}
