//! Turns an INSERT into rows.

use super::catalog::{Table, TableId, encode_row};
use super::error::SqlError;
use super::plan::Insert;
use super::value::Value;
use crate::types::RowKey;
use std::sync::Arc;

pub(crate) struct NewRow {
    pub key: RowKey,
    /// The row as it is stored.
    pub stored: Arc<[u8]>,
    /// The values of all columns.
    pub values: Vec<Value>,
}

pub(crate) fn rows(
    insert: &Insert,
    params: &[Value],
    now: &Value,
) -> Result<Vec<NewRow>, SqlError> {
    let table = &insert.table;
    let TableId::User(number) = table.id else {
        unreachable!("nobody can write to {}", table.name);
    };
    let mut rows = Vec::new();
    for exprs in &insert.rows {
        let mut values = Vec::new();
        for expr in exprs {
            let mut expr = expr.clone();
            expr.fill(params, now);
            let value = expr.eval(&|_| unreachable!("VALUES has no columns"))?;
            let value = table.check(values.len(), value)?;
            values.push(value);
        }
        rows.push(NewRow {
            key: table.row_key(number, &values),
            stored: encode_row(&values),
            values,
        });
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
