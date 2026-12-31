//! Columns whose values are worked out from others in the row, `GENERATED ALWAYS AS (…) STORED`.
//!
//! The values are stored, so nothing that reads a row needs to know about them. There is one exception: rows from before such
//! a column was added end without it. Its value is worked out whenever they are read.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::catalog::{Column, Default, Table, TableIndex};
use super::error::SqlError;
use super::expr::Expr;
use super::plan::{Select, without_table};
use super::value::Value;
use crate::indexes::Known;

/// How the value of a column is made from others.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Generated {
    /// The expression as SQL, which is what is stored.
    pub sql: String,
    /// The same with the places of the columns.
    pub value: Expr,
    /// The columns that it reads.
    pub reads: Vec<usize>,
}

impl Generated {
    /// One whose columns nobody has looked for yet.
    pub fn unresolved(sql: String) -> Self {
        Self::new(sql, Expr::Const(Value::Null))
    }

    pub fn new(sql: String, value: Expr) -> Self {
        let mut reads = value.columns();
        reads.sort_unstable();
        reads.dedup();
        Self { sql, value, reads }
    }
}

impl Column {
    pub fn generated(&self) -> Option<&Generated> {
        match &self.default {
            Some(Default::Generated(generated)) => Some(generated),
            _ => None,
        }
    }
}

impl Table {
    /// The columns that are worked out, with their places.
    pub fn generated(&self) -> impl Iterator<Item = (usize, &Generated)> {
        let columns = self.columns.iter().enumerate();
        columns.filter_map(|(index, column)| Some((index, column.generated()?)))
    }

    /// Those that are worked out from this column.
    pub fn generated_from(&self, column: usize) -> impl Iterator<Item = (usize, &Generated)> {
        self.generated()
            .filter(move |(_, generated)| generated.reads.contains(&column))
    }

    /// Whether there can be rows without this column, although it has a value there.
    pub fn is_added_later(&self, column: usize) -> bool {
        let column = &self.columns[column];
        column.missing.is_some() && column.generated().is_some()
    }

    /// The hidden columns that indexes need, see `src/sql/plan/computed_index.rs`.
    pub fn computed(&self) -> impl Iterator<Item = (usize, &Generated)> {
        self.generated()
            .filter(|(index, _)| self.columns[*index].is_dropped())
    }

    /// Drops the others of these columns.
    pub fn keep_computed(&mut self, is_used: impl Fn(usize) -> bool) {
        for (index, column) in self.columns.iter_mut().enumerate() {
            if column.is_dropped() && column.generated().is_some() && !is_used(index) {
                column.drop();
            }
        }
    }

    /// What a shard has to know for an index.
    pub fn known_by(&self, index: &TableIndex) -> Known {
        let only = index.only.map(|column| column as u16);
        let mut needed = index.columns.iter().chain(&index.only);
        if !needed.any(|column| self.is_added_later(*column)) {
            let missing = index.columns.iter().filter_map(|column| {
                let missing = self.columns[*column].missing.as_ref()?;
                Some((*column as u16, missing))
            });
            return Known::new(only, missing);
        }
        // Only what says how to work out the values.
        let mut table = Self {
            checks: Vec::new(),
            references: Vec::new(),
            about: Arc::default(),
            ..self.clone()
        };
        for column in &mut table.columns {
            // A shard doesn't know what the table is called.
            let sql = column.generated().and_then(|g| without_table(&g.sql).ok());
            column.default = sql.map(|sql| Default::Generated(Generated::unresolved(sql)));
        }
        Known::with_table(only, &table.encode())
    }

    /// The rows whose value doesn't fit into a column that was added, or that an index now needs. With `only`, just those
    /// with `true` in that column count.
    pub fn without_value(self: &Arc<Self>, column: usize, only: Option<usize>) -> Option<Select> {
        let is_null = |e: Expr| Box::new(Expr::IsNull(e.into()));
        // An error in here is what the client has to know.
        let has_none = is_null(self.columns[column].generated()?.value.clone());
        let mut filter = Expr::And(Expr::Not(has_none).into(), is_null(Expr::Column(column)));
        if let Some(only) = only {
            // Nothing is worked out for the other rows, whatever the filter is taken apart into.
            let when = (Expr::Column(only), filter);
            filter = Expr::Case(vec![when], Expr::Const(Value::Bool(false)).into());
        }
        Some(Select {
            filter: Some(filter),
            limit: Some(Expr::Const(Value::Int(1))),
            ..Select::simple(self, vec![Expr::Const(Value::Null)])
        })
    }

    /// Finishes a new row, whose other values have all been through [`Self::check`].
    pub fn finish_row(&self, row: &mut [Value]) -> Result<(), SqlError> {
        let mut failed = Vec::new();
        for (index, generated) in self.generated() {
            let value = generated.value.eval(&|i: usize| row[i].clone());
            row[index] = match value.and_then(|value| self.check_generated(index, value)) {
                Ok(value) => value,
                Err(error) if self.columns[index].is_dropped() => {
                    failed.push((index, error));
                    Value::Null
                }
                Err(error) => return Err(error),
            };
        }
        for (column, error) in failed {
            if self.needs_computed(column, row) {
                return Err(error);
            }
        }
        self.check_row(row)
    }

    /// Whether a row has to have a value in this hidden column. An index with `WHERE` doesn't need one for the rows that it
    /// leaves out, so an expression can fail for them. The column then has a null.
    fn needs_computed(&self, column: usize, row: &[Value]) -> bool {
        let has_it = |i: &&TableIndex| i.only == Some(column) || i.columns.contains(&column);
        let mut indexes = self.indexes.iter().filter(has_it).peekable();
        let is_in = |only: usize| only == column || row[only] == Value::Bool(true);
        indexes.peek().is_none() || indexes.any(|index| index.only.is_none_or(is_in))
    }

    /// Puts in what a stored row doesn't have, because it ends before the column of this place.
    pub(super) fn work_out_missing(
        &self,
        from: usize,
        is_read: impl Fn(usize) -> bool,
        row: &mut [Value],
    ) {
        for (index, generated) in self.generated() {
            if index < from || !is_read(index) {
                continue;
            }
            let value = generated.value.eval(&|i: usize| row[i].clone());
            // Adding the column has failed if there was such a row. One that somebody inserted at the same moment has none.
            let value = value.and_then(|value| self.columns[index].check(value));
            row[index] = value.unwrap_or(Value::Null);
        }
    }

    /// Marks also what is needed to work out the marked columns that a stored row may not have.
    pub fn mark_needed(&self, reads: &mut [bool]) {
        for (index, generated) in self.generated() {
            if self.is_added_later(index) && reads.get(index) == Some(&true) {
                for needed in &generated.reads {
                    reads[*needed] = true;
                }
            }
        }
    }
}
