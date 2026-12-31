//! Columns whose values are worked out from others in the row, `GENERATED ALWAYS AS (…) STORED`.
//!
//! The values are stored, so nothing that reads a row needs to know about them. There is one exception: rows from before such
//! a column was added end without it. Its value is worked out whenever they are read.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::catalog::{Column, Default, Table};
use super::error::SqlError;
use super::expr::Expr;
use super::plan::Select;
use super::value::Value;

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

    /// Fails for a column that old rows don't have, because the shards only see what is stored.
    pub fn check_can_have_index(&self, column: usize) -> Result<(), SqlError> {
        if !self.is_added_later(column) {
            return Ok(());
        }
        let what = "an index of a generated column that was added to the table later";
        Err(SqlError::unsupported(what).hint("Make the column together with the table."))
    }

    /// The rows from before a column was added whose value doesn't fit into it.
    pub fn without_value(self: &Arc<Self>, column: usize) -> Option<Select> {
        let is_null = |e: Expr| Box::new(Expr::IsNull(e.into()));
        // An error in here is what the client has to know.
        let has_none = is_null(self.columns[column].generated()?.value.clone());
        let filter = Expr::And(Expr::Not(has_none).into(), is_null(Expr::Column(column)));
        Some(Select {
            filter: Some(filter),
            limit: Some(Expr::Const(Value::Int(1))),
            ..Select::simple(self, vec![Expr::Const(Value::Null)])
        })
    }

    /// Finishes a new row, whose other values have all been through [`Self::check`].
    pub fn finish_row(&self, row: &mut [Value]) -> Result<(), SqlError> {
        for (index, generated) in self.generated() {
            let value = generated.value.eval(&|i: usize| row[i].clone())?;
            row[index] = self.check_generated(index, value)?;
        }
        self.check_row(row)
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
