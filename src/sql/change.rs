//! UPDATE and DELETE, and the rows that a transaction has changed so far.
//!
//! A statement first reads the rows that it changes. Each write then says which version of the row
//! it is about, and the ledger refuses the transaction if there is another one by the time it
//! commits.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::catalog::{Table, TableId};
use super::error::SqlError;
use super::plan::{Change, MAX_CHANGED};
use super::select;
use super::value::Value;
use super::{Database, ledger_error};
use crate::types::{Reject, RowKey};

/// A row that an UPDATE or DELETE has found.
pub(crate) struct Found {
    pub old: Vec<Value>,
    /// `None` if it is to be deleted.
    pub new: Option<Vec<Value>>,
    /// The posting time of the row, or `None` if this transaction has written it.
    pub posted_at: Option<u64>,
}

/// Finds the rows that a statement changes. `own` has the earlier changes of the transaction.
pub(crate) fn find(
    db: &Database,
    change: &Change,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<Vec<Found>, SqlError> {
    let columns = &change.table.columns;
    let rows = select::run(db, &change.rows, params, now, own)?;
    if rows.len() > MAX_CHANGED {
        return Err(ledger_error(Reject::TransactionTooLarge.into()));
    }
    let found = rows.into_iter().map(|mut old| {
        let mut values = old.split_off(columns.len()).into_iter();
        let posted_at = match values.next() {
            Some(Value::Int(at)) => Some(at as u64),
            _ => None,
        };
        let mut new = None;
        if let Some(targets) = &change.set {
            let new = new.insert(old.clone());
            for (index, value) in targets.iter().zip(values) {
                new[*index] = change.table.check(*index, value)?;
            }
        }
        Ok(Found {
            old,
            new,
            posted_at,
        })
    });
    found.collect()
}

/// The rows of ordinary tables that a transaction has written and not committed yet.
#[derive(Default)]
pub(crate) struct OwnRows(BTreeMap<RowKey, OwnRow>);

pub(crate) struct OwnRow {
    /// The place of its write in the transaction.
    pub write: usize,
    /// The stored form of the row as it is now, or `None` if it is deleted.
    pub value: Option<Arc<[u8]>>,
}

impl OwnRows {
    pub fn get(&self, key: &RowKey) -> Option<&OwnRow> {
        self.0.get(key)
    }

    pub fn put(&mut self, key: RowKey, row: OwnRow) {
        self.0.insert(key, row);
    }

    /// The rows of one table.
    pub fn of<'a>(&'a self, table: &Table) -> impl Iterator<Item = (&'a RowKey, &'a OwnRow)> {
        let first = |table| RowKey {
            table,
            place: 0,
            key: Arc::from([]),
        };
        let rows = match table.id {
            TableId::User(number) => Some(self.0.range(first(number)..first(number + 1))),
            _ => None,
        };
        rows.into_iter().flatten()
    }
}
