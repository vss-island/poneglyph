//! The tables that take too long to read at once.

use super::*;
use std::sync::{PoisonError, RwLock};

/// The numbers of these tables, as far as somebody has noticed.
///
/// A query first tries to look at all shards at the same moment, because that is the fastest way for few rows. With many, it
/// has to begin again, so the next one that reads the whole table should know that.
#[derive(Default)]
pub(in crate::sql) struct LargeTables(RwLock<HashSet<TableNumber>>);

/// Tables that were dropped can be among them.
const MOST: usize = 10_000;

impl LargeTables {
    pub fn has(&self, table: TableNumber) -> bool {
        let tables = self.0.read().unwrap_or_else(PoisonError::into_inner);
        tables.contains(&table)
    }

    pub fn set(&self, table: TableNumber, is_large: bool) {
        if self.has(table) == is_large {
            return;
        }
        let mut tables = self.0.write().unwrap_or_else(PoisonError::into_inner);
        if !is_large {
            tables.remove(&table);
            return;
        }
        if tables.len() >= MOST {
            tables.clear();
        }
        tables.insert(table);
    }
}

/// Whether these scans read all rows of a table.
pub(super) fn reads_everything(scans: &[(ShardId, Arc<Scan>)]) -> bool {
    scans.len() > 1
        && scans.iter().all(|(_, scan)| {
            let is_limited = scan.needed.is_some() && scan.select.grouping.is_none();
            !is_limited && scan.accesses == [Access::Everything]
        })
}
