//! Rows that were replaced or deleted a short while ago.
//!
//! A read of several shards looks at all of them as of one time, and reaches each a moment later. If
//! a row has changed in between, the read has to get the row as it was. So a shard keeps what its
//! last changes replaced, up to a fixed amount of memory. A read that comes too late for that fails,
//! and has to start again with a new time.
//!
//! None of this is on disk. Reads don't survive a restart either.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::state::Row;
use crate::types::RowKey;

pub(crate) struct OldRows {
    /// What each change replaced, by its posting time.
    changes: BTreeMap<(u64, RowKey), Replaced>,
    /// The same keys the other way round.
    times: BTreeSet<(RowKey, u64)>,
    /// The latest posting time of a change that is not in `changes`.
    forgotten: u64,
    size: usize,
    max_size: usize,
}

struct Replaced {
    row: Row,
    /// Whether nothing came in its place.
    is_deleted: bool,
}

impl OldRows {
    /// Changes up to `forgotten` are not known.
    pub fn new(max_size: usize, forgotten: u64) -> Self {
        Self {
            changes: BTreeMap::new(),
            times: BTreeSet::new(),
            forgotten,
            size: 0,
            max_size,
        }
    }

    /// Notes that `row` was replaced or deleted at a time.
    pub fn add(&mut self, key: &RowKey, row: Row, at: u64, is_deleted: bool) {
        self.size += size(key, &row);
        self.times.insert((key.clone(), at));
        let replaced = Replaced { row, is_deleted };
        self.changes.insert((at, key.clone()), replaced);
        while self.size > self.max_size
            && let Some(((at, key), Replaced { row, .. })) = self.changes.pop_first()
        {
            self.size -= size(&key, &row);
            self.times.remove(&(key, at));
            self.forgotten = self.forgotten.max(at);
        }
    }

    /// Whether all changes after this time are still known.
    pub fn reach_back_to(&self, at: u64) -> bool {
        at >= self.forgotten
    }

    /// The rows of a table that were there at a time, but have changed since.
    pub fn at(&self, table: u32, at: u64) -> impl Iterator<Item = (&RowKey, &Row)> {
        let first = RowKey {
            table: 0,
            place: 0,
            key: Arc::from([]),
        };
        let after = at.checked_add(1).map(|after| (after, first));
        let changes = after.map(|after| self.changes.range(after..));
        let changes = changes.into_iter().flatten();
        changes
            .filter(move |((_, key), old)| key.table == table && old.row.posted_at <= at)
            .map(|((_, key), old)| (key, &old.row))
    }

    /// One row as in [`Self::at`].
    pub fn row_at(&self, key: &RowKey, at: u64) -> Option<&Row> {
        let from = (key.clone(), at.checked_add(1)?);
        let (found, changed_at) = self.times.range(from..).next()?;
        let row = &self.changes[&(*changed_at, found.clone())].row;
        (found == key && row.posted_at <= at).then_some(row)
    }

    /// Whether a row with this key may have been deleted after a time.
    pub fn may_be_deleted_since(&self, key: &RowKey, at: u64) -> bool {
        let later = (key.clone(), at)..=(key.clone(), u64::MAX);
        let mut later = self.times.range(later);
        !self.reach_back_to(at)
            || later.any(|(key, changed_at)| self.changes[&(*changed_at, key.clone())].is_deleted)
    }
}

/// Roughly the memory that an entry takes.
fn size(key: &RowKey, row: &Row) -> usize {
    200 + key.key.len() + row.value.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(table: u32, name: u8) -> RowKey {
        RowKey {
            table,
            place: 0,
            key: [name].into(),
        }
    }

    fn row(posted_at: u64) -> Row {
        Row {
            value: [posted_at as u8].into(),
            posted_at,
        }
    }

    #[test]
    fn each_time_has_the_row_that_was_there() {
        let mut old = OldRows::new(1 << 20, 3);
        let (a, b) = (key(1, 1), key(1, 2));
        old.add(&a, row(5), 10, false);
        old.add(&key(2, 1), row(1), 11, false);
        old.add(&a, row(10), 20, true);
        // It came back at 30.
        old.add(&a, row(30), 40, false);
        old.add(&b, row(2), 15, false);
        let at = |at| -> Vec<_> {
            old.at(1, at)
                .map(|(k, r)| (k.key[0], r.posted_at))
                .collect()
        };
        assert_eq!(at(4), [(2, 2)]);
        assert_eq!(at(9), [(1, 5), (2, 2)]);
        assert_eq!(at(10), [(2, 2), (1, 10)]);
        assert_eq!(at(20), []);
        assert_eq!(at(30), [(1, 30)]);
        assert_eq!(at(40), []);
        assert_eq!(at(u64::MAX), []);
        for time in 3..50 {
            for key in [&a, &b] {
                let one = old.at(1, time).find(|(k, _)| *k == key).map(|(_, r)| r);
                assert_eq!(old.row_at(key, time), one);
            }
        }
        assert_eq!(old.row_at(&a, u64::MAX), None);
        assert!(old.reach_back_to(3) && !old.reach_back_to(2));
        assert!(old.may_be_deleted_since(&a, 20) && !old.may_be_deleted_since(&a, 21));
        assert!(old.may_be_deleted_since(&b, 2) && !old.may_be_deleted_since(&b, 3));
    }

    #[test]
    fn the_oldest_changes_go_first() {
        let mut old = OldRows::new(1_000, 0);
        for at in 2..100 {
            old.add(&key(1, 1), row(at - 1), at, false);
        }
        assert!(old.changes.len() == old.times.len() && (2..=5).contains(&old.changes.len()));
        assert!(old.reach_back_to(98) && !old.reach_back_to(90));
        assert_eq!(old.row_at(&key(1, 1), 98), Some(&row(98)));
        old.max_size = 0;
        old.add(&key(1, 1), row(99), 100, true);
        assert!(old.changes.is_empty() && old.size == 0 && old.forgotten == 100);
    }
}
