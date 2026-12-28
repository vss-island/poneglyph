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
use crate::store::Direction;
use crate::types::{RowKey, RowRange};

pub(crate) struct OldRows {
    /// What each change replaced, by its posting time.
    changes: BTreeMap<(u64, RowKey), Replaced>,
    /// The same keys the other way round.
    times: BTreeSet<(InStore, u64)>,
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

/// A key in the order in which the store has the rows: by table, then by the bytes.
type InStore = (u32, Arc<[u8]>, u16);

fn in_store(key: &RowKey) -> InStore {
    (key.table, key.key.clone(), key.place)
}

fn row_key((table, key, place): &InStore) -> RowKey {
    RowKey {
        table: *table,
        place: *place,
        key: key.clone(),
    }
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
        self.times.insert((in_store(key), at));
        let replaced = Replaced { row, is_deleted };
        self.changes.insert((at, key.clone()), replaced);
        while self.size > self.max_size
            && let Some(((at, key), Replaced { row, .. })) = self.changes.pop_first()
        {
            self.size -= size(&key, &row);
            self.times.remove(&(in_store(&key), at));
            self.forgotten = self.forgotten.max(at);
        }
    }

    /// Whether all changes after this time are still known.
    pub fn reach_back_to(&self, at: u64) -> bool {
        at >= self.forgotten
    }

    /// The first key in a range of a table, or the last one if it goes backwards, whose row has changed
    /// at any time that is still known.
    pub fn next_key(&self, table: u32, range: &RowRange, direction: Direction) -> Option<RowKey> {
        let from = |table: u32, key: &[u8]| ((table, key.into(), 0), 0);
        let end = match &range.end {
            Some(end) => from(table, end),
            None => from(table + 1, &[]),
        };
        let mut times = self.times.range(from(table, &range.start)..end);
        let (key, _) = match direction {
            Direction::Ascending => times.next(),
            Direction::Descending => times.next_back(),
        }?;
        Some(row_key(key))
    }

    /// The row that was there at a time, if it has changed since.
    pub fn row_at(&self, key: &RowKey, at: u64) -> Option<&Row> {
        let from = (in_store(key), at.checked_add(1)?);
        let (found, changed_at) = self.times.range(from..).next()?;
        if *found != in_store(key) {
            return None;
        }
        let row = &self.changes[&(*changed_at, key.clone())].row;
        (row.posted_at <= at).then_some(row)
    }

    /// Whether a row with this key may have been deleted after a time.
    pub fn may_be_deleted_since(&self, key: &RowKey, at: u64) -> bool {
        let later = (in_store(key), at)..=(in_store(key), u64::MAX);
        let mut later = self.times.range(later);
        !self.reach_back_to(at)
            || later.any(|(_, changed_at)| self.changes[&(*changed_at, key.clone())].is_deleted)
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
        // All keys that it finds, one after another.
        let keys = |start: &[u8], end: Option<&[u8]>, direction| {
            let (start, end) = (start.into(), end.map(<[u8]>::to_vec));
            let mut range = RowRange { start, end };
            let mut keys = Vec::new();
            while let Some(key) = old.next_key(1, &range, direction) {
                range = range.beyond(&key.key, direction);
                keys.push(key);
            }
            keys
        };
        let up = Direction::Ascending;
        let all = keys(&[], None, up);
        assert_eq!(all, [a.clone(), b.clone()]);
        assert_eq!(
            keys(&[], None, Direction::Descending),
            [b.clone(), a.clone()]
        );
        // Parts of it.
        assert_eq!(keys(&[2], None, up), std::slice::from_ref(&b));
        assert_eq!(keys(&[], Some(&[2]), up), std::slice::from_ref(&a));
        assert_eq!(keys(&[1], Some(&[1, 0]), up), std::slice::from_ref(&a));
        assert_eq!(keys(&[3], Some(&[4]), up), []);
        assert_eq!(keys(&[2], Some(&[2]), up), []);
        let at = |at| -> Vec<_> {
            let rows = all
                .iter()
                .filter_map(|k| Some((k.key[0], old.row_at(k, at)?)));
            rows.map(|(k, row)| (k, row.posted_at)).collect()
        };
        assert_eq!(at(4), [(2, 2)]);
        assert_eq!(at(9), [(1, 5), (2, 2)]);
        assert_eq!(at(10), [(1, 10), (2, 2)]);
        assert_eq!(at(20), []);
        assert_eq!(at(30), [(1, 30)]);
        assert_eq!(at(40), []);
        assert_eq!(at(u64::MAX), []);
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
