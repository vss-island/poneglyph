//! When undecided and posted transactions last needed a row to be there, because another row refers to it.
//!
//! Whoever deletes a row has looked for rows that refer to it, as of some time. A transaction that made one
//! after that time has checked that the row is there, see [`Write::Exists`](crate::types::Write::Exists), so
//! its shard knows, and refuses the deletion. The answer can be too late a time, but never too early.

use hashbrown::HashMap;

use crate::keyed::KeyMap;
use crate::numbers::{TableNumber, Time};
use crate::types::RowKey;

pub(crate) struct References {
    /// When the last transaction that needed the row was posted.
    rows: KeyMap<RowKey, Time>,
    /// The latest times that are not in `rows` any more, for each table.
    forgotten: HashMap<TableNumber, Time>,
    /// Nothing is known about the time up to here, because the log wasn't read from its beginning.
    unknown_until: Time,
}

impl References {
    /// With this many rows, all are forgotten.
    const MAX: usize = if cfg!(test) { 4 } else { 1 << 16 };

    pub fn new(unknown_until: Time) -> Self {
        Self {
            rows: KeyMap::new(),
            forgotten: HashMap::new(),
            unknown_until,
        }
    }

    pub fn add(&mut self, key: &RowKey, posted_at: Time) {
        if let Some(last) = self.rows.get_mut(key) {
            *last = posted_at.max(*last);
            return;
        }
        if self.rows.len() >= Self::MAX {
            for (key, at) in self.rows.drain() {
                let last = self.forgotten.entry(key.table).or_insert(at);
                *last = at.max(*last);
            }
        }
        self.rows.insert(key.clone(), posted_at);
    }

    /// No row that refers to this one was made after the returned time.
    pub fn last(&self, key: &RowKey) -> Time {
        let known = [self.rows.get(key), self.forgotten.get(&key.table)];
        let known = known.into_iter().flatten().copied();
        known.fold(self.unknown_until, Time::max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::numbers::RowPlace;

    fn key(table: u32, n: u8) -> RowKey {
        RowKey {
            table: TableNumber::new(table),
            place: RowPlace::new(0),
            key: [n].into(),
        }
    }

    #[test]
    fn a_forgotten_time_counts_for_the_whole_table() {
        let mut references = References::new(Time::new(10));
        references.add(&key(1, 1), Time::new(30));
        references.add(&key(1, 1), Time::new(20));
        references.add(&key(2, 1), Time::new(40));
        let last = |r: &References, table, n| r.last(&key(table, n)).get();
        assert_eq!(last(&references, 1, 1), 30);
        assert_eq!(last(&references, 1, 2), 10);
        for n in 2..=References::MAX as u8 {
            references.add(&key(2, n), Time::new(50));
        }
        assert_eq!(last(&references, 1, 1), 30);
        assert_eq!(last(&references, 1, 2), 30);
        assert_eq!(last(&references, 2, 1), 50);
        assert_eq!(last(&references, 3, 1), 10);
    }
}
