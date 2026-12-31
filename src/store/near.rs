//! Looks up many keys that often come one after another, as those of the rows of an index often do.

use super::{Direction, Keys, Scan, StorageError, Store};

/// For fewer keys, a scan isn't worth its start, which can read a block of each run.
const MIN_LOOKS: u32 = 8;
/// So many entries are passed on the way to the next key. Beyond that, a search is as fast.
const MAX_STEPS: u32 = 2;
/// How far keys may be apart from each other before it only searches. A key that isn't near adds two, one that is takes
/// one away.
const MAX_MISSES: u32 = 6;

pub(crate) struct Near<'a> {
    store: &'a Store,
    /// The range with all keys.
    keys: Keys,
    direction: Direction,
    /// It stands on the last key.
    scan: Option<Scan<'a>>,
    looks: u32,
    misses: u32,
}

impl<'a> Near<'a> {
    /// All keys have to be in this range. They are found quickly if they come in this direction.
    pub fn new(store: &'a Store, keys: Keys, direction: Direction) -> Self {
        Self {
            store,
            keys,
            direction,
            scan: None,
            looks: 0,
            misses: 0,
        }
    }

    /// Does the same as [`Store::look`].
    pub fn look<R>(
        &mut self,
        key: &[u8],
        take: impl FnOnce(&[u8]) -> R,
    ) -> Result<Option<R>, StorageError> {
        if self.looks < MIN_LOOKS || self.misses >= MAX_MISSES {
            self.looks = self.looks.saturating_add(1);
            return self.store.look(key, take);
        }
        if let Some(scan) = &mut self.scan {
            for _ in 0..MAX_STEPS {
                if !scan.next()? {
                    break;
                }
                if scan.key() == key {
                    self.misses = self.misses.saturating_sub(1);
                    return Ok(scan.value().map(take));
                }
            }
            self.scan = None;
            self.misses += 2;
            if self.misses >= MAX_MISSES {
                return self.store.look(key, take);
            }
        }
        let mut keys = self.keys.clone();
        match self.direction {
            Direction::Ascending => keys.start = key.to_vec(),
            Direction::Descending => keys.end = [key, &[0]].concat(),
        }
        let mut scan = self.store.scan_in(keys, self.direction)?;
        if !scan.next()? || scan.key() != key {
            return Ok(None);
        }
        let found = scan.value().map(take);
        self.scan = Some(scan);
        Ok(found)
    }
}
