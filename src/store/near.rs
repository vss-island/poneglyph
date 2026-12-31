//! Looks up many keys or ranges that often come one after another, as the keys of the rows of an index often do.

use super::{Direction, Keys, Scan, StorageError, Store};

/// For fewer keys, a scan isn't worth its start, which can read a block of each run.
const MIN_LOOKS: u32 = 8;
/// So many entries are passed on the way to the next key. Beyond that, a search is as fast.
const MAX_STEPS: u32 = 2;
/// The same between two ranges, where a search takes longer.
const MAX_STEPS_BETWEEN: u32 = 8;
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

/// Reads several ranges of keys. If the next one is near, it goes on from where it is. In descending order it never does.
pub(crate) struct NearRanges<'a> {
    store: &'a Store,
    /// All ranges end here or before.
    end: Vec<u8>,
    direction: Direction,
    scan: Option<Scan<'a>>,
    /// Whether the scan stands on an entry behind the last range.
    is_ahead: bool,
    /// Whether the scan goes on after the range.
    is_wide: bool,
    range: Keys,
    misses: u32,
}

impl<'a> NearRanges<'a> {
    pub fn new(store: &'a Store, end: Vec<u8>, direction: Direction) -> Self {
        Self {
            store,
            end,
            direction,
            scan: None,
            is_ahead: false,
            is_wide: false,
            range: Keys {
                start: Vec::new(),
                end: Vec::new(),
            },
            misses: 0,
        }
    }

    /// Goes to the start of a range. `is_last` says that there is no other one after it.
    pub fn go_to(&mut self, range: Keys, is_last: bool) -> Result<(), StorageError> {
        let is_after = self.is_wide && range.start >= self.range.end;
        self.range = range;
        if is_after && self.scan.is_none() {
            return Ok(()); // There is nothing behind the last range.
        }
        if let Some(scan) = self.scan.as_mut().filter(|_| is_after && self.is_ahead) {
            for step in 0..=MAX_STEPS_BETWEEN {
                if *scan.key() >= *self.range.start {
                    self.misses = self.misses.saturating_sub(1);
                    return Ok(());
                }
                if step < MAX_STEPS_BETWEEN && !scan.next()? {
                    (self.scan, self.is_ahead) = (None, false);
                    return Ok(());
                }
            }
            self.misses += 2;
        }
        self.is_ahead = false;
        self.is_wide =
            !is_last && self.direction == Direction::Ascending && self.misses < MAX_MISSES;
        let mut keys = self.range.clone();
        if self.is_wide {
            keys.end.clone_from(&self.end);
        }
        self.scan = Some(self.store.scan_in(keys, self.direction)?);
        Ok(())
    }

    /// Moves to the next entry of the range. Returns false at its end.
    pub fn next(&mut self) -> Result<bool, StorageError> {
        let Some(scan) = &mut self.scan else {
            return Ok(false);
        };
        if !std::mem::take(&mut self.is_ahead) && !scan.next()? {
            self.scan = None;
            return Ok(false);
        }
        self.is_ahead = self.is_wide && *scan.key() >= *self.range.end;
        Ok(!self.is_ahead)
    }

    pub fn key(&self) -> &[u8] {
        self.standing().key()
    }

    /// `None` if the entry was deleted.
    pub fn value(&self) -> Option<&[u8]> {
        self.standing().value()
    }

    fn standing(&self) -> &Scan<'a> {
        self.scan.as_ref().expect("it stands on an entry")
    }
}
