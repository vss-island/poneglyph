//! The newest entries, sorted in memory until they are written to a run.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::btree_map;
use std::ops::Bound;

const INLINE: usize = 30;

/// A key that needs no allocation of its own if it is short, as nearly all are. Those have zeros after their end.
#[derive(Clone, Debug)]
pub(super) enum Key {
    Inline(u8, [u8; INLINE]),
    Heap(Box<[u8]>),
}

impl Key {
    fn new(key: &[u8]) -> Self {
        if key.len() > INLINE {
            return Self::Heap(key.into());
        }
        let mut bytes = [0; INLINE];
        bytes[..key.len()].copy_from_slice(key);
        Self::Inline(key.len() as u8, bytes)
    }

    /// `None` for one that would need an allocation.
    fn short(key: &[u8]) -> Option<Self> {
        (key.len() <= INLINE).then(|| Self::new(key))
    }

    pub fn bytes(&self) -> &[u8] {
        match self {
            Self::Inline(len, bytes) => &bytes[..usize::from(*len)],
            Self::Heap(bytes) => bytes,
        }
    }
}

impl Borrow<[u8]> for Key {
    fn borrow(&self) -> &[u8] {
        self.bytes()
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.bytes() == other.bytes()
    }
}

impl Eq for Key {}

impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// The same order as that of the bytes. A search spends most of its time here.
impl Ord for Key {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        let (Self::Inline(len, a), Self::Inline(other_len, b)) = (self, other) else {
            return self.bytes().cmp(other.bytes());
        };
        // As numbers, both halves of a key can be compared at once.
        let first = |key: &[u8; INLINE]| key.first_chunk().map(|c| u128::from_be_bytes(*c));
        let last = |key: &[u8; INLINE]| key.last_chunk().map(|c| u128::from_be_bytes(*c));
        first(a)
            .cmp(&first(b))
            .then_with(|| last(a).cmp(&last(b)))
            // Only one of them ends with these zeros.
            .then_with(|| len.cmp(other_len))
    }
}

/// Where a value is in the arena.
#[derive(Clone, Copy, Debug)]
pub(super) struct Slot {
    start: u32,
    /// `DELETED` marks a deleted key.
    len: u32,
}

const DELETED: u32 = u32::MAX;

#[derive(Debug, Default)]
pub(super) struct Memtable {
    entries: BTreeMap<Key, Slot>,
    /// All values in the order they were written. One that was replaced stays until the end.
    arena: Vec<u8>,
    size: usize,
}

pub(super) type Range<'a> = btree_map::Range<'a, Key, Slot>;

impl Memtable {
    /// Writes a value, or deletes the key with `None`. Returns whether it replaced a value in this
    /// table.
    pub fn put(&mut self, key: &[u8], value: Option<&[u8]>) -> bool {
        let slot = match value {
            None => Slot {
                start: 0,
                len: DELETED,
            },
            Some(value) => {
                let start = u32::try_from(self.arena.len()).expect("the table is too big");
                self.arena.extend(value);
                let len = value.len() as u32;
                Slot { start, len }
            }
        };
        // Roughly what the tree itself needs for an entry.
        self.size += 64 + value.map_or(0, <[u8]>::len);
        if key.len() > INLINE {
            self.size += key.len();
        }
        let replaced = self.entries.insert(Key::new(key), slot);
        replaced.is_some_and(|old| old.len != DELETED)
    }

    /// `Some(None)` is a deleted key.
    pub fn get(&self, key: &[u8]) -> Option<Option<&[u8]>> {
        let slot = match Key::short(key) {
            Some(key) => self.entries.get(&key),
            None => self.entries.get(key),
        };
        slot.map(|slot| self.value(*slot))
    }

    pub fn value(&self, slot: Slot) -> Option<&[u8]> {
        let start = slot.start as usize;
        (slot.len != DELETED).then(|| &self.arena[start..start + slot.len as usize])
    }

    pub fn range(&self, range: (Bound<&[u8]>, Bound<&[u8]>)) -> Range<'_> {
        let short = |bound: Bound<&[u8]>| {
            Some(match bound {
                Bound::Included(key) => Bound::Included(Key::short(key)?),
                Bound::Excluded(key) => Bound::Excluded(Key::short(key)?),
                Bound::Unbounded => Bound::Unbounded,
            })
        };
        match (short(range.0), short(range.1)) {
            (Some(start), Some(end)) => self.entries.range::<Key, _>((start, end)),
            _ => self.entries.range::<[u8], _>(range),
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Bytes of memory, roughly.
    pub fn size(&self) -> usize {
        self.size
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_have_the_order_of_their_bytes() {
        let mut keys = vec![vec![]];
        for len in [1, 2, 13, 14, 15, 16, 17, 29, 30, 31, 40] {
            for last in [0, 1, 0x7f, 0x80, 0xff] {
                for others in [0, 1, 0xff] {
                    let mut key = vec![others; len];
                    key[len - 1] = last;
                    keys.push(key);
                }
            }
        }
        for a in &keys {
            for b in &keys {
                assert_eq!(Key::new(a).cmp(&Key::new(b)), a.cmp(b), "{a:?} {b:?}");
            }
        }
    }
}
