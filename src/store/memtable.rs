//! The newest entries, sorted in memory until they are written to a run.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::btree_map;
use std::ops::Bound;

const INLINE: usize = 30;

/// A key that needs no allocation of its own if it is short, as nearly all are.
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

impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        self.bytes().cmp(other.bytes())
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
        self.entries.get(key).map(|slot| self.value(*slot))
    }

    pub fn value(&self, slot: Slot) -> Option<&[u8]> {
        let start = slot.start as usize;
        (slot.len != DELETED).then(|| &self.arena[start..start + slot.len as usize])
    }

    pub fn range(&self, range: (Bound<&[u8]>, Bound<&[u8]>)) -> Range<'_> {
        self.entries.range::<[u8], _>(range)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Bytes of memory, roughly.
    pub fn size(&self) -> usize {
        self.size
    }
}
