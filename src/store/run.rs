//! A run: one immutable file of sorted entries (see `docs/store-format.md`).
//!
//! Entries are in blocks of about 8 KiB. The first keys of all blocks and a Bloom filter are kept in
//! memory, so a lookup reads at most one block, and usually none if the key isn't there.

use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, PoisonError, RwLock};

use super::cache::{Cache, Counted};
use super::scan::Keys;
use crate::log::LogIdentity;
use crate::storage::{Directory, StorageError, StoredFile};

const MAGIC: [u8; 8] = *b"PONEGRUN";
const BLOCK_SIZE: usize = 8 << 10;
/// Blocks are handed to the operating system in pieces of this size.
const WRITE_SIZE: usize = 256 << 10;
/// A sync writes at most this much, so that no single one takes long.
const SYNC_SIZE: usize = 4 << 20;
const TRAILER_LEN: usize = 48;
/// In the trailer if the filter has the beginnings of keys, too. Older versions wrote a zero.
const WITH_BEGINNINGS: u32 = 1;

/// What filters know about a key.
#[derive(Clone, Copy)]
pub(crate) struct Filtered {
    /// The part that says whether the key itself can be there, or `None` if it is never looked up by itself.
    pub one: fn(&[u8]) -> Option<&[u8]>,
    /// The beginning by which ranges of such keys are looked up, or `None` if they aren't.
    pub beginning: fn(&[u8]) -> Option<&[u8]>,
}

impl Filtered {
    /// The beginning that all keys in a range have, if filters know it.
    pub fn shared<'a>(&self, keys: &'a Keys) -> Option<&'a [u8]> {
        let beginning = (self.beginning)(&keys.start)?;
        let all = Keys::with_prefix(beginning);
        (keys.end <= all.end).then_some(beginning)
    }
}

pub(super) fn file_name(number: u64) -> String {
    format!("{number:08}.run")
}

/// Makes the checksum of a part of a file depend on the file and the position. So a block that ends
/// up in the wrong place counts as damaged.
fn checksum(identity: &LogIdentity, number: u64, offset: u64, bytes: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&identity.database.to_le_bytes());
    hasher.update(&identity.shard.0.to_le_bytes());
    hasher.update(&number.to_le_bytes());
    hasher.update(&offset.to_le_bytes());
    hasher.update(bytes);
    hasher.finalize()
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn put_varint(out: &mut Vec<u8>, mut n: usize) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn varint(bytes: &[u8], at: &mut usize) -> usize {
    let mut n = 0;
    let mut shift = 0;
    loop {
        let byte = bytes[*at];
        *at += 1;
        n |= usize::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return n;
        }
        shift += 7;
    }
}

/// A Bloom filter whose bits for one key are all in the same 64 bytes.
#[derive(Debug)]
struct Filter {
    words: Vec<u64>,
}

const WORDS_PER_GROUP: usize = 8;

impl Filter {
    const BITS_PER_KEY: usize = 10;
    const PROBES: u32 = 6;

    fn new(keys: usize) -> Self {
        let groups = (keys * Self::BITS_PER_KEY).div_ceil(512).max(1);
        Self {
            words: vec![0; groups * WORDS_PER_GROUP],
        }
    }

    /// Part of the file format, so it can't change.
    fn hash(key: &[u8]) -> u64 {
        let mix = |h: u64| (h ^ (h >> 32)).wrapping_mul(0x9fb2_1c65_1e98_df25);
        let mut hash = mix(key.len() as u64 + 1);
        for chunk in key.chunks(8) {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            hash = mix(hash ^ u64::from_le_bytes(word));
        }
        mix(hash) ^ (hash >> 29)
    }

    /// The group of a hash, and the bits in it.
    fn places(&self, hash: u64) -> (usize, impl Iterator<Item = (usize, u64)> + use<>) {
        let groups = (self.words.len() / WORDS_PER_GROUP) as u64;
        let group = (((hash >> 32) * groups) >> 32) as usize * WORDS_PER_GROUP;
        let (first, step) = (hash as u32, (hash as u32).rotate_left(15) | 1);
        let bits = (0..Self::PROBES).map(move |i| {
            let bit = first.wrapping_add(step.wrapping_mul(i)) >> 23;
            ((bit / 64) as usize, 1 << (bit % 64))
        });
        (group, bits)
    }

    fn add(&mut self, hash: u64) {
        let (group, bits) = self.places(hash);
        for (word, bit) in bits {
            self.words[group + word] |= bit;
        }
    }

    fn may_contain(&self, hash: u64) -> bool {
        let (group, mut bits) = self.places(hash);
        bits.all(|(word, bit)| self.words[group + word] & bit != 0)
    }
}

/// For [`Run::may_contain`].
pub(super) fn hash_of(part: &[u8]) -> u64 {
    Filter::hash(part)
}

/// Where each block is, and a key that separates it from the block before it.
#[derive(Debug, Default)]
struct Index {
    /// The start of each block, and the end of the last one.
    offsets: Vec<u64>,
    /// All separators, one after another. Each is after every key of the block before, and not after
    /// the first key of its own block.
    separators: Vec<u8>,
    ends: Vec<usize>,
}

impl Index {
    fn len(&self) -> usize {
        self.ends.len()
    }

    fn push(&mut self, offset: u64, separator: &[u8]) {
        self.offsets.push(offset);
        self.separators.extend(separator);
        self.ends.push(self.separators.len());
    }

    fn separator(&self, block: usize) -> &[u8] {
        let start = block.checked_sub(1).map_or(0, |b| self.ends[b]);
        &self.separators[start..self.ends[block]]
    }

    /// The only block that can have this key. Keys before the first block count to it.
    fn find(&self, key: &[u8]) -> usize {
        let (mut low, mut high) = (0, self.len());
        while high - low > 1 {
            let middle = low + (high - low) / 2;
            if self.separator(middle) <= key {
                low = middle;
            } else {
                high = middle;
            }
        }
        low
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for block in 0..self.len() {
            let len = self.offsets[block + 1] - self.offsets[block];
            out.extend((len as u32).to_le_bytes());
            let separator = self.separator(block);
            out.extend((separator.len() as u32).to_le_bytes());
            out.extend(separator);
        }
        out
    }

    fn decode(mut input: &[u8]) -> Option<Self> {
        let mut index = Self::default();
        let mut offset = 0;
        while !input.is_empty() {
            let (head, rest) = input.split_at_checked(8)?;
            let (separator, rest) = rest.split_at_checked(u32_at(head, 4) as usize)?;
            index.push(offset, separator);
            offset += u64::from(u32_at(head, 0));
            input = rest;
        }
        index.offsets.push(offset);
        Some(index)
    }
}

/// Writes a run. Keys must come in ascending order, each once.
pub(super) struct RunWriter {
    file: StoredFile,
    identity: LogIdentity,
    pub number: u64,
    /// Finished blocks that are not in the file yet.
    buffer: Vec<u8>,
    unsynced: usize,
    /// The end of the last finished block.
    offset: u64,
    block: Vec<u8>,
    /// Where each entry of the block starts.
    starts: Vec<u32>,
    last_key: Vec<u8>,
    index: Index,
    filter: Filter,
    filtered: Filtered,
    cache: &'static Cache,
    /// Those of the last key, and of the last beginning.
    last_hashes: [Option<u64>; 2],
    filter_keys: u64,
    is_empty: bool,
}

impl RunWriter {
    /// `filter_keys` is the most keys that the filter will have to hold.
    pub fn new(
        directory: &dyn Directory,
        identity: LogIdentity,
        number: u64,
        filter_keys: usize,
        filtered: Filtered,
        cache: &'static Cache,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            file: directory.create(&file_name(number))?,
            identity,
            number,
            buffer: Vec::new(),
            unsynced: 0,
            offset: 0,
            block: Vec::new(),
            starts: Vec::new(),
            last_key: Vec::new(),
            index: Index::default(),
            filter: Filter::new(filter_keys),
            filtered,
            cache,
            last_hashes: [None; 2],
            filter_keys: 0,
            is_empty: true,
        })
    }

    /// `None` marks a deleted key. Returns the bytes that the entry takes.
    pub fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<usize, StorageError> {
        debug_assert!(self.is_empty || *self.last_key < *key);
        if self.block.is_empty() {
            // As short as possible, because all separators are kept in memory.
            let same = key.iter().zip(&self.last_key).take_while(|(a, b)| a == b);
            let len = same.count() + 1;
            self.index.push(self.offset, &key[..len.min(key.len())]);
        }
        let start = self.block.len();
        self.starts.push(start as u32);
        put_varint(&mut self.block, key.len());
        put_varint(&mut self.block, value.map_or(0, |v| v.len() + 1));
        self.block.extend(key);
        self.block.extend(value.unwrap_or_default());
        self.last_key.clear();
        self.last_key.extend(key);
        self.is_empty = false;
        let parts = [(self.filtered.one)(key), (self.filtered.beginning)(key)];
        for (part, last) in parts.into_iter().zip(&mut self.last_hashes) {
            if let Some(hash) = part.map(Filter::hash)
                && last.replace(hash) != Some(hash)
            {
                self.filter.add(hash);
                self.filter_keys += 1;
            }
        }
        let len = self.block.len() - start;
        if self.block.len() + 4 * self.starts.len() >= BLOCK_SIZE {
            self.end_block()?;
        }
        Ok(len)
    }

    fn end_block(&mut self) -> Result<(), StorageError> {
        for start in &self.starts {
            self.block.extend(start.to_le_bytes());
        }
        self.block.extend((self.starts.len() as u32).to_le_bytes());
        let crc = checksum(&self.identity, self.number, self.offset, &self.block);
        self.block.extend(crc.to_le_bytes());
        self.offset += self.block.len() as u64;
        self.buffer.append(&mut self.block);
        self.starts.clear();
        if self.buffer.len() >= WRITE_SIZE {
            self.write()?;
        }
        Ok(())
    }

    fn write(&mut self) -> Result<(), StorageError> {
        self.file.append(&self.buffer)?;
        self.unsynced += self.buffer.len();
        self.buffer.clear();
        if self.unsynced >= SYNC_SIZE {
            self.file.sync()?;
            self.unsynced = 0;
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.is_empty
    }

    /// Returns the run once all of it is on disk. Its name may not be yet.
    pub fn finish(mut self) -> Result<Run, StorageError> {
        if !self.block.is_empty() {
            self.end_block()?;
        }
        self.index.offsets.push(self.offset);
        let index = self.index.encode();
        let filter: Vec<u8> = self
            .filter
            .words
            .iter()
            .flat_map(|w| w.to_le_bytes())
            .collect();
        let filter_at = self.offset + index.len() as u64;
        let sum = |offset, bytes: &[u8]| checksum(&self.identity, self.number, offset, bytes);

        let mut trailer = Vec::with_capacity(TRAILER_LEN);
        trailer.extend(MAGIC);
        trailer.extend((index.len() as u64).to_le_bytes());
        trailer.extend((filter.len() as u64).to_le_bytes());
        trailer.extend(self.filter_keys.to_le_bytes());
        trailer.extend(sum(self.offset, &index).to_le_bytes());
        trailer.extend(sum(filter_at, &filter).to_le_bytes());
        trailer.extend(WITH_BEGINNINGS.to_le_bytes());
        let trailer_at = filter_at + filter.len() as u64;
        trailer.extend(sum(trailer_at, &trailer).to_le_bytes());

        self.buffer.extend(index);
        self.buffer.extend(filter);
        self.buffer.extend(trailer);
        self.write()?;
        self.file.sync()?;
        Ok(Run {
            is_damaged: AtomicBool::new(false),
            number: self.number,
            identity: self.identity,
            file: self.file,
            len: trailer_at + TRAILER_LEN as u64,
            slots: empty_slots(self.index.len()),
            cache: self.cache,
            index: self.index,
            filter: self.filter,
            filter_keys: self.filter_keys,
            has_beginnings: true,
        })
    }
}

/// Makes the file of a run say that its filter doesn't know the beginnings of keys, like those of older versions.
#[cfg(test)]
pub(super) fn remove_beginnings(file: &mut [u8], identity: LogIdentity, number: u64) {
    let at = file.len() - TRAILER_LEN;
    file[at + 40..at + 44].fill(0);
    let sum = checksum(&identity, number, at as u64, &file[at..at + 44]);
    file[at + 44..].copy_from_slice(&sum.to_le_bytes());
}

/// Where a run keeps a block, see [`Cache`].
#[derive(Default)]
struct Slot {
    block: RwLock<Option<Arc<Block>>>,
    was_used: AtomicBool,
}

fn empty_slots(count: usize) -> Box<[Slot]> {
    std::iter::repeat_with(Slot::default).take(count).collect()
}

/// Whether the blocks that are read stay in memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Keep {
    Yes,
    /// The run is read once, to write another one.
    No,
}

pub(super) struct Run {
    pub number: u64,
    identity: LogIdentity,
    file: StoredFile,
    /// The length of the file.
    pub len: u64,
    index: Index,
    /// Those of its blocks that are in memory.
    slots: Box<[Slot]>,
    cache: &'static Cache,
    filter: Filter,
    pub filter_keys: u64,
    /// Whether the filter knows the beginnings of keys. Those of older versions don't.
    pub has_beginnings: bool,
    /// Set once a part of it could not be read as it was written.
    is_damaged: AtomicBool,
}

impl Run {
    pub fn open(
        directory: &dyn Directory,
        identity: LogIdentity,
        number: u64,
        expected_len: u64,
        cache: &'static Cache,
    ) -> Result<Self, StorageError> {
        let damaged = |detail: &str| StorageError::CorruptStore {
            file: file_name(number),
            detail: detail.into(),
        };
        let file = match directory.open(&file_name(number)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(damaged("it is missing"));
            }
            other => other?,
        };
        let len = file.len()?;
        if len != expected_len || len < TRAILER_LEN as u64 {
            return Err(damaged("it has the wrong length"));
        }
        let trailer_at = len - TRAILER_LEN as u64;
        let mut trailer = [0; TRAILER_LEN];
        file.read_exact_at(trailer_at, &mut trailer)?;
        let sum = |offset, bytes: &[u8]| checksum(&identity, number, offset, bytes);
        if trailer[..8] != MAGIC
            || u32_at(&trailer, TRAILER_LEN - 4) != sum(trailer_at, &trailer[..TRAILER_LEN - 4])
        {
            return Err(damaged("its last part is damaged"));
        }
        let (index_len, filter_len) = (u64_at(&trailer, 8), u64_at(&trailer, 16));
        let filter_at = trailer_at - filter_len;
        let index_at = filter_at - index_len;
        let read = |offset, len: u64, crc| {
            let mut bytes = vec![0; len as usize];
            file.read_exact_at(offset, &mut bytes)?;
            if sum(offset, &bytes) != crc {
                return Err(damaged("its index is damaged"));
            }
            Ok(bytes)
        };
        let index = read(index_at, index_len, u32_at(&trailer, 32))?;
        let index = Index::decode(&index).ok_or_else(|| damaged("its index can't be read"))?;
        let filter = read(filter_at, filter_len, u32_at(&trailer, 36))?;
        let words = filter.as_chunks().0.iter();
        let words = words.map(|w| u64::from_le_bytes(*w)).collect();
        Ok(Self {
            is_damaged: AtomicBool::new(false),
            number,
            identity,
            len,
            slots: empty_slots(index.len()),
            cache,
            index,
            filter: Filter { words },
            filter_keys: u64_at(&trailer, 24),
            has_beginnings: u32_at(&trailer, 40) == WITH_BEGINNINGS,
            file,
        })
    }

    /// False if no entry has the part that filters know and that has this [`hash_of`].
    pub fn may_contain(&self, hash: u64) -> bool {
        self.filter.may_contain(hash)
    }

    /// The size of the blocks that have no other keys than these.
    pub fn bytes_in(&self, keys: &Keys) -> u64 {
        let index = &self.index;
        let first = match index.find(&keys.start) {
            block if index.separator(block) >= &*keys.start => block,
            block => block + 1,
        };
        // The keys of a block come before the separator of the next one. The last block has none, so it never counts.
        let end = match index.find(&keys.end) {
            block if index.separator(block) <= &*keys.end => block,
            block => block.saturating_sub(1),
        };
        match first < end {
            true => index.offsets[end] - index.offsets[first],
            false => 0,
        }
    }

    pub fn is_damaged(&self) -> bool {
        self.is_damaged.load(Relaxed)
    }

    fn block(self: &Arc<Self>, number: usize, keep: Keep) -> Result<Arc<Block>, StorageError> {
        let slot = &self.slots[number];
        let kept = slot.block.read().unwrap_or_else(PoisonError::into_inner);
        if let Some(block) = &*kept {
            if keep == Keep::Yes && !slot.was_used.load(Relaxed) {
                slot.was_used.store(true, Relaxed);
            }
            return Ok(block.clone());
        }
        drop(kept);
        let mut block = self.read_block(number)?;
        if keep == Keep::No || self.cache.is_off() {
            return Ok(Arc::new(block));
        }
        block._counted = Some(self.cache.count(block.bytes.len()));
        let block = Arc::new(block);
        {
            let mut kept = slot.block.write().unwrap_or_else(PoisonError::into_inner);
            if let Some(kept) = &*kept {
                return Ok(kept.clone()); // Somebody else has just read it too.
            }
            slot.was_used.store(false, Relaxed);
            *kept = Some(block.clone());
        }
        self.cache.added(Arc::downgrade(self), number);
        Ok(block)
    }

    /// Whether the block that can have a key is in memory.
    #[cfg(test)]
    pub fn keeps(&self, key: &[u8]) -> bool {
        let slot = &self.slots[self.index.find(key)];
        slot.block.read().unwrap().is_some()
    }

    /// Doesn't keep a block any more, unless it was used since the last call. Returns whether it is gone.
    pub fn forget_block(&self, number: usize) -> bool {
        let slot = &self.slots[number];
        if slot.was_used.swap(false, Relaxed) {
            return false;
        }
        *slot.block.write().unwrap_or_else(PoisonError::into_inner) = None;
        true
    }

    fn read_block(&self, number: usize) -> Result<Block, StorageError> {
        let offset = self.index.offsets[number];
        let len = self.index.offsets[number + 1] - offset;
        let mut bytes = vec![0; len as usize];
        self.file.read_exact_at(offset, &mut bytes)?;
        let (content, crc) = bytes.split_at(bytes.len() - 4);
        if checksum(&self.identity, self.number, offset, content) != u32_at(crc, 0) {
            self.is_damaged.store(true, Relaxed);
            return Err(StorageError::CorruptStore {
                file: file_name(self.number),
                detail: format!("the block at byte {offset} is damaged"),
            });
        }
        let count = u32_at(content, content.len() - 4) as usize;
        Ok(Block {
            number,
            count,
            starts_at: content.len() - 4 - 4 * count,
            bytes,
            _counted: None,
        })
    }
}

/// A block that was read from a run.
struct Block {
    number: usize,
    bytes: Vec<u8>,
    count: usize,
    starts_at: usize,
    /// `None` if it isn't kept.
    _counted: Option<Counted>,
}

/// Where an entry is in the bytes of its block.
#[derive(Clone, Copy)]
struct Place {
    index: usize,
    key: usize,
    /// The value comes right after the key.
    value: usize,
    /// `None` if it was deleted.
    end: Option<usize>,
}

impl Block {
    fn place(&self, index: usize) -> Place {
        let mut at = u32_at(&self.bytes, self.starts_at + 4 * index) as usize;
        let key_len = varint(&self.bytes, &mut at);
        let value_len = varint(&self.bytes, &mut at);
        let value = at + key_len;
        Place {
            index,
            key: at,
            value,
            end: value_len.checked_sub(1).map(|len| value + len),
        }
    }

    fn key(&self, index: usize) -> &[u8] {
        let place = self.place(index);
        &self.bytes[place.key..place.value]
    }

    /// The first entry that is not before `key`, or the number of entries.
    fn find(&self, key: &[u8]) -> usize {
        let (mut low, mut high) = (0, self.count);
        while low < high {
            let middle = low + (high - low) / 2;
            match self.key(middle).cmp(key) {
                Ordering::Less => low = middle + 1,
                _ => high = middle,
            }
        }
        low
    }
}

/// A position in a run.
pub(super) struct Cursor {
    run: Arc<Run>,
    keep: Keep,
    block: Arc<Block>,
    /// `None` past either end.
    entry: Option<Place>,
}

impl Cursor {
    /// Starts at the first entry that is not before `key`.
    pub fn at_or_after(run: Arc<Run>, key: &[u8], keep: Keep) -> Result<Self, StorageError> {
        let mut cursor = Self::load(run, key, keep)?;
        let found = cursor.block.find(key);
        if found == cursor.block.count {
            cursor.enter_next_block()?;
        } else {
            cursor.entry = Some(cursor.block.place(found));
        }
        Ok(cursor)
    }

    /// Starts at the last entry before `key`.
    pub fn before(run: Arc<Run>, key: &[u8], keep: Keep) -> Result<Self, StorageError> {
        let mut cursor = Self::load(run, key, keep)?;
        let found = cursor.block.find(key);
        cursor.go_before(found)?;
        Ok(cursor)
    }

    fn load(run: Arc<Run>, key: &[u8], keep: Keep) -> Result<Self, StorageError> {
        let block = run.block(run.index.find(key), keep)?;
        Ok(Self {
            run,
            keep,
            block,
            entry: None,
        })
    }

    pub fn is_valid(&self) -> bool {
        self.entry.is_some()
    }

    /// The key, and the value unless it was deleted.
    pub fn entry(&self) -> (&[u8], Option<&[u8]>) {
        let place = self.entry.as_ref().expect("the cursor is valid");
        let bytes = &self.block.bytes;
        let value = place.end.map(|end| &bytes[place.value..end]);
        (&bytes[place.key..place.value], value)
    }

    /// The number of the block that it stands in, and the last key there.
    pub fn block(&self) -> (usize, &[u8]) {
        (self.block.number, self.block.key(self.block.count - 1))
    }

    pub fn block_number(&self) -> usize {
        self.block.number
    }

    pub fn next(&mut self) -> Result<(), StorageError> {
        let next = self.entry.expect("the cursor is valid").index + 1;
        if next == self.block.count {
            return self.enter_next_block();
        }
        self.entry = Some(self.block.place(next));
        Ok(())
    }

    fn enter_next_block(&mut self) -> Result<(), StorageError> {
        let block = self.block.number + 1;
        self.entry = None;
        if block < self.run.index.len() {
            self.block = self.run.block(block, self.keep)?;
            self.entry = Some(self.block.place(0));
        }
        Ok(())
    }

    pub fn previous(&mut self) -> Result<(), StorageError> {
        self.go_before(self.entry.expect("the cursor is valid").index)
    }

    /// Goes to the last entry before the one with this number in the block.
    fn go_before(&mut self, index: usize) -> Result<(), StorageError> {
        let mut before = index.checked_sub(1);
        if before.is_none() && self.block.number > 0 {
            self.entry = None;
            self.block = self.run.block(self.block.number - 1, self.keep)?;
            before = Some(self.block.count - 1);
        }
        self.entry = before.map(|index| self.block.place(index));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// With another hash, the filters of existing files would hide keys that are there. These
    /// numbers were computed by a separate program.
    #[test]
    fn the_hash_of_a_key_never_changes() {
        assert_eq!(Filter::hash(b""), 0x229c_42b1_a4d2_1b68);
        assert_eq!(Filter::hash(b"a"), 0x3166_e23a_c86f_dc0d);
        assert_eq!(Filter::hash(b"poneglyph"), 0xf884_72de_d559_1a29);
        let sixteen: Vec<u8> = (0..16).collect();
        assert_eq!(Filter::hash(&sixteen), 0x69dc_e19d_fb81_487e);
    }
}
