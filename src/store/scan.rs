//! Reads a range of keys from several sorted sources at once.

use std::cmp::Ordering;
use std::ops::Bound;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::memtable::{Memtable, Range};
use super::run::{Cursor, Run};
use crate::storage::StorageError;

/// The keys from `start` up to, but not including, `end`.
#[derive(Clone, Debug)]
pub(crate) struct Keys {
    pub start: Vec<u8>,
    pub end: Vec<u8>,
}

impl Keys {
    /// All keys that start with `prefix`, which must have a byte below 255.
    pub fn with_prefix(prefix: &[u8]) -> Self {
        let mut end = prefix.to_vec();
        while end.pop_if(|b| *b == u8::MAX).is_some() {}
        *end.last_mut().expect("a prefix can't be all 255") += 1;
        Self {
            start: prefix.to_vec(),
            end,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Direction {
    Ascending,
    Descending,
}

/// Where a scan gets entries from.
pub(super) enum Origin<'a> {
    Memory(&'a Memtable),
    Run(Arc<Run>),
}

/// An origin that is being read. It always stands on an entry in the range.
enum Source<'a> {
    Memory {
        table: &'a Memtable,
        rest: Range<'a>,
        entry: (&'a [u8], Option<&'a [u8]>),
    },
    Run(Cursor),
}

impl<'a> Source<'a> {
    fn open(
        origin: Origin<'a>,
        keys: &Keys,
        direction: Direction,
    ) -> Result<Option<Self>, StorageError> {
        match origin {
            Origin::Memory(table) => {
                let range = (Bound::Included(&*keys.start), Bound::Excluded(&*keys.end));
                let mut rest = table.range(range);
                let entry = advance(table, &mut rest, direction);
                Ok(entry.map(|entry| Self::Memory { table, rest, entry }))
            }
            Origin::Run(run) => {
                let cursor = match direction {
                    Direction::Ascending => Cursor::at_or_after(run, &keys.start)?,
                    Direction::Descending => Cursor::before(run, &keys.end)?,
                };
                Ok(is_within(&cursor, keys, direction).then_some(Self::Run(cursor)))
            }
        }
    }

    fn entry(&self) -> (&[u8], Option<&[u8]>) {
        match self {
            Self::Memory { entry, .. } => *entry,
            Self::Run(cursor) => cursor.entry(),
        }
    }

    /// Moves on. Returns false at the end of the range.
    fn next(&mut self, keys: &Keys, direction: Direction) -> Result<bool, StorageError> {
        match self {
            Self::Memory { table, rest, entry } => {
                let next = advance(table, rest, direction);
                *entry = next.unwrap_or(*entry);
                Ok(next.is_some())
            }
            Self::Run(cursor) => {
                match direction {
                    Direction::Ascending => cursor.next()?,
                    Direction::Descending => cursor.previous()?,
                }
                Ok(is_within(cursor, keys, direction))
            }
        }
    }
}

fn advance<'a>(
    table: &'a Memtable,
    rest: &mut Range<'a>,
    direction: Direction,
) -> Option<(&'a [u8], Option<&'a [u8]>)> {
    let next = match direction {
        Direction::Ascending => rest.next(),
        Direction::Descending => rest.next_back(),
    };
    next.map(|(key, slot)| (key.bytes(), table.value(*slot)))
}

/// Whether the cursor has not gone past the end of the range. It never starts before the range.
fn is_within(cursor: &Cursor, keys: &Keys, direction: Direction) -> bool {
    cursor.is_valid()
        && match direction {
            Direction::Ascending => *cursor.entry().0 < *keys.end,
            Direction::Descending => *cursor.entry().0 >= *keys.start,
        }
}

/// The entries of all sources in the order of their keys. If several have the same key, only the one
/// from the newest source counts.
pub(crate) struct Scan<'a> {
    keys: Keys,
    direction: Direction,
    /// Newest first. An exhausted source leaves `None`.
    sources: Vec<Option<Source<'a>>>,
    /// The source that the scan stands on.
    current: Option<usize>,
    /// The source with the next key after the current one's.
    runner_up: Option<usize>,
    /// Origins that are read one after another when `sources` has nothing left.
    later: std::vec::IntoIter<Origin<'a>>,
}

impl<'a> Scan<'a> {
    /// `origins` come newest first.
    pub(super) fn merged(
        origins: Vec<Origin<'a>>,
        keys: Keys,
        direction: Direction,
    ) -> Result<Self, StorageError> {
        let mut sources = Vec::new();
        for origin in origins {
            sources.extend(Source::open(origin, &keys, direction)?.map(Some));
        }
        Ok(Self {
            keys,
            direction,
            sources,
            current: None,
            runner_up: None,
            later: Vec::new().into_iter(),
        })
    }

    /// For origins that hold separate parts of the range. They come in the order of the scan, and
    /// each one is only touched when it is reached.
    pub(super) fn chained(origins: Vec<Origin<'a>>, keys: Keys, direction: Direction) -> Self {
        Self {
            keys,
            direction,
            sources: Vec::new(),
            current: None,
            runner_up: None,
            later: origins.into_iter(),
        }
    }

    /// Moves to the next entry, which is the first one at the start. Returns false at the end.
    pub fn next(&mut self) -> Result<bool, StorageError> {
        if let Some(current) = self.current.take() {
            self.advance(current)?;
            // Runs often don't overlap, and then the same source comes first many times in a row.
            if self.sources[current].is_some()
                && self
                    .runner_up
                    .is_none_or(|r| self.compare(current, r) == Ordering::Less)
            {
                self.current = Some(current);
                return Ok(true);
            }
        }
        loop {
            let first = self.first(None);
            if let Some(first) = first {
                for other in 0..self.sources.len() {
                    if other != first
                        && self.sources[other].is_some()
                        && self.compare(first, other) == Ordering::Equal
                    {
                        self.advance(other)?;
                    }
                }
                self.current = Some(first);
                self.runner_up = self.first(Some(first));
                return Ok(true);
            }
            let Some(origin) = self.later.next() else {
                return Ok(false);
            };
            self.sources.clear();
            let source = Source::open(origin, &self.keys, self.direction)?;
            self.sources.extend(source.map(Some));
        }
    }

    pub fn key(&self) -> &[u8] {
        self.entry().0
    }

    /// `None` if the key was deleted.
    pub fn value(&self) -> Option<&[u8]> {
        self.entry().1
    }

    fn entry(&self) -> (&[u8], Option<&[u8]>) {
        let current = self.current.expect("the scan stands on an entry");
        self.sources[current].as_ref().expect("it has one").entry()
    }

    fn advance(&mut self, source: usize) -> Result<(), StorageError> {
        if let Some(s) = &mut self.sources[source]
            && !s.next(&self.keys, self.direction)?
        {
            self.sources[source] = None;
        }
        Ok(())
    }

    /// The source with the first key. Of equal ones it is the newest.
    fn first(&self, except: Option<usize>) -> Option<usize> {
        let mut first = None;
        for i in 0..self.sources.len() {
            if self.sources[i].is_some()
                && Some(i) != except
                && first.is_none_or(|f| self.compare(i, f) == Ordering::Less)
            {
                first = Some(i);
            }
        }
        first
    }

    /// Compares the keys of two sources that have one.
    fn compare(&self, a: usize, b: usize) -> Ordering {
        let key = |i: usize| self.sources[i].as_ref().map(|s| s.entry().0);
        match self.direction {
            Direction::Ascending => key(a).cmp(&key(b)),
            Direction::Descending => key(b).cmp(&key(a)),
        }
    }
}
