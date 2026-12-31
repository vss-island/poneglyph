//! What a transaction has read, so that its commit can check that all of it is still the same.
//!
//! With `SERIALIZABLE`, a transaction reads everything as of one time. Its commit asks each shard whether anything that it
//! has looked at has changed since, also whether there are new rows where it has looked for some. If not, it is as if all
//! of the transaction had happened at the moment of the commit. So nobody may write there until the transaction is
//! decided, and whoever wants to waits, like for a [`Watchers`](crate::watchers::Watchers).
//!
//! A look is a key or a range of keys, and doesn't say which rows of the range the query wanted. So some transactions
//! are refused that would have been fine, but none that wouldn't.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};

use crate::numbers::{TableNumber, Time};
use crate::record::{Attempt, put_bytes, put_row_key, take, take_bytes, take_row_key};
use crate::types::{RowKey, RowRange, ShardId, Write};

/// Where a transaction has looked for rows, whether it has found any or not.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) enum Look {
    Row(RowKey),
    Rows {
        table: TableNumber,
        range: RowRange,
    },
    /// The entries of an index. If the shard couldn't use it then, it has looked at the whole table.
    Index {
        table: TableNumber,
        index: TableNumber,
        range: RowRange,
    },
}

impl Look {
    /// All rows of a table.
    fn whole(table: TableNumber) -> Self {
        Self::Rows {
            table,
            range: RowRange::default(),
        }
    }

    pub fn table(&self) -> TableNumber {
        match self {
            Self::Row(key) => key.table,
            Self::Rows { table, .. } | Self::Index { table, .. } => *table,
        }
    }

    /// Roughly the bytes that it takes in a record.
    pub fn size(&self) -> usize {
        let of_range = |range: &RowRange| {
            10 + range.start.len() + range.end.as_ref().map_or(0, |end| 4 + end.len())
        };
        match self {
            Self::Row(key) => 11 + key.key.len(),
            Self::Rows { range, .. } => of_range(range),
            Self::Index { range, .. } => 4 + of_range(range),
        }
    }
}

pub(crate) fn put_looks(out: &mut Vec<u8>, looks: &[Look]) {
    out.extend((looks.len() as u32).to_le_bytes());
    for look in looks {
        match look {
            Look::Row(key) => {
                out.push(0);
                put_row_key(out, key);
            }
            Look::Rows { table, range } => {
                out.push(1);
                out.extend(table.to_le_bytes());
                put_range(out, range);
            }
            Look::Index {
                table,
                index,
                range,
            } => {
                out.push(2);
                out.extend(table.to_le_bytes());
                out.extend(index.to_le_bytes());
                put_range(out, range);
            }
        }
    }
}

pub(crate) fn take_looks(input: &mut &[u8]) -> Option<Arc<[Look]>> {
    let count = u32::from_le_bytes(take(input)?);
    let looks = (0..count).map(|_| {
        Some(match take(input)? {
            [0] => Look::Row(take_row_key(input)?),
            [1] => Look::Rows {
                table: TableNumber::from_le_bytes(take(input)?),
                range: take_range(input)?,
            },
            [2] => Look::Index {
                table: TableNumber::from_le_bytes(take(input)?),
                index: TableNumber::from_le_bytes(take(input)?),
                range: take_range(input)?,
            },
            _ => return None,
        })
    });
    looks.collect()
}

fn put_range(out: &mut Vec<u8>, range: &RowRange) {
    put_bytes(out, &range.start);
    out.push(range.end.is_some().into());
    if let Some(end) = &range.end {
        put_bytes(out, end);
    }
}

fn take_range(input: &mut &[u8]) -> Option<RowRange> {
    Some(RowRange {
        start: take_bytes(input)?.into(),
        end: match take(input)? {
            [0] => None,
            [1] => Some(take_bytes(input)?.into()),
            _ => return None,
        },
    })
}

/// Where a transaction has looked so far, by the shard.
#[derive(Debug, Default)]
pub(crate) struct Looks(Mutex<BTreeMap<ShardId, HashSet<Look>>>);

/// With more looks than this on a shard, the commit checks the whole tables.
const MAX_LOOKS: usize = if cfg!(test) { 20 } else { 1_000 };

impl Looks {
    pub fn add(&self, shard: ShardId, looks: impl IntoIterator<Item = Look>) {
        let mut shards = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let known = shards.entry(shard).or_default();
        for look in looks {
            if known.contains(&Look::whole(look.table())) {
                continue;
            }
            known.insert(look);
            if known.len() > MAX_LOOKS {
                let tables = known.drain().map(|look| Look::whole(look.table()));
                *known = tables.collect();
            }
        }
    }

    /// The writes that check all of them at the commit.
    pub fn writes(&self, since: Time) -> Vec<Write> {
        let shards = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let shards = shards.iter().filter(|(_, looks)| !looks.is_empty());
        let writes = shards.map(|(shard, looks)| Write::Reread {
            shard: *shard,
            since,
            looks: looks.iter().cloned().collect(),
        });
        writes.collect()
    }
}

/// The undecided transactions for which nothing may change where they have looked.
#[derive(Default)]
pub(crate) struct Lookers {
    /// By the time when each attempt was started, so that the latest is at the end.
    attempts: BTreeMap<(Time, Attempt), Arc<[Look]>>,
    /// Somebody waits for one of them to end. Without this, others could always come first.
    is_closed: bool,
}

impl Lookers {
    /// Returns `false` if the attempt is there already.
    #[must_use]
    pub fn add(&mut self, prepared_at: Time, attempt: Attempt, looks: Arc<[Look]>) -> bool {
        let old = self.attempts.insert((prepared_at, attempt), looks);
        old.is_none()
    }

    pub fn end(&mut self, prepared_at: Time, attempt: Attempt) {
        self.attempts.remove(&(prepared_at, attempt));
        self.is_closed &= !self.attempts.is_empty();
    }

    pub fn is_empty(&self) -> bool {
        self.attempts.is_empty()
    }

    pub fn looks(&self) -> impl Iterator<Item = &Look> {
        self.attempts.values().flat_map(|looks| looks.iter())
    }

    /// The attempt that was started last. If something may wait for this one, it may wait for all.
    pub fn latest(&self) -> Option<Attempt> {
        let last = self.attempts.last_key_value();
        last.map(|((_, attempt), _)| *attempt)
    }

    /// The attempt that a new one has to wait for because nobody may join any more.
    pub fn in_front(&self) -> Option<Attempt> {
        self.is_closed.then(|| self.latest())?
    }

    /// Lets nobody join any more until all have ended.
    pub fn close(&mut self) {
        self.is_closed = true;
    }

    #[cfg(test)]
    pub fn attempts(&self) -> impl Iterator<Item = Attempt> {
        self.attempts.keys().map(|(_, attempt)| *attempt)
    }
}

/// When the rows of each table have changed last on a shard, so that a commit doesn't have to look for new rows where there
/// can't be any.
pub(crate) struct LastChanges {
    tables: hashbrown::HashMap<TableNumber, Time>,
    /// For tables that aren't there.
    others: Time,
}

impl LastChanges {
    /// Everything can have changed until this time.
    pub fn new(until: Time) -> Self {
        Self {
            tables: hashbrown::HashMap::new(),
            others: until,
        }
    }

    pub fn note(&mut self, table: TableNumber, at: Time) {
        let last = self.tables.entry(table).or_insert(self.others);
        *last = at.max(*last);
    }

    pub fn of(&self, table: TableNumber) -> Time {
        self.tables.get(&table).copied().unwrap_or(self.others)
    }
}
