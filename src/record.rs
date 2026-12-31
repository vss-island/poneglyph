//! The records a shard writes to its log, and their byte encoding (see `docs/log-format.md`).

use std::collections::HashSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::indexes::Known;
use crate::looks::{Look, put_looks, take_looks};
use crate::numbers::{AttemptNumber, RowPlace, ShardCount, TableNumber, Time};
use crate::sql::addition::Addition;
use crate::sql::value::Value;
use crate::types::{Redefined, RowKey, ShardId, Write};

/// Names one try at a transaction across shards: the coordinating shard, and a number that this shard
/// never uses twice, not even after a crash (see [`Record::Attempts`]). A refused transaction that is
/// sent again gets a new attempt, so messages about the old one can't affect it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Attempt {
    pub coordinator: ShardId,
    pub number: AttemptNumber,
}

/// What a write must be the only one of.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Key {
    Row(RowKey),
    Table(Arc<str>),
    /// An index on one shard.
    Index(ShardId, TableNumber),
    /// Everything that a transaction drops on one shard. So only one at a time can do that.
    Tables(ShardId),
    /// Everything that a transaction has read on one shard. Any number of transactions can have that.
    Looks(ShardId),
}

/// The shard that keeps the table definitions.
pub(crate) const TABLES_SHARD: ShardId = ShardId(0);

impl RowKey {
    pub fn shard(&self, shard_count: ShardCount) -> ShardId {
        shard_count.shard_of(self.place)
    }
}

/// What a shard logs and holds for a [`Write`]. It says exactly what to do, so that replaying the log
/// always has the same result. A [`Write::Update`] becomes a [`Self::ChangeRow`] or a [`Self::Add`], and
/// all others stay as they are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LoggedWrite {
    /// See [`Write::InsertRow`].
    InsertRow { key: RowKey, value: Arc<[u8]> },
    /// See [`Write::ChangeRow`].
    ChangeRow {
        key: RowKey,
        expected: Option<Time>,
        value: Option<Arc<[u8]>>,
    },
    /// Adds to numbers in the row that is there when the transaction is posted.
    Add {
        key: RowKey,
        additions: Vec<Addition>,
    },
    /// See [`Write::Unchanged`].
    Unchanged { key: RowKey, version: Time },
    /// See [`Write::Exists`].
    Exists { key: RowKey },
    /// See [`Write::Reread`].
    Reread {
        shard: ShardId,
        since: Time,
        looks: Arc<[Look]>,
    },
    /// See [`Write::CreateTable`].
    CreateTable {
        name: Arc<str>,
        definition: Arc<[u8]>,
    },
    /// See [`Write::BuildIndex`].
    BuildIndex {
        shard: ShardId,
        index: TableNumber,
        table: TableNumber,
        columns: Arc<[u16]>,
        missing: Arc<[u8]>,
    },
    /// See [`Write::ChangeTables`].
    ChangeTables {
        shard: ShardId,
        dropped: Vec<TableNumber>,
        redefined: Vec<Redefined>,
    },
}

impl Write {
    pub fn key(&self) -> Key {
        match self {
            Self::InsertRow { key, .. }
            | Self::ChangeRow { key, .. }
            | Self::Update { key, .. }
            | Self::Unchanged { key, .. }
            | Self::Exists { key } => Key::Row(key.clone()),
            Self::CreateTable { name, .. } => Key::Table(name.clone()),
            Self::BuildIndex { shard, index, .. } => Key::Index(*shard, *index),
            Self::ChangeTables { shard, .. } => Key::Tables(*shard),
            Self::Reread { shard, .. } => Key::Looks(*shard),
        }
    }

    /// The shard that knows whether its key is taken. Every write of the key happens there.
    pub fn shard(&self, shard_count: ShardCount) -> ShardId {
        match self {
            Self::InsertRow { key, .. }
            | Self::ChangeRow { key, .. }
            | Self::Update { key, .. }
            | Self::Unchanged { key, .. }
            | Self::Exists { key } => key.shard(shard_count),
            Self::CreateTable { .. } => TABLES_SHARD,
            Self::BuildIndex { shard, .. }
            | Self::ChangeTables { shard, .. }
            | Self::Reread { shard, .. } => *shard,
        }
    }

    pub fn row_key(&self) -> Option<&RowKey> {
        match self {
            Self::InsertRow { key, .. }
            | Self::ChangeRow { key, .. }
            | Self::Update { key, .. }
            | Self::Unchanged { key, .. }
            | Self::Exists { key } => Some(key),
            Self::CreateTable { .. }
            | Self::BuildIndex { .. }
            | Self::ChangeTables { .. }
            | Self::Reread { .. } => None,
        }
    }

    /// The bytes that the write takes in a record. For a [`Write::Update`], which is never in one, only
    /// about what it takes in a message.
    pub fn encoded_len(&self) -> usize {
        match self {
            Self::InsertRow { key, value } => len_of_insert(key, value),
            Self::ChangeRow {
                key,
                expected,
                value,
            } => len_of_change(key, *expected, value.as_deref()),
            Self::Update {
                key,
                steps,
                otherwise,
            } => {
                let row = otherwise.as_ref().map_or(0, |row| row.len());
                15 + key.key.len() + 4 * steps.len() + row
            }
            Self::Unchanged { key, .. } => len_of_unchanged(key),
            Self::Exists { key } => len_of_exists(key),
            Self::Reread { looks, .. } => 15 + looks.iter().map(Look::size).sum::<usize>(),
            Self::CreateTable {
                name, definition, ..
            } => len_of_table(name, definition),
            Self::BuildIndex {
                columns, missing, ..
            } => len_of_index(columns, missing),
            Self::ChangeTables {
                dropped, redefined, ..
            } => len_of_changes(dropped, redefined),
        }
    }
}

impl LoggedWrite {
    pub fn key(&self) -> Key {
        match self {
            Self::InsertRow { key, .. }
            | Self::ChangeRow { key, .. }
            | Self::Add { key, .. }
            | Self::Unchanged { key, .. }
            | Self::Exists { key } => Key::Row(key.clone()),
            Self::CreateTable { name, .. } => Key::Table(name.clone()),
            Self::BuildIndex { shard, index, .. } => Key::Index(*shard, *index),
            Self::ChangeTables { shard, .. } => Key::Tables(*shard),
            Self::Reread { shard, .. } => Key::Looks(*shard),
        }
    }

    /// Whether it is about rows, and not about tables or indexes.
    pub fn is_of_row(&self) -> bool {
        self.row_key().is_some() || matches!(self, Self::Reread { .. })
    }

    pub fn row_key(&self) -> Option<&RowKey> {
        match self {
            Self::InsertRow { key, .. }
            | Self::ChangeRow { key, .. }
            | Self::Add { key, .. }
            | Self::Unchanged { key, .. }
            | Self::Exists { key } => Some(key),
            Self::CreateTable { .. }
            | Self::BuildIndex { .. }
            | Self::ChangeTables { .. }
            | Self::Reread { .. } => None,
        }
    }

    /// The shard that knows whether its key is taken. Every write of the key happens there.
    pub fn shard(&self, shard_count: ShardCount) -> ShardId {
        match self {
            Self::InsertRow { key, .. }
            | Self::ChangeRow { key, .. }
            | Self::Add { key, .. }
            | Self::Unchanged { key, .. }
            | Self::Exists { key } => key.shard(shard_count),
            Self::CreateTable { .. } => TABLES_SHARD,
            Self::BuildIndex { shard, .. }
            | Self::ChangeTables { shard, .. }
            | Self::Reread { shard, .. } => *shard,
        }
    }

    /// The bytes that the write takes in a record.
    pub fn encoded_len(&self) -> usize {
        match self {
            Self::InsertRow { key, value } => len_of_insert(key, value),
            Self::ChangeRow {
                key,
                expected,
                value,
            } => len_of_change(key, *expected, value.as_deref()),
            Self::Add { key, additions } => {
                let mut values = Vec::new();
                for addition in additions {
                    put_addition(&mut values, addition);
                }
                15 + key.key.len() + values.len()
            }
            Self::Unchanged { key, .. } => len_of_unchanged(key),
            Self::Exists { key } => len_of_exists(key),
            Self::Reread { looks, .. } => 15 + looks.iter().map(Look::size).sum::<usize>(),
            Self::CreateTable { name, definition } => len_of_table(name, definition),
            Self::BuildIndex {
                columns, missing, ..
            } => len_of_index(columns, missing),
            Self::ChangeTables {
                dropped, redefined, ..
            } => len_of_changes(dropped, redefined),
        }
    }
}

fn len_of_index(columns: &[u16], missing: &[u8]) -> usize {
    let missing = match missing.len() {
        0 => 0,
        len => 4 + len,
    };
    13 + 2 * columns.len() + missing
}

fn len_of_changes(dropped: &[TableNumber], redefined: &[Redefined]) -> usize {
    let tables = redefined.iter();
    let tables = tables.map(|t| 12 + t.name.len() + t.definition.len());
    let count = if redefined.is_empty() { 0 } else { 4 };
    7 + 4 * dropped.len() + count + tables.sum::<usize>()
}

fn len_of_insert(key: &RowKey, value: &[u8]) -> usize {
    15 + key.key.len() + value.len()
}

fn len_of_change(key: &RowKey, expected: Option<Time>, value: Option<&[u8]>) -> usize {
    let value = value.map_or(0, |value| 4 + value.len());
    13 + key.key.len() + expected.map_or(0, |_| 8) + value
}

fn len_of_unchanged(key: &RowKey) -> usize {
    19 + key.key.len()
}

fn len_of_exists(key: &RowKey) -> usize {
    11 + key.key.len()
}

fn len_of_table(name: &str, definition: &[u8]) -> usize {
    9 + name.len() + definition.len()
}

/// A record with its timestamp.
///
/// Timestamps are nanoseconds since the Unix epoch and strictly increase within a log. A shard also
/// moves its clock past every timestamp it receives in a message, so an effect is always later than
/// its cause, even across shards. Reads of all shards at one time depend on this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub at: Time,
    pub record: Record,
}

impl Entry {
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend(self.at.to_le_bytes());
        self.record.encode(out);
    }

    /// Takes one entry off the front of `input`. `None` means the bytes are not a known record.
    pub fn decode(input: &mut &[u8]) -> Option<Self> {
        Some(Self {
            at: Time::from_le_bytes(take(input)?),
            record: Record::decode(input)?,
        })
    }
}

/// Each record is one atomic change. Replaying them in order rebuilds the shard.
///
/// A shard logs only the writes that it has a part in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Record {
    /// A transaction that needs no other shard.
    Applied { writes: Vec<LoggedWrite> },
    /// Held on the coordinating shard, whose part can be empty. This record's position is the number
    /// of the attempt. The participants are the other shards.
    ///
    /// Only older versions wrote this and the next two about such a hold. Now it is [`Record::Staged`].
    Prepared {
        participants: Vec<ShardId>,
        writes: Vec<LoggedWrite>,
    },
    /// Held on another shard than the coordinator. `prepared_at` is when the coordinator started the attempt.
    Held {
        attempt: Attempt,
        prepared_at: Time,
        writes: Vec<LoggedWrite>,
    },
    /// The final decision to make the changes, which also makes the coordinator's part. This
    /// record's timestamp is the posting time of the whole transaction.
    Committed { hold: AttemptNumber },
    /// The final decision against the changes, which also releases the coordinator's part.
    Aborted { hold: AttemptNumber },
    /// A shard makes its part of the changes, which it held. `posted_at` is the same on all shards of the transaction.
    /// It is earlier than this record's timestamp, so the order of a log is not the order in which
    /// transactions became final.
    Posted { attempt: Attempt, posted_at: Time },
    /// A shard releases its part.
    Released { attempt: Attempt },
    /// After a restart, the shard makes no record with a timestamp up to `until`. A read may have
    /// looked at a time up to there, and nothing can be posted before that any more.
    Ceiling { until: Time },
    /// The changes of an attempt that nobody else has a part in, or, in older versions, the final decision to make those of any
    /// attempt, with the coordinator's part. This record's timestamp is the posting time of the whole transaction.
    Decided {
        attempt: AttemptNumber,
        writes: Vec<LoggedWrite>,
    },
    /// Attempts of this shard may have had any number below `until`. After a restart it goes on from
    /// there. A number that was used twice could make a participant post the wrong transaction.
    Attempts { until: AttemptNumber },
    /// Another copy of the shard has become the leader. This is the first record of each leader, and
    /// it changes nothing. All copies make it on their own, so its timestamp is just one more than the
    /// one before, even if there is a higher [`Record::Ceiling`].
    Leader,
    /// From here on, these nodes have the copies of the shard. This is always alone in its frame. It
    /// changes nothing about what the shard has.
    Copies(Copies),
    /// Held on the coordinator, whose part can be empty. The participants are the other shards. The transaction is final as soon
    /// as all of them have a [`Record::Held`], unless the coordinator has given up and logged [`Record::Released`].
    Staged {
        attempt: Attempt,
        prepared_at: Time,
        participants: Vec<ShardId>,
        writes: Vec<LoggedWrite>,
    },
    /// The coordinator has asked for an attempt that this shard doesn't hold. From now on it never will.
    Refused { attempt: Attempt },
}

/// The numbers of the nodes with a copy of a shard.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Copies {
    /// A majority of these must confirm each frame, and elects the leader.
    pub voters: Vec<u16>,
    /// These also get everything, but don't count yet, because they may still miss a lot.
    pub joining: Vec<u16>,
}

impl Copies {
    /// These count, and no node is joining.
    pub fn only(voters: &[u16]) -> Self {
        Self {
            voters: voters.into(),
            joining: Vec::new(),
        }
    }

    pub fn all(&self) -> impl Iterator<Item = u16> {
        self.voters.iter().chain(&self.joining).copied()
    }

    pub fn has(&self, node: u16) -> bool {
        self.all().any(|n| n == node)
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        for nodes in [&self.voters, &self.joining] {
            out.extend((nodes.len() as u16).to_le_bytes());
            for node in nodes {
                out.extend(node.to_le_bytes());
            }
        }
    }

    pub fn decode(input: &mut &[u8]) -> Option<Self> {
        let mut take_nodes = || {
            let count = u16::from_le_bytes(take(input)?);
            let nodes = (0..count).map(|_| Some(u16::from_le_bytes(take(input)?)));
            nodes.collect::<Option<_>>()
        };
        Some(Self {
            voters: take_nodes()?,
            joining: take_nodes()?,
        })
    }
}

/// Finds the records of a log that say what the shard had at some time.
pub(crate) struct Cut {
    until: Time,
    /// Undecided transactions that the shard coordinates.
    staged: HashSet<Attempt>,
    has_later: bool,
}

impl Cut {
    pub fn new(until: Time) -> Self {
        Self {
            until,
            staged: HashSet::new(),
            has_later: false,
        }
    }

    /// Whether the next record of the log is one of these.
    pub fn keeps(&mut self, entry: &Entry) -> bool {
        self.has_later |= entry.at > self.until;
        match entry.record {
            // The transaction is posted just after its last hold, so one at this very time is too late.
            Record::Held { .. } | Record::Staged { .. } if entry.at == self.until => return false,
            Record::Staged { attempt, .. } if !self.has_later => _ = self.staged.insert(attempt),
            Record::Posted { attempt, .. } => _ = self.staged.remove(&attempt),
            // If all other shards hold their parts too, it would be made. But here it was called off, even if that was later.
            Record::Released { attempt } if self.staged.remove(&attempt) => return true,
            _ => {}
        }
        !self.has_later
    }

    /// Whether all others are later and don't matter.
    pub fn is_done(&self) -> bool {
        self.has_later && self.staged.is_empty()
    }
}

impl Record {
    /// The changes that are written down in this record, whether or not they are made.
    pub fn writes(&self) -> &[LoggedWrite] {
        match self {
            Self::Applied { writes }
            | Self::Prepared { writes, .. }
            | Self::Held { writes, .. }
            | Self::Staged { writes, .. }
            | Self::Decided { writes, .. } => writes,
            Self::Committed { .. }
            | Self::Aborted { .. }
            | Self::Posted { .. }
            | Self::Released { .. }
            | Self::Refused { .. }
            | Self::Ceiling { .. }
            | Self::Attempts { .. }
            | Self::Leader
            | Self::Copies(_) => &[],
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Applied { writes } => {
                out.push(1);
                put_writes(out, writes);
            }
            Self::Prepared {
                participants,
                writes,
            } => {
                out.push(2);
                put_shards(out, participants);
                put_writes(out, writes);
            }
            Self::Held {
                attempt,
                prepared_at,
                writes,
            } => {
                out.push(3);
                put_attempt(out, *attempt);
                out.extend(prepared_at.to_le_bytes());
                put_writes(out, writes);
            }
            Self::Committed { hold } => {
                out.push(4);
                out.extend(hold.to_le_bytes());
            }
            Self::Aborted { hold } => {
                out.push(5);
                out.extend(hold.to_le_bytes());
            }
            Self::Posted { attempt, posted_at } => {
                out.push(6);
                put_attempt(out, *attempt);
                out.extend(posted_at.to_le_bytes());
            }
            Self::Released { attempt } => {
                out.push(7);
                put_attempt(out, *attempt);
            }
            Self::Ceiling { until } => {
                out.push(8);
                out.extend(until.to_le_bytes());
            }
            Self::Decided { attempt, writes } => {
                out.push(9);
                out.extend(attempt.to_le_bytes());
                put_writes(out, writes);
            }
            Self::Attempts { until } => {
                out.push(10);
                out.extend(until.to_le_bytes());
            }
            Self::Leader => out.push(11),
            Self::Copies(copies) => {
                out.push(12);
                copies.encode(out);
            }
            Self::Staged {
                attempt,
                prepared_at,
                participants,
                writes,
            } => {
                out.push(13);
                put_attempt(out, *attempt);
                out.extend(prepared_at.to_le_bytes());
                put_shards(out, participants);
                put_writes(out, writes);
            }
            Self::Refused { attempt } => {
                out.push(14);
                put_attempt(out, *attempt);
            }
        }
    }

    fn decode(input: &mut &[u8]) -> Option<Self> {
        let [tag] = take(input)?;
        Some(match tag {
            1 => Self::Applied {
                writes: take_writes(input)?,
            },
            2 => Self::Prepared {
                participants: take_shards(input)?,
                writes: take_writes(input)?,
            },
            3 => Self::Held {
                attempt: take_attempt(input)?,
                prepared_at: Time::from_le_bytes(take(input)?),
                writes: take_writes(input)?,
            },
            4 => Self::Committed {
                hold: AttemptNumber::from_le_bytes(take(input)?),
            },
            5 => Self::Aborted {
                hold: AttemptNumber::from_le_bytes(take(input)?),
            },
            6 => Self::Posted {
                attempt: take_attempt(input)?,
                posted_at: Time::from_le_bytes(take(input)?),
            },
            7 => Self::Released {
                attempt: take_attempt(input)?,
            },
            8 => Self::Ceiling {
                until: Time::from_le_bytes(take(input)?),
            },
            9 => Self::Decided {
                attempt: AttemptNumber::from_le_bytes(take(input)?),
                writes: take_writes(input)?,
            },
            10 => Self::Attempts {
                until: AttemptNumber::from_le_bytes(take(input)?),
            },
            11 => Self::Leader,
            12 => Self::Copies(Copies::decode(input)?),
            13 => Self::Staged {
                attempt: take_attempt(input)?,
                prepared_at: Time::from_le_bytes(take(input)?),
                participants: take_shards(input)?,
                writes: take_writes(input)?,
            },
            14 => Self::Refused {
                attempt: take_attempt(input)?,
            },
            _ => return None,
        })
    }
}

pub(crate) fn put_shards(out: &mut Vec<u8>, shards: &[ShardId]) {
    out.extend((shards.len() as u16).to_le_bytes());
    for shard in shards {
        out.extend(shard.0.to_le_bytes());
    }
}

pub(crate) fn take_shards(input: &mut &[u8]) -> Option<Vec<ShardId>> {
    let count = u16::from_le_bytes(take(input)?);
    let shards = (0..count).map(|_| Some(ShardId(u16::from_le_bytes(take(input)?))));
    shards.collect()
}

pub(crate) fn put_writes(out: &mut Vec<u8>, writes: &[LoggedWrite]) {
    out.extend((writes.len() as u32).to_le_bytes());
    for write in writes {
        match write {
            LoggedWrite::InsertRow { key, value } => {
                out.push(3);
                put_row_key(out, key);
                put_bytes(out, value);
            }
            LoggedWrite::CreateTable { name, definition } => {
                out.push(4);
                put_bytes(out, name.as_bytes());
                put_bytes(out, definition);
            }
            LoggedWrite::Add { key, additions } => {
                out.push(6);
                put_row_key(out, key);
                out.extend((additions.len() as u32).to_le_bytes());
                for addition in additions {
                    put_addition(out, addition);
                }
            }
            LoggedWrite::Unchanged { key, version } => {
                out.push(7);
                put_row_key(out, key);
                out.extend(version.to_le_bytes());
            }
            LoggedWrite::Exists { key } => {
                out.push(8);
                put_row_key(out, key);
            }
            LoggedWrite::Reread {
                shard,
                since,
                looks,
            } => {
                out.push(12);
                out.extend(shard.0.to_le_bytes());
                out.extend(since.to_le_bytes());
                put_looks(out, looks);
            }
            LoggedWrite::BuildIndex {
                shard,
                index,
                table,
                columns,
                missing,
            } => {
                out.push(9);
                out.extend(shard.0.to_le_bytes());
                put_index(out, *index, *table, columns, missing);
            }
            LoggedWrite::ChangeTables {
                shard,
                dropped,
                redefined,
            } => {
                out.push(if redefined.is_empty() { 10 } else { 11 });
                out.extend(shard.0.to_le_bytes());
                put_numbers(out, dropped.iter().copied());
                if !redefined.is_empty() {
                    out.extend((redefined.len() as u32).to_le_bytes());
                }
                for table in redefined {
                    out.extend(table.number.to_le_bytes());
                    put_bytes(out, table.name.as_bytes());
                    put_bytes(out, &table.definition);
                }
            }
            LoggedWrite::ChangeRow {
                key,
                expected,
                value,
            } => {
                out.push(5);
                put_row_key(out, key);
                out.push(expected.is_some().into());
                out.extend(expected.iter().flat_map(|at| at.to_le_bytes()));
                out.push(value.is_some().into());
                if let Some(value) = value {
                    put_bytes(out, value);
                }
            }
        }
    }
}

pub(crate) fn take_writes(input: &mut &[u8]) -> Option<Vec<LoggedWrite>> {
    let count = u32::from_le_bytes(take(input)?);
    // A wrong count runs out of input before it can use much memory.
    let mut writes = Vec::new();
    for _ in 0..count {
        writes.push(match take(input)? {
            // 1 and 2 were accounts and transfers, which older versions had built in.
            [3] => LoggedWrite::InsertRow {
                key: take_row_key(input)?,
                value: take_bytes(input)?.into(),
            },
            [4] => LoggedWrite::CreateTable {
                name: std::str::from_utf8(take_bytes(input)?).ok()?.into(),
                definition: take_bytes(input)?.into(),
            },
            [5] => LoggedWrite::ChangeRow {
                key: take_row_key(input)?,
                expected: match take(input)? {
                    [0] => None,
                    [1] => Some(Time::from_le_bytes(take(input)?)),
                    _ => return None,
                },
                value: match take(input)? {
                    [0] => None,
                    [1] => Some(take_bytes(input)?.into()),
                    _ => return None,
                },
            },
            [6] => {
                let key = take_row_key(input)?;
                let count = u32::from_le_bytes(take(input)?);
                let additions = (0..count).map(|_| take_addition(input));
                LoggedWrite::Add {
                    key,
                    additions: additions.collect::<Option<_>>()?,
                }
            }
            [7] => LoggedWrite::Unchanged {
                key: take_row_key(input)?,
                version: Time::from_le_bytes(take(input)?),
            },
            [8] => LoggedWrite::Exists {
                key: take_row_key(input)?,
            },
            [9] => {
                let shard = ShardId(u16::from_le_bytes(take(input)?));
                let (index, table, columns, missing) = take_index(input)?;
                LoggedWrite::BuildIndex {
                    shard,
                    index,
                    table,
                    columns,
                    missing,
                }
            }
            [12] => LoggedWrite::Reread {
                shard: ShardId(u16::from_le_bytes(take(input)?)),
                since: Time::from_le_bytes(take(input)?),
                looks: take_looks(input)?,
            },
            [kind @ (10 | 11)] => LoggedWrite::ChangeTables {
                shard: ShardId(u16::from_le_bytes(take(input)?)),
                dropped: take_numbers(input)?,
                redefined: match kind {
                    10 => Vec::new(),
                    _ => take_redefined(input)?,
                },
            },
            _ => return None,
        });
    }
    Some(writes)
}

fn take_redefined(input: &mut &[u8]) -> Option<Vec<Redefined>> {
    let count = u32::from_le_bytes(take(input)?);
    let tables = (0..count).map(|_| {
        Some(Redefined {
            number: TableNumber::from_le_bytes(take(input)?),
            name: std::str::from_utf8(take_bytes(input)?).ok()?.into(),
            definition: take_bytes(input)?.into(),
        })
    });
    tables.collect()
}

pub(crate) fn put_numbers(out: &mut Vec<u8>, numbers: impl ExactSizeIterator<Item = TableNumber>) {
    out.extend((numbers.len() as u32).to_le_bytes());
    out.extend(numbers.flat_map(TableNumber::to_le_bytes));
}

pub(crate) fn take_numbers(input: &mut &[u8]) -> Option<Vec<TableNumber>> {
    let count = u32::from_le_bytes(take(input)?);
    let numbers = (0..count).map(|_| Some(TableNumber::from_le_bytes(take(input)?)));
    numbers.collect()
}

/// Added to the number of columns of an index if values follow for rows that lack some of them.
const HAS_MISSING: u16 = 1 << 15;
/// The same if these bytes have more than values, which older versions can't read. See [`Known`].
const HAS_MORE: u16 = 1 << 14;

pub(crate) fn put_index(
    out: &mut Vec<u8>,
    index: TableNumber,
    table: TableNumber,
    columns: &[u16],
    missing: &[u8],
) {
    out.extend(index.to_le_bytes());
    out.extend(table.to_le_bytes());
    let flag = match missing {
        [] => 0,
        _ if Known::has_more(missing) => HAS_MORE,
        _ => HAS_MISSING,
    };
    out.extend((columns.len() as u16 | flag).to_le_bytes());
    out.extend(columns.iter().flat_map(|c| c.to_le_bytes()));
    if !missing.is_empty() {
        put_bytes(out, missing);
    }
}

/// The number of an index, that of its table, its columns, and the values for rows that lack them.
type StoredIndex = (TableNumber, TableNumber, Arc<[u16]>, Arc<[u8]>);

pub(crate) fn take_index(input: &mut &[u8]) -> Option<StoredIndex> {
    let index = TableNumber::from_le_bytes(take(input)?);
    let table = TableNumber::from_le_bytes(take(input)?);
    let count = u16::from_le_bytes(take(input)?);
    let columns =
        (0..count & !(HAS_MISSING | HAS_MORE)).map(|_| Some(u16::from_le_bytes(take(input)?)));
    let columns = columns.collect::<Option<_>>()?;
    let missing = match count & (HAS_MISSING | HAS_MORE) {
        0 => [].into(),
        _ => take_bytes(input)?.into(),
    };
    Some((index, table, columns, missing))
}

fn put_addition(out: &mut Vec<u8>, addition: &Addition) {
    let Addition {
        column,
        amount,
        at_least,
        at_most,
    } = addition;
    out.extend(column.to_le_bytes());
    for value in [amount, at_least, at_most] {
        value.store(out);
    }
}

fn take_addition(input: &mut &[u8]) -> Option<Addition> {
    Some(Addition {
        column: u16::from_le_bytes(take(input)?),
        amount: Value::load(input)?,
        at_least: Value::load(input)?,
        at_most: Value::load(input)?,
    })
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u32).to_le_bytes());
    out.extend(bytes);
}

pub(crate) fn put_row_key(out: &mut Vec<u8>, key: &RowKey) {
    out.extend(key.table.to_le_bytes());
    out.extend(key.place.to_le_bytes());
    put_bytes(out, &key.key);
}

pub(crate) fn take_row_key(input: &mut &[u8]) -> Option<RowKey> {
    Some(RowKey {
        table: TableNumber::from_le_bytes(take(input)?),
        place: RowPlace::from_le_bytes(take(input)?),
        key: take_bytes(input)?.into(),
    })
}

pub(crate) fn take_bytes<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = u32::from_le_bytes(take(input)?);
    let (head, rest) = input.split_at_checked(len as usize)?;
    *input = rest;
    Some(head)
}

pub(crate) fn put_attempt(out: &mut Vec<u8>, a: Attempt) {
    out.extend(a.coordinator.0.to_le_bytes());
    out.extend(a.number.to_le_bytes());
}

pub(crate) fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = input.split_first_chunk::<N>()?;
    *input = rest;
    Some(*head)
}

pub(crate) fn take_attempt(input: &mut &[u8]) -> Option<Attempt> {
    Some(Attempt {
        coordinator: ShardId(u16::from_le_bytes(take(input)?)),
        number: AttemptNumber::from_le_bytes(take(input)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::RowRange;

    #[test]
    fn every_record_survives_encoding() {
        let attempt = Attempt {
            coordinator: ShardId(3),
            number: AttemptNumber::new(99),
        };
        let key = RowKey {
            table: TableNumber::new(7),
            place: RowPlace::new(65_535),
            key: [1, 2, 3].into(),
        };
        let changed = |expected, value| LoggedWrite::ChangeRow {
            key: key.clone(),
            expected,
            value,
        };
        let writes = vec![
            changed(Some(Time::new(1 << 60)), Some([5; 9].into())),
            changed(Some(Time::new(1)), None),
            changed(None, Some([].into())),
            changed(None, None),
            LoggedWrite::Add {
                key: key.clone(),
                additions: vec![
                    Addition {
                        column: 2,
                        amount: Value::Int(-5),
                        at_least: Value::Int(i64::MIN + 5),
                        at_most: Value::Int(i64::MAX),
                    },
                    Addition {
                        column: 700,
                        amount: Value::Numeric("0.50".parse().unwrap()),
                        at_least: Value::Numeric("-99.99".parse().unwrap()),
                        at_most: Value::Numeric("99.49".parse().unwrap()),
                    },
                ],
            },
            LoggedWrite::Unchanged {
                key: key.clone(),
                version: Time::new(1 << 60),
            },
            LoggedWrite::Exists { key: key.clone() },
            LoggedWrite::BuildIndex {
                shard: ShardId(3),
                index: TableNumber::new(9),
                table: TableNumber::new(7),
                columns: [4, 0].into(),
                missing: [].into(),
            },
            LoggedWrite::BuildIndex {
                shard: ShardId(3),
                index: TableNumber::new(9),
                table: TableNumber::new(7),
                columns: [4].into(),
                missing: [4, 0, 1, 1].into(),
            },
            LoggedWrite::ChangeTables {
                shard: ShardId(3),
                dropped: vec![TableNumber::new(7), TableNumber::new(9)],
                redefined: Vec::new(),
            },
            LoggedWrite::ChangeTables {
                shard: ShardId(0),
                dropped: vec![TableNumber::new(8)],
                redefined: vec![Redefined {
                    number: TableNumber::new(7),
                    name: "other".into(),
                    definition: [1, 2].into(),
                }],
            },
            LoggedWrite::Reread {
                shard: ShardId(3),
                since: Time::new(8),
                looks: [
                    Look::Row(key.clone()),
                    Look::Rows {
                        table: TableNumber::new(7),
                        range: RowRange::default(),
                    },
                    Look::Index {
                        table: TableNumber::new(7),
                        index: TableNumber::new(9),
                        range: RowRange {
                            start: [1, 2].into(),
                            end: Some([3].into()),
                        },
                    },
                ]
                .into(),
            },
            LoggedWrite::InsertRow {
                key: key.clone(),
                value: [].into(),
            },
            LoggedWrite::CreateTable {
                name: "número".into(),
                definition: [9; 300].into(),
            },
        ];
        for write in &writes {
            let mut bytes = Vec::new();
            put_writes(&mut bytes, std::slice::from_ref(write));
            assert_eq!(bytes.len() - 4, write.encoded_len());
        }
        let entries = [
            Record::Applied {
                writes: writes.clone(),
            },
            Record::Prepared {
                participants: vec![ShardId(4), ShardId(65_534)],
                writes: Vec::new(),
            },
            Record::Held {
                attempt,
                prepared_at: Time::new(8),
                writes: writes.clone(),
            },
            Record::Staged {
                attempt,
                prepared_at: Time::new(8),
                participants: vec![ShardId(4), ShardId(65_534)],
                writes: writes.clone(),
            },
            Record::Refused { attempt },
            Record::Decided {
                attempt: AttemptNumber::new(9),
                writes,
            },
            Record::Attempts {
                until: AttemptNumber::new(13),
            },
            Record::Committed {
                hold: AttemptNumber::new(9),
            },
            Record::Aborted {
                hold: AttemptNumber::new(9),
            },
            Record::Posted {
                attempt,
                posted_at: Time::new(10),
            },
            Record::Released { attempt },
            Record::Ceiling {
                until: Time::new(12),
            },
        ]
        .map(|record| Entry {
            at: Time::new(11),
            record,
        });
        let mut bytes = Vec::new();
        for entry in &entries {
            entry.encode(&mut bytes);
        }
        let mut input = bytes.as_slice();
        for entry in &entries {
            assert_eq!(Entry::decode(&mut input).as_ref(), Some(entry));
        }
        assert!(input.is_empty());
        assert_eq!(Record::decode(&mut [200u8].as_slice()), None);
        // What was a transfer once.
        let old = [&[1, 1, 0, 0, 0, 2], &[0; 64][..]].concat();
        assert_eq!(Record::decode(&mut &*old), None);
        // A count that promises more than there is.
        assert_eq!(
            Record::decode(&mut [1, 255, 255, 255, 255].as_slice()),
            None
        );
    }
}
