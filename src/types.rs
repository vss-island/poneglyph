//! The vocabulary that everything else shares: shards, rows, transactions and the reasons a request can
//! fail.

use std::collections::BTreeMap;
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::looks::Look;
use crate::numbers::{RowPlace, StepNumber, TableNumber, Time};
use crate::positions::Positions;
use crate::sql::change::Step;
use crate::store::Direction;

/// Identifies one shard. The number of shards is fixed when a database is created.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ShardId(pub u16);

/// Names a row of a table. The SQL layer decides what the bytes mean.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct RowKey {
    pub table: TableNumber,
    pub place: RowPlace,
    #[serde(with = "crate::at_once")]
    pub key: Arc<[u8]>,
}

/// The rows of a table whose keys lie between two others, in the order of their bytes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) struct RowRange {
    pub start: Vec<u8>,
    /// The first key that doesn't belong to it any more, or `None` if there is no such key.
    pub end: Option<Vec<u8>>,
}

impl RowRange {
    pub fn contains(&self, key: &[u8]) -> bool {
        key >= &*self.start && self.end.as_ref().is_none_or(|end| key < &**end)
    }

    /// What is left for a read that has come to `key`, which must be in the range.
    pub fn beyond(mut self, key: &[u8], direction: Direction) -> Self {
        match direction {
            Direction::Ascending => {
                self.start = key.to_vec();
                self.start.push(0);
            }
            Direction::Descending => self.end = Some(key.to_vec()),
        }
        self
    }
}

/// One change in a [`Transaction`], as a client asks for it. The log has a
/// [`LoggedWrite`](crate::record::LoggedWrite) instead.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Write {
    InsertRow {
        key: RowKey,
        #[serde(with = "crate::at_once")]
        value: Arc<[u8]>,
    },
    /// Replaces a row, deletes it, or makes a new one. Fails if the row is not as expected any more.
    ChangeRow {
        key: RowKey,
        /// The posting time of the row that is there now, or `None` if there is no row.
        expected: Option<Time>,
        /// `None` if there is no row afterwards.
        #[serde(with = "crate::at_once::optional")]
        value: Option<Arc<[u8]>>,
    },
    /// Changes the row that is there at the commit, whichever version that is. The shard works out what
    /// comes of it before it writes or holds anything. Fails if a step doesn't apply to the row any more,
    /// or if there is no row and none to insert.
    Update {
        key: RowKey,
        /// What to do with the row, one after another. The numbers are those in
        /// [`Transaction::steps`].
        steps: Vec<StepNumber>,
        /// The row to insert if there is none.
        #[serde(with = "crate::at_once::optional")]
        otherwise: Option<Arc<[u8]>>,
    },
    /// Changes nothing, but fails if the row is another version than this one, or gone. Nobody can change it
    /// until the transaction is decided.
    Unchanged {
        key: RowKey,
        /// The posting time of the row.
        version: Time,
    },
    /// Changes nothing, but fails if there is no row, unless the same transaction makes it. Until the
    /// transaction is decided, nobody can delete the row, but it can change. Another write can have the
    /// same key.
    Exists { key: RowKey },
    /// Changes nothing, but fails if anything has changed where the transaction has looked on one shard. Until it is
    /// decided, nobody can write there. A transaction has one for each shard at most.
    Reread {
        shard: ShardId,
        /// The time that it has read as of.
        since: Time,
        looks: Arc<[Look]>,
    },
    /// Shard 0 keeps all tables, and numbers them from 0 in the order they were made.
    CreateTable {
        /// The one that the transaction has used already, for rows of the table. Fails if the table would get another.
        number: Option<TableNumber>,
        name: Arc<str>,
        /// Empty if the transaction has dropped the table again. Then it only takes a number.
        definition: Arc<[u8]>,
        /// The tables that the definition is about, except for new ones. Fails if one of them has been
        /// dropped or redefined.
        needs: Vec<(TableNumber, Version)>,
    },
    /// Drops and redefines tables and indexes on one shard. A transaction must do that on all shards.
    ChangeTables {
        shard: ShardId,
        dropped: Vec<TableNumber>,
        redefined: Vec<Redefined>,
        /// How often the list of tables had changed when the client looked for what depends on them. Shard 0 fails if it
        /// has changed since.
        changes: u64,
    },
    /// Tells one shard that there is an index. It must be in the list of tables already, because its number comes
    /// from there.
    BuildIndex {
        shard: ShardId,
        index: TableNumber,
        table: TableNumber,
        /// Their positions.
        columns: Arc<[u16]>,
        /// See [`missing_values`](crate::indexes::missing_values).
        missing: Arc<[u8]>,
    },
}

impl Write {
    /// Whether it changes the list of tables, or what a shard knows of it.
    pub fn is_about_tables(&self) -> bool {
        matches!(
            self,
            Self::CreateTable { .. } | Self::ChangeTables { .. } | Self::BuildIndex { .. }
        )
    }
}

/// A table or an index that gets another definition, and keeps its number and its rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Redefined {
    pub number: TableNumber,
    /// This and the definition are only there for shard 0. The others just refuse what was planned for the old
    /// definition.
    pub name: Arc<str>,
    pub definition: Arc<[u8]>,
}

/// How often a table was redefined.
pub(crate) type Version = u32;

/// The versions of the tables that a transaction writes to, as its client knows them. Those that were never
/// redefined can be left out.
pub(crate) type Versions = BTreeMap<TableNumber, Version>;

/// What the [`Write::Update`]s of a transaction do. Many rows can share a step.
pub(crate) type Steps = BTreeMap<StepNumber, Arc<Step>>;

/// Until when it is known that no row refers to those that a transaction deletes, by their table. If one can
/// have been made later, the deletion is refused.
pub(crate) type Unreferenced = BTreeMap<TableNumber, Time>;

/// Changes that all take effect at the same moment, or not at all.
///
/// The writes are checked in their order, and the first one with a problem is the reason for a refusal.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Transaction {
    pub(crate) writes: Vec<Write>,
    /// The writes with these indexes must be new. A duplicate rejects the transaction.
    pub(crate) must_be_new: Positions,
    pub(crate) steps: Steps,
    /// Must have the table of every row that is deleted.
    pub(crate) unreferenced: Unreferenced,
    /// Fails if one of these tables has been redefined since.
    pub(crate) versions: Versions,
    /// The transaction gets a later time than this one. [`crate::ledger::Ledger`] fills it in.
    pub(crate) after: Time,
}

impl Transaction {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.writes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }
}

/// Proof that a whole transaction is on disk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CommitReceipt {
    /// Nanoseconds since the Unix epoch. If everything was a duplicate, the latest of their times.
    pub posted_at: Time,
    /// The changes that were already in the database, in order. They were not made again.
    pub duplicates: Vec<Duplicate>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Duplicate {
    /// Position in the transaction, from 0.
    pub index: usize,
    /// When the change was first made.
    pub posted_at: Time,
}

/// Why a transaction was refused. Then it has changed nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reject {
    /// The change with this index was already made, and the transaction needed it to be new.
    AlreadyExists(usize),
    /// Somebody else has changed the row that the change with this index is about, after it was
    /// read.
    RowChanged(usize),
    /// Something that the transaction has read has changed.
    ReadChanged(usize),
    /// The row that the change with this index needs isn't there.
    Missing(usize),
    /// Another row may refer to the one that the change with this index deletes, and was made after the
    /// client has looked for such rows.
    Referenced(usize),
    /// The table that the change with this index is about has been dropped or redefined.
    Outdated(usize),
    /// The list of tables has changed since the client has read it for the change with this index.
    TablesChanged(usize),
    EmptyTransaction,
    TransactionTooLarge,
    /// A shard that the transaction needs has stopped, so it was called off.
    ShardUnavailable(ShardId),
}

impl fmt::Display for Reject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyExists(index) => write!(f, "change {index} was already made"),
            Self::RowChanged(index) => {
                write!(f, "the row of change {index} has changed in the meantime")
            }
            Self::ReadChanged(_) => {
                write!(f, "something that the transaction has read has changed")
            }
            Self::Missing(index) => write!(f, "the row that change {index} needs is missing"),
            Self::Referenced(index) => write!(
                f,
                "another row may refer to that of change {index} in the meantime"
            ),
            Self::Outdated(index) => {
                write!(f, "the table of change {index} was dropped or altered")
            }
            Self::TablesChanged(index) => {
                write!(
                    f,
                    "other tables were made, altered or dropped before change {index}"
                )
            }
            Self::EmptyTransaction => write!(f, "the transaction is empty"),
            Self::TransactionTooLarge => write!(f, "the transaction is too large"),
            Self::ShardUnavailable(s) => write!(f, "shard {} is unavailable", s.0),
        }
    }
}

#[derive(Debug)]
pub enum Error {
    Rejected(Reject),
    /// The shard stopped before it answered, or the connection to its node broke. So the request
    /// may or may not have taken effect.
    Unavailable {
        shard: ShardId,
        /// The disk error that stopped the shard, or its missing connection.
        cause: Option<String>,
    },
    /// The files on disk contradict themselves. No history was changed.
    Corrupt {
        path: PathBuf,
        detail: String,
    },
    /// The database has a SQL table that this version can't read.
    UnknownTableFormat(String),
    AlreadyExists(PathBuf),
    NotFound(PathBuf),
    /// Another process has this database open.
    Locked(PathBuf),
    InvalidShardCount,
    /// Something is wrong with the cluster file, or it doesn't fit the directory.
    Cluster(String),
    /// A backup can't be made in this place, or can't be restored in this way.
    Backup(String),
    /// A shard on another node couldn't answer a question.
    Remote {
        shard: ShardId,
        detail: String,
    },
    Io(io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(r) => write!(f, "rejected: {r}"),
            Self::Unavailable { shard, cause } => {
                write!(
                    f,
                    "shard {} gave no answer, so the outcome is unknown",
                    shard.0
                )?;
                match cause {
                    Some(cause) => write!(f, ": {cause}"),
                    None => Ok(()),
                }
            }
            Self::Corrupt { path, detail } => write!(f, "{} is corrupt: {detail}", path.display()),
            Self::UnknownTableFormat(name) => {
                write!(f, "the definition of table \"{name}\" can't be read")
            }
            Self::AlreadyExists(p) => write!(f, "{} already holds a database", p.display()),
            Self::NotFound(p) => write!(f, "{} does not hold a database", p.display()),
            Self::Locked(p) => write!(f, "{} is open in another process", p.display()),
            Self::InvalidShardCount => write!(f, "a database needs at least one shard"),
            Self::Cluster(detail) | Self::Backup(detail) => write!(f, "{detail}"),
            Self::Remote { shard, detail } => write!(f, "shard {}: {detail}", shard.0),
            Self::Io(e) => write!(f, "I/O error: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<Reject> for Error {
    fn from(r: Reject) -> Self {
        Self::Rejected(r)
    }
}
