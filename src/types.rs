//! The public vocabulary: ids, accounts, transfers and the reasons a request can fail.

use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::store::Direction;

/// Identifies one shard. The number of shards is fixed when a ledger is created.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ShardId(pub u16);

/// An account id. It decides which shard the account lives on, so any node can route a request
/// without a directory lookup.
///
/// Any 128-bit value works. UUIDv7 is the recommended kind: [`AccountId::now_v7`] makes one, and an
/// existing [`Uuid`] converts without loss.
///
/// The shard is the lowest 16 bits, modulo the number of shards. Those bits are random in an
/// ordinary UUIDv7, so accounts spread out evenly. Transfers within a shard are faster, so use
/// [`beside`](Self::beside) to put accounts that often trade with each other together.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AccountId(pub u128);

impl AccountId {
    const SHARD_BITS: u128 = 0xffff;

    /// Makes a new UUIDv7 on a random shard.
    pub fn now_v7() -> Self {
        Uuid::now_v7().into()
    }

    /// Changes the last 16 bits so that the account lives on the same shard as `other`, whatever
    /// the number of shards. A UUIDv7 stays a valid UUIDv7.
    pub fn beside(self, other: Self) -> Self {
        Self(self.0 & !Self::SHARD_BITS | other.0 & Self::SHARD_BITS)
    }

    /// Changes the last 16 bits to name a shard, which must exist in the ledger.
    pub fn on_shard(self, shard: ShardId) -> Self {
        Self(self.0 & !Self::SHARD_BITS | u128::from(shard.0))
    }

    /// The shard of this account in a ledger with `shard_count` shards.
    ///
    /// This rule is part of the storage format. Changing it would lose track of every account.
    pub fn shard(self, shard_count: u16) -> ShardId {
        ShardId((self.0 & Self::SHARD_BITS) as u16 % shard_count)
    }
}

impl From<Uuid> for AccountId {
    fn from(id: Uuid) -> Self {
        Self(id.as_u128())
    }
}

impl From<AccountId> for Uuid {
    fn from(id: AccountId) -> Self {
        Self::from_u128(id.0)
    }
}

impl fmt::Debug for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AccountId({self})")
    }
}

/// Writes the id as a UUID.
impl fmt::Display for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Uuid::from(*self).fmt(f)
    }
}

/// Chosen by the caller, and the key that makes retries safe: sending the same transfer again with
/// the same id never posts it twice. An id belongs to one transfer in the whole database.
///
/// Any 128-bit value works. UUIDv7 is the recommended kind: [`TransferId::now_v7`] makes one, an
/// existing [`Uuid`] converts without loss. The time inside it is the client's, so the ledger never
/// uses it for ordering.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TransferId(pub u128);

impl TransferId {
    /// Makes a new UUIDv7. Ids made by one process always increase.
    pub fn now_v7() -> Self {
        Uuid::now_v7().into()
    }

    /// Changes the last 16 bits so that the shard of `account` also checks this id. That saves
    /// messages and disk syncs if `account` is one of the transfer's accounts. A UUIDv7 stays a
    /// valid UUIDv7.
    pub fn beside(self, account: AccountId) -> Self {
        Self(AccountId(self.0).beside(account).0)
    }

    /// The shard that keeps this id unique, by the same rule as [`AccountId::shard`].
    pub fn shard(self, shard_count: u16) -> ShardId {
        AccountId(self.0).shard(shard_count)
    }
}

impl From<Uuid> for TransferId {
    fn from(id: Uuid) -> Self {
        Self(id.as_u128())
    }
}

impl From<TransferId> for Uuid {
    fn from(id: TransferId) -> Self {
        Self::from_u128(id.0)
    }
}

/// Writes the id as a UUID.
impl fmt::Display for TransferId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Uuid::from(*self).fmt(f)
    }
}

/// Groups accounts that can trade with each other, normally one per currency.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LedgerCode(pub u32);

/// A limit that the ledger enforces on every transfer. Held amounts count against it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BalanceLimit {
    None,
    /// The account can't spend more than it has received, such as a customer's wallet.
    DebitsWithinCredits,
    /// The mirror image, for accounts that normally carry a debit balance.
    CreditsWithinDebits,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    pub id: AccountId,
    pub ledger: LedgerCode,
    pub limit: BalanceLimit,
}

/// Moves `amount` from `debit` to `credit`. Both sides always change by the same amount.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transfer {
    pub id: TransferId,
    pub debit: AccountId,
    pub credit: AccountId,
    pub amount: u128,
}

/// An account with its running totals.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountBalance {
    pub account: Account,
    /// Nanoseconds since the Unix epoch.
    pub opened_at: u64,
    pub debits_posted: u128,
    pub credits_posted: u128,
    /// Held by transactions that other shards take part in and that are not finished here yet.
    pub debits_pending: u128,
    pub credits_pending: u128,
}

/// Names a row of an ordinary SQL table. The SQL layer decides what the bytes mean.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct RowKey {
    pub table: u32,
    /// Decides the shard, in the same way as the lowest 16 bits of an id.
    pub place: u16,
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

/// One change in a [`Transaction`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Write {
    OpenAccount(Account),
    Transfer(Transfer),
    InsertRow {
        key: RowKey,
        value: Arc<[u8]>,
    },
    /// Replaces a row, deletes it, or makes a new one. Fails if the row is not as expected any more.
    ChangeRow {
        key: RowKey,
        /// The posting time of the row that is there now, or `None` if there is no row.
        expected: Option<u64>,
        /// `None` if there is no row afterwards.
        value: Option<Arc<[u8]>>,
    },
    /// Shard 0 keeps all tables, and numbers them from 0 in the order they were made.
    CreateTable {
        name: Arc<str>,
        definition: Arc<[u8]>,
    },
}

/// Changes that all take effect at the same moment, or not at all.
///
/// They are checked in the order they were added. So a transfer can use an account that was opened
/// before it, and spend money that came in before it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transaction {
    pub(crate) writes: Vec<Write>,
    /// The writes with these indexes must be new. A duplicate rejects the transaction.
    pub(crate) must_be_new: std::collections::BTreeSet<usize>,
    /// The transaction gets a later time than this one. [`crate::Ledger`] fills it in.
    pub(crate) after: u64,
}

impl Transaction {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn open_account(&mut self, account: Account) -> &mut Self {
        self.writes.push(Write::OpenAccount(account));
        self
    }

    pub fn transfer(&mut self, transfer: Transfer) -> &mut Self {
        self.writes.push(Write::Transfer(transfer));
        self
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
pub struct CommitReceipt {
    /// Nanoseconds since the Unix epoch. If everything was a duplicate, the latest of their times.
    pub posted_at: u64,
    /// The changes that were already in the database, in order. They were not made again.
    pub duplicates: Vec<Duplicate>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Duplicate {
    /// Position in the transaction, from 0.
    pub index: usize,
    /// When the change was first made.
    pub posted_at: u64,
}

/// Proof that a transfer is on disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    /// Nanoseconds since the Unix epoch. Every shard of a transfer stores the same value.
    pub posted_at: u64,
    /// True if an earlier request had already posted this transfer.
    pub duplicate: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostedTransfer {
    pub transfer: Transfer,
    pub posted_at: u64,
}

/// Posted debits and credits, of one account or of all accounts with one ledger code on one shard.
///
/// For a ledger code, added over all shards with [`u128::wrapping_add`], `debits_posted` equals
/// `credits_posted` whenever `pending_holds` is zero everywhere. The totals wrap around at 2^128.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Totals {
    pub debits_posted: u128,
    pub credits_posted: u128,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardSummary {
    pub accounts: usize,
    /// Transfers that this shard has a part in, so one transfer can count on up to three shards:
    /// those of its accounts and of its id.
    pub posted_transfers: usize,
    /// Transactions across shards that this shard has not finished yet.
    pub pending_holds: usize,
    pub totals: std::collections::BTreeMap<LedgerCode, Totals>,
}

/// Why the ledger refused a request. A refused request changed no balance, so the same id can be
/// sent again once the cause is fixed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reject {
    UnknownShard(ShardId),
    AccountNotFound(AccountId),
    /// The account exists with a different ledger or limit.
    AccountConflict(AccountId),
    /// The id already belongs to a different transfer.
    TransferConflict(TransferId),
    LedgerMismatch,
    ZeroAmount,
    SameAccount,
    LimitExceeded(AccountId),
    BalanceOverflow(AccountId),
    /// The change with this index was already made, and the transaction needed it to be new. Only
    /// SQL statements ask for that.
    AlreadyExists(usize),
    /// Somebody else has changed the row that the change with this index is about, after it was
    /// read. Only SQL statements change rows.
    RowChanged(usize),
    EmptyTransaction,
    TransactionTooLarge,
    /// A shard that the transaction needs has stopped, so it was called off.
    ShardUnavailable(ShardId),
}

impl fmt::Display for Reject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownShard(s) => write!(f, "shard {} does not exist", s.0),
            Self::AccountNotFound(a) => write!(f, "account {a} does not exist"),
            Self::AccountConflict(a) => {
                write!(f, "account {a} already exists with other settings")
            }
            Self::TransferConflict(t) => {
                write!(f, "transfer id {t} belongs to a different transfer")
            }
            Self::LedgerMismatch => write!(f, "the accounts belong to different ledgers"),
            Self::ZeroAmount => write!(f, "the amount is zero"),
            Self::SameAccount => write!(f, "the debit and credit accounts are the same"),
            Self::LimitExceeded(a) => write!(f, "account {a} would exceed its balance limit"),
            Self::BalanceOverflow(a) => write!(f, "the balance of account {a} would overflow"),
            Self::AlreadyExists(index) => write!(f, "change {index} was already made"),
            Self::RowChanged(index) => {
                write!(f, "the row of change {index} has changed in the meantime")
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
    /// may or may not have taken effect. Send it again with the same id when the shard is back.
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
    /// Another process has this ledger open.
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
            Self::AlreadyExists(p) => write!(f, "{} already holds a ledger", p.display()),
            Self::NotFound(p) => write!(f, "{} does not hold a ledger", p.display()),
            Self::Locked(p) => write!(f, "{} is open in another process", p.display()),
            Self::InvalidShardCount => write!(f, "a ledger needs at least one shard"),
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
