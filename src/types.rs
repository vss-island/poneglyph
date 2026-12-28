//! The public vocabulary: ids, accounts, transfers and the reasons a request can fail.

use std::fmt;
use std::io;
use std::path::PathBuf;

/// Identifies one shard. The number of shards is fixed when a ledger is created.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ShardId(pub u16);

/// An account id that carries the shard its account lives on.
///
/// The top 16 bits are the shard and the other 112 bits are chosen by the caller, so any node can
/// route a request without a directory lookup. Moving a shard to another machine does not change
/// the ids of its accounts.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AccountId(u128);

impl AccountId {
    const LOCAL_BITS: u32 = 112;

    /// Returns `None` if `local` does not fit in 112 bits.
    pub fn new(shard: ShardId, local: u128) -> Option<Self> {
        (local >> Self::LOCAL_BITS == 0)
            .then_some(Self(u128::from(shard.0) << Self::LOCAL_BITS | local))
    }

    pub fn from_u128(raw: u128) -> Self {
        Self(raw)
    }

    pub fn as_u128(self) -> u128 {
        self.0
    }

    pub fn shard(self) -> ShardId {
        ShardId((self.0 >> Self::LOCAL_BITS) as u16)
    }

    /// The part of the id within the shard.
    pub fn local(self) -> u128 {
        self.0 & ((1 << Self::LOCAL_BITS) - 1)
    }
}

impl fmt::Debug for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AccountId({self})")
    }
}

impl fmt::Display for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.shard().0, self.local())
    }
}

/// Chosen by the caller, and the key that makes retries safe: sending the same transfer again with
/// the same id never posts it twice.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TransferId(pub u128);

/// Groups accounts that can trade with each other, normally one per currency.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LedgerCode(pub u32);

/// A limit that the ledger enforces on every transfer. Held amounts count against it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BalanceLimit {
    None,
    /// The account can't spend more than it has received, such as a customer's wallet.
    DebitsWithinCredits,
    /// The mirror image, for accounts that normally carry a debit balance.
    CreditsWithinDebits,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Account {
    pub id: AccountId,
    pub ledger: LedgerCode,
    pub limit: BalanceLimit,
}

/// Moves `amount` from `debit` to `credit`. Both sides always change by the same amount.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transfer {
    pub id: TransferId,
    pub debit: AccountId,
    pub credit: AccountId,
    pub amount: u128,
}

/// An account with its running totals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccountBalance {
    pub account: Account,
    pub debits_posted: u128,
    pub credits_posted: u128,
    /// Held by cross-shard transfers that are not finished on this shard yet.
    pub debits_pending: u128,
    pub credits_pending: u128,
}

/// Proof that a transfer is on disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    /// Nanoseconds since the Unix epoch. Both shards of a transfer store the same value.
    pub posted_at: u64,
    /// True if an earlier request had already posted this transfer.
    pub duplicate: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PostedTransfer {
    pub transfer: Transfer,
    pub posted_at: u64,
}

/// Totals of one ledger code on one shard.
///
/// Added over all shards with [`u128::wrapping_add`], `debits_posted` equals `credits_posted`
/// whenever `pending_holds` is zero everywhere. The totals wrap around at 2^128.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Totals {
    pub debits_posted: u128,
    pub credits_posted: u128,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardSummary {
    pub accounts: usize,
    pub posted_transfers: usize,
    /// Cross-shard transfers that this shard has not finished yet.
    pub pending_holds: usize,
    pub totals: std::collections::BTreeMap<LedgerCode, Totals>,
}

/// Why the ledger refused a request. A refused request changed no balance, so the same id can be
/// sent again once the cause is fixed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
    /// The other side's shard has stopped, so the transfer was called off.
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
                write!(f, "transfer id {} belongs to a different transfer", t.0)
            }
            Self::LedgerMismatch => write!(f, "the accounts belong to different ledgers"),
            Self::ZeroAmount => write!(f, "the amount is zero"),
            Self::SameAccount => write!(f, "the debit and credit accounts are the same"),
            Self::LimitExceeded(a) => write!(f, "account {a} would exceed its balance limit"),
            Self::BalanceOverflow(a) => write!(f, "the balance of account {a} would overflow"),
            Self::ShardUnavailable(s) => write!(f, "shard {} is unavailable", s.0),
        }
    }
}

#[derive(Debug)]
pub enum Error {
    Rejected(Reject),
    /// The shard stopped before it answered, so the request may or may not have taken effect.
    /// Reopen the ledger and send it again with the same id.
    Unavailable(ShardId),
    /// The files on disk contradict themselves. Nothing was changed.
    Corrupt {
        path: PathBuf,
        detail: String,
    },
    AlreadyExists(PathBuf),
    NotFound(PathBuf),
    /// Another process has this ledger open.
    Locked(PathBuf),
    InvalidShardCount,
    Io(io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(r) => write!(f, "rejected: {r}"),
            Self::Unavailable(s) => {
                write!(f, "shard {} stopped, so the outcome is unknown", s.0)
            }
            Self::Corrupt { path, detail } => write!(f, "{} is corrupt: {detail}", path.display()),
            Self::AlreadyExists(p) => write!(f, "{} already holds a ledger", p.display()),
            Self::NotFound(p) => write!(f, "{} does not hold a ledger", p.display()),
            Self::Locked(p) => write!(f, "{} is open in another process", p.display()),
            Self::InvalidShardCount => write!(f, "a ledger needs at least one shard"),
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
