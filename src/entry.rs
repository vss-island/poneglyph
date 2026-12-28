//! How a shard's data looks in its [`Store`](crate::store::Store): keys and values, as bytes (see
//! `docs/store-format.md`).
//!
//! The first byte of a key says what it is about. Numbers in keys are big-endian, so that the order
//! of the bytes is the order of the numbers.

use crate::record::{Lsn, limit_code, take, take_limit};
use crate::store::Keys;
use crate::types::{
    Account, AccountBalance, AccountId, LedgerCode, PostedTransfer, RowKey, RowRange, ShardId,
    Totals, Transfer, TransferId,
};

const ACCOUNT: u8 = 1;
const TRANSFER: u8 = 2;
const HISTORY: u8 = 3;
const ROW: u8 = 4;
const DECISION: u8 = 5;

const HISTORY_PREFIX: usize = 17;

/// What the Bloom filters know: transfer ids, rows, and which accounts have history. Accounts are
/// all in memory, and decisions are hardly ever looked up.
pub(crate) fn filter_key(key: &[u8]) -> Option<&[u8]> {
    match key[0] {
        TRANSFER | ROW => Some(key),
        HISTORY => Some(&key[..HISTORY_PREFIX]),
        _ => None,
    }
}

fn key<const N: usize>(tag: u8, id: [u8; N]) -> Vec<u8> {
    [&[tag], &id[..]].concat()
}

pub(crate) fn account_key(id: AccountId) -> Vec<u8> {
    key(ACCOUNT, id.0.to_be_bytes())
}

pub(crate) fn all_accounts() -> Keys {
    Keys::with_prefix(&[ACCOUNT])
}

pub(crate) fn encode_account(a: &AccountBalance) -> Vec<u8> {
    let mut out = Vec::with_capacity(77);
    out.extend(a.account.ledger.0.to_le_bytes());
    out.push(limit_code(a.account.limit));
    out.extend(a.opened_at.to_le_bytes());
    for total in [
        a.debits_posted,
        a.credits_posted,
        a.debits_pending,
        a.credits_pending,
    ] {
        out.extend(total.to_le_bytes());
    }
    out
}

pub(crate) fn decode_account(key: &[u8], mut value: &[u8]) -> Option<AccountBalance> {
    let input = &mut value;
    let account = AccountBalance {
        account: Account {
            id: AccountId(u128::from_be_bytes(key.get(1..)?.try_into().ok()?)),
            ledger: LedgerCode(u32::from_le_bytes(take(input)?)),
            limit: take_limit(input)?,
        },
        opened_at: u64::from_le_bytes(take(input)?),
        debits_posted: take_u128(input)?,
        credits_posted: take_u128(input)?,
        debits_pending: take_u128(input)?,
        credits_pending: take_u128(input)?,
    };
    input.is_empty().then_some(account)
}

pub(crate) fn transfer_key(id: TransferId) -> Vec<u8> {
    key(TRANSFER, id.0.to_be_bytes())
}

pub(crate) fn all_transfers() -> Keys {
    Keys::with_prefix(&[TRANSFER])
}

pub(crate) fn encode_transfer(t: &PostedTransfer) -> Vec<u8> {
    let mut out = Vec::with_capacity(56);
    out.extend(t.transfer.debit.0.to_le_bytes());
    out.extend(t.transfer.credit.0.to_le_bytes());
    out.extend(t.transfer.amount.to_le_bytes());
    out.extend(t.posted_at.to_le_bytes());
    out
}

pub(crate) fn decode_transfer(key: &[u8], mut value: &[u8]) -> Option<PostedTransfer> {
    let input = &mut value;
    let transfer = PostedTransfer {
        transfer: Transfer {
            id: TransferId(u128::from_be_bytes(key.get(1..)?.try_into().ok()?)),
            debit: AccountId(take_u128(input)?),
            credit: AccountId(take_u128(input)?),
            amount: take_u128(input)?,
        },
        posted_at: u64::from_le_bytes(take(input)?),
    };
    input.is_empty().then_some(transfer)
}

/// The order of an account's transfers. No two of them have the same place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Place {
    pub posted_at: u64,
    /// The shard that decided the transaction. Two shards can post at the same time.
    pub coordinator: ShardId,
    /// The position in this shard's part of the transaction.
    pub index: u16,
}

/// One transfer in the history of one account.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HistoryEntry {
    pub transfer: PostedTransfer,
    /// The account's totals right after the transfer.
    pub totals: Totals,
}

pub(crate) fn history_prefix(account: AccountId) -> Vec<u8> {
    // With room for the rest of a history key.
    let mut out = Vec::with_capacity(HISTORY_PREFIX + 12);
    out.push(HISTORY);
    out.extend(account.0.to_be_bytes());
    debug_assert_eq!(out.len(), HISTORY_PREFIX);
    out
}

pub(crate) fn history_key(account: AccountId, place: Place) -> Vec<u8> {
    let mut out = history_prefix(account);
    out.extend(place.posted_at.to_be_bytes());
    out.extend(place.coordinator.0.to_be_bytes());
    out.extend(place.index.to_be_bytes());
    out
}

/// The transfers of an account that were posted from `first` to `last`, both included.
pub(crate) fn history_keys(account: AccountId, first: u64, last: u64) -> Keys {
    let mut keys = Keys::with_prefix(&history_prefix(account));
    keys.start.extend(first.to_be_bytes());
    if let Some(end) = last.checked_add(1) {
        keys.end = history_prefix(account);
        keys.end.extend(end.to_be_bytes());
    }
    keys
}

pub(crate) fn encode_history(account: AccountId, entry: &HistoryEntry) -> Vec<u8> {
    let t = &entry.transfer.transfer;
    let is_credit = t.credit == account;
    let other = if is_credit { t.debit } else { t.credit };
    let mut out = Vec::with_capacity(81);
    out.extend(t.id.0.to_le_bytes());
    out.extend(other.0.to_le_bytes());
    out.push(is_credit.into());
    out.extend(t.amount.to_le_bytes());
    out.extend(entry.totals.debits_posted.to_le_bytes());
    out.extend(entry.totals.credits_posted.to_le_bytes());
    out
}

pub(crate) fn decode_history_key(mut key: &[u8]) -> Option<(Place, AccountId)> {
    let input = &mut key;
    let [_tag] = take(input)?;
    let account = AccountId(u128::from_be_bytes(take(input)?));
    let place = Place {
        posted_at: u64::from_be_bytes(take(input)?),
        coordinator: ShardId(u16::from_be_bytes(take(input)?)),
        index: u16::from_be_bytes(take(input)?),
    };
    input.is_empty().then_some((place, account))
}

pub(crate) fn decode_history(key: &[u8], mut value: &[u8]) -> Option<HistoryEntry> {
    let (Place { posted_at, .. }, account) = decode_history_key(key)?;
    let input = &mut value;
    let id = TransferId(take_u128(input)?);
    let other = AccountId(take_u128(input)?);
    let (debit, credit) = match take(input)? {
        [0] => (account, other),
        [1] => (other, account),
        _ => return None,
    };
    let entry = HistoryEntry {
        transfer: PostedTransfer {
            transfer: Transfer {
                id,
                debit,
                credit,
                amount: take_u128(input)?,
            },
            posted_at,
        },
        totals: Totals {
            debits_posted: take_u128(input)?,
            credits_posted: take_u128(input)?,
        },
    };
    input.is_empty().then_some(entry)
}

pub(crate) fn row_key(row: &RowKey) -> Vec<u8> {
    let mut out = key(ROW, row.table.to_be_bytes());
    out.extend(&*row.key);
    out
}

/// The key of the row as in its [`RowKey`].
pub(crate) fn decode_row_key(key: &[u8]) -> Option<&[u8]> {
    key.get(5..).filter(|_| key[0] == ROW)
}

pub(crate) fn row_keys(table: u32, range: &RowRange) -> Keys {
    let mut keys = Keys::with_prefix(&key(ROW, table.to_be_bytes()));
    if let Some(end) = &range.end {
        keys.end = [&keys.start, &**end].concat();
    }
    keys.start.extend(&range.start);
    keys
}

pub(crate) fn encode_row(posted_at: u64, value: &[u8]) -> Vec<u8> {
    [&posted_at.to_le_bytes(), value].concat()
}

/// The posting time and the row itself.
pub(crate) fn decode_row(mut value: &[u8]) -> Option<(u64, &[u8])> {
    let posted_at = u64::from_le_bytes(take(&mut value)?);
    Some((posted_at, value))
}

/// When a transaction was posted that this shard coordinated, by the position of its hold.
pub(crate) fn decision_key(hold: Lsn) -> Vec<u8> {
    key(DECISION, hold.to_be_bytes())
}

fn take_u128(input: &mut &[u8]) -> Option<u128> {
    take(input).map(u128::from_le_bytes)
}
