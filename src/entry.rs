//! How a shard's data looks in its [`Store`](crate::store::Store): keys and values, as bytes (see
//! `docs/store-format.md`).
//!
//! The first byte of a key says what it is about. Numbers in keys are big-endian, so that the order
//! of the bytes is the order of the numbers.

use crate::numbers::{AttemptNumber, TableNumber, Time};
use crate::record::take;
use crate::store::Keys;
use crate::types::{RowKey, RowRange};

// 1 to 3 were for accounts and transfers, which older versions had built in.
const ROW: u8 = 4;
const DECISION: u8 = 5;

/// What the Bloom filters know: rows. Decisions are hardly ever looked up.
pub(crate) fn filter_key(key: &[u8]) -> Option<&[u8]> {
    (key[0] == ROW).then_some(key)
}

fn key<const N: usize>(tag: u8, id: [u8; N]) -> Vec<u8> {
    [&[tag], &id[..]].concat()
}

pub(crate) fn row_key(row: &RowKey) -> Vec<u8> {
    let mut out = key(ROW, row.table.get().to_be_bytes());
    out.extend(&*row.key);
    out
}

/// The key of the row as in its [`RowKey`].
pub(crate) fn decode_row_key(key: &[u8]) -> Option<&[u8]> {
    key.get(5..).filter(|_| key[0] == ROW)
}

pub(crate) fn row_keys(table: TableNumber, range: &RowRange) -> Keys {
    let mut keys = Keys::with_prefix(&key(ROW, table.get().to_be_bytes()));
    if let Some(end) = &range.end {
        keys.end = [&keys.start, &**end].concat();
    }
    keys.start.extend(&range.start);
    keys
}

pub(crate) fn encode_row(posted_at: Time, value: &[u8]) -> Vec<u8> {
    [&posted_at.to_le_bytes(), value].concat()
}

/// The posting time and the row itself.
pub(crate) fn decode_row(mut value: &[u8]) -> Option<(Time, &[u8])> {
    let posted_at = Time::from_le_bytes(take(&mut value)?);
    Some((posted_at, value))
}

/// When a transaction was posted that this shard coordinated, by the number of its attempt.
pub(crate) fn decision_key(attempt: AttemptNumber) -> Vec<u8> {
    key(DECISION, attempt.get().to_be_bytes())
}
