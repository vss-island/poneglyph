//! How a shard's data looks in its [`Store`](crate::store::Store): keys and values, as bytes (see
//! `docs/store-format.md`).
//!
//! The first byte of a key says what it is about. Numbers in keys are big-endian, so that the order
//! of the bytes is the order of the numbers.

use crate::numbers::{AttemptNumber, TableNumber, Time};
use crate::record::take;
use crate::store::{Filtered, Keys};
use crate::types::{RowKey, RowRange};

// 1 to 3 were for accounts and transfers, which older versions had built in.
const ROW: u8 = 4;
const DECISION: u8 = 5;
const INDEX: u8 = 6;

/// What the Bloom filters know: rows, and how the entries of indexes begin. Decisions are hardly ever looked up.
pub(crate) const FILTERED: Filtered = Filtered {
    one: |key| (key[0] == ROW).then_some(key),
    beginning: |key| key.get(..INDEX_BEGINNING).filter(|_| key[0] == INDEX),
};

/// How much of an entry of an index the filters know. It is part of the file format, so it can't change. It has the
/// number of the index and a whole integer, or half of a UUID.
const INDEX_BEGINNING: usize = 5 + 1 + 8;

fn key<const N: usize>(tag: u8, id: [u8; N]) -> Vec<u8> {
    [&[tag], &id[..]].concat()
}

pub(crate) fn row_key(row: &RowKey) -> Vec<u8> {
    row_key_in(row.table, &row.key)
}

pub(crate) fn row_key_in(table: TableNumber, row: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + row.len());
    out.push(ROW);
    out.extend(table.get().to_be_bytes());
    out.extend(row);
    out
}

/// The key of the row as in its [`RowKey`], or that of an entry of an index.
pub(crate) fn decode_row_key(key: &[u8]) -> Option<&[u8]> {
    key.get(5..).filter(|_| matches!(key[0], ROW | INDEX))
}

pub(crate) fn row_keys(table: TableNumber, range: &RowRange) -> Keys {
    keys_in(ROW, table, range)
}

/// The key of an entry of an index.
pub(crate) fn index_key(index: TableNumber, entry: &[u8]) -> Vec<u8> {
    let mut out = key(INDEX, index.get().to_be_bytes());
    out.extend(entry);
    out
}

pub(crate) fn index_keys(index: TableNumber, range: &RowRange) -> Keys {
    keys_in(INDEX, index, range)
}

/// Everything about a table or an index.
pub(crate) fn all_keys(number: TableNumber) -> [Keys; 2] {
    [ROW, INDEX].map(|tag| Keys::with_prefix(&key(tag, number.get().to_be_bytes())))
}

/// The number of the table of a row or the index of an entry.
#[cfg(test)]
pub(crate) fn number_of(key: &[u8]) -> Option<TableNumber> {
    let number = key.get(1..5).filter(|_| matches!(key[0], ROW | INDEX))?;
    Some(TableNumber::new(u32::from_be_bytes(
        number.try_into().ok()?,
    )))
}

/// Whether this is an entry of an index.
#[cfg(test)]
pub(crate) fn is_of_index(key: &[u8]) -> bool {
    key[0] == INDEX
}

fn keys_in(tag: u8, table: TableNumber, range: &RowRange) -> Keys {
    let mut keys = Keys::with_prefix(&key(tag, table.get().to_be_bytes()));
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
