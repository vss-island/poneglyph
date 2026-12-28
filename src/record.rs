//! The records a shard writes to its log, and their byte encoding (see `docs/log-format.md`).

use std::sync::Arc;

use crate::types::{
    Account, AccountId, BalanceLimit, LedgerCode, RowKey, ShardId, Transfer, TransferId, Write,
};

/// Position of a record in its shard's log. The first record is 1.
pub(crate) type Lsn = u64;

/// Names one try at a transaction across shards: the coordinating shard, and a number that this shard
/// never uses twice, not even after a crash (see [`Record::Attempts`]). A refused transaction that is
/// sent again gets a new attempt, so messages about the old one can't affect it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Attempt {
    pub coordinator: ShardId,
    pub number: u64,
}

/// What a write must be the only one of.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Key {
    Account(AccountId),
    Transfer(TransferId),
    Row(RowKey),
    Table(Arc<str>),
}

/// The shard that keeps the table definitions.
pub(crate) const TABLES_SHARD: ShardId = ShardId(0);

impl RowKey {
    pub fn shard(&self, shard_count: u16) -> ShardId {
        ShardId(self.place % shard_count)
    }
}

impl Key {
    /// The shard that knows whether the key is taken. It takes part in every write of the key.
    pub fn shard(&self, shard_count: u16) -> ShardId {
        match self {
            Self::Account(id) => id.shard(shard_count),
            Self::Transfer(id) => id.shard(shard_count),
            Self::Row(key) => key.shard(shard_count),
            Self::Table(_) => TABLES_SHARD,
        }
    }
}

impl Write {
    pub fn key(&self) -> Key {
        match self {
            Self::OpenAccount(account) => Key::Account(account.id),
            Self::Transfer(transfer) => Key::Transfer(transfer.id),
            Self::InsertRow { key, .. } | Self::ChangeRow { key, .. } => Key::Row(key.clone()),
            Self::CreateTable { name, .. } => Key::Table(name.clone()),
        }
    }

    /// Every shard with a part in this write. A shard can be listed more than once.
    pub fn shards(&self, shard_count: u16) -> impl Iterator<Item = ShardId> {
        let accounts = match self {
            Self::Transfer(t) => [Some(t.debit), Some(t.credit)],
            _ => [None, None],
        };
        let accounts = accounts.into_iter().flatten();
        std::iter::once(self.key().shard(shard_count))
            .chain(accounts.map(move |a| a.shard(shard_count)))
    }

    /// The bytes that the write takes in a record.
    pub fn encoded_len(&self) -> usize {
        1 + match self {
            Self::OpenAccount(_) => 21,
            Self::Transfer(_) => 64,
            Self::InsertRow { key, value } => 14 + key.key.len() + value.len(),
            Self::ChangeRow {
                key,
                expected,
                value,
            } => {
                let value = value.as_ref().map_or(0, |value| 4 + value.len());
                12 + key.key.len() + expected.map_or(0, |_| 8) + value
            }
            Self::CreateTable { name, definition } => 8 + name.len() + definition.len(),
        }
    }
}

/// A record with its timestamp.
///
/// Timestamps are nanoseconds since the Unix epoch and strictly increase within a log. A shard also
/// moves its clock past every timestamp it receives in a message, so an effect is always later than
/// its cause, even across shards. Reads of all shards at one time depend on this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub at: u64,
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
            at: u64::from_le_bytes(take(input)?),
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
    Applied { writes: Vec<Write> },
    /// Held on the coordinating shard, whose part can be empty. This record's position is the number
    /// of the attempt. The participants are the other shards.
    ///
    /// Only older versions wrote this and the next two about such a hold. It is in memory now.
    Prepared {
        participants: Vec<ShardId>,
        writes: Vec<Write>,
    },
    /// Held on a participant. `prepared_at` is when the coordinator started the attempt.
    Held {
        attempt: Attempt,
        prepared_at: u64,
        writes: Vec<Write>,
    },
    /// The final decision to make the changes, which also makes the coordinator's part. This
    /// record's timestamp is the posting time of the whole transaction.
    Committed { hold: Lsn },
    /// The final decision against the changes, which also releases the coordinator's part.
    Aborted { hold: Lsn },
    /// A participant makes its part of the changes. `posted_at` is the coordinator's posting time.
    /// It is earlier than this record's timestamp, so the order of a log is not the order in which
    /// transactions became final.
    Posted { attempt: Attempt, posted_at: u64 },
    /// A participant releases its part.
    Released { attempt: Attempt },
    /// After a restart, the shard makes no record with a timestamp up to `until`. A read may have
    /// looked at a time up to there, and nothing can be posted before that any more.
    Ceiling { until: u64 },
    /// The final decision to make the changes, with the coordinator's part, which can be empty. This
    /// record's timestamp is the posting time of the whole transaction. There is no record of a
    /// decision against the changes.
    Decided { attempt: u64, writes: Vec<Write> },
    /// Attempts of this shard may have had any number below `until`. After a restart it goes on from
    /// there. A number that was used twice could make a participant post the wrong transaction.
    Attempts { until: u64 },
    /// Another copy of the shard has become the leader. This is the first record of each leader, and
    /// it changes nothing. All copies make it on their own, so its timestamp is just one more than the
    /// one before, even if there is a higher [`Record::Ceiling`].
    Leader,
}

impl Record {
    /// The changes that are written down in this record, whether or not they are made.
    pub fn writes(&self) -> &[Write] {
        match self {
            Self::Applied { writes }
            | Self::Prepared { writes, .. }
            | Self::Held { writes, .. }
            | Self::Decided { writes, .. } => writes,
            Self::Committed { .. }
            | Self::Aborted { .. }
            | Self::Posted { .. }
            | Self::Released { .. }
            | Self::Ceiling { .. }
            | Self::Attempts { .. }
            | Self::Leader => &[],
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
                out.extend((participants.len() as u16).to_le_bytes());
                for shard in participants {
                    out.extend(shard.0.to_le_bytes());
                }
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
        }
    }

    fn decode(input: &mut &[u8]) -> Option<Self> {
        let [tag] = take(input)?;
        Some(match tag {
            1 => Self::Applied {
                writes: take_writes(input)?,
            },
            2 => {
                let count = u16::from_le_bytes(take(input)?);
                let participants = (0..count)
                    .map(|_| Some(ShardId(u16::from_le_bytes(take(input)?))))
                    .collect::<Option<_>>()?;
                Self::Prepared {
                    participants,
                    writes: take_writes(input)?,
                }
            }
            3 => Self::Held {
                attempt: take_attempt(input)?,
                prepared_at: u64::from_le_bytes(take(input)?),
                writes: take_writes(input)?,
            },
            4 => Self::Committed {
                hold: u64::from_le_bytes(take(input)?),
            },
            5 => Self::Aborted {
                hold: u64::from_le_bytes(take(input)?),
            },
            6 => Self::Posted {
                attempt: take_attempt(input)?,
                posted_at: u64::from_le_bytes(take(input)?),
            },
            7 => Self::Released {
                attempt: take_attempt(input)?,
            },
            8 => Self::Ceiling {
                until: u64::from_le_bytes(take(input)?),
            },
            9 => Self::Decided {
                attempt: u64::from_le_bytes(take(input)?),
                writes: take_writes(input)?,
            },
            10 => Self::Attempts {
                until: u64::from_le_bytes(take(input)?),
            },
            11 => Self::Leader,
            _ => return None,
        })
    }
}

pub(crate) fn put_writes(out: &mut Vec<u8>, writes: &[Write]) {
    out.extend((writes.len() as u32).to_le_bytes());
    for write in writes {
        match write {
            Write::OpenAccount(account) => {
                out.push(1);
                out.extend(account.id.0.to_le_bytes());
                out.extend(account.ledger.0.to_le_bytes());
                out.push(limit_code(account.limit));
            }
            Write::Transfer(t) => {
                out.push(2);
                out.extend(t.id.0.to_le_bytes());
                out.extend(t.debit.0.to_le_bytes());
                out.extend(t.credit.0.to_le_bytes());
                out.extend(t.amount.to_le_bytes());
            }
            Write::InsertRow { key, value } => {
                out.push(3);
                put_row_key(out, key);
                put_bytes(out, value);
            }
            Write::CreateTable { name, definition } => {
                out.push(4);
                put_bytes(out, name.as_bytes());
                put_bytes(out, definition);
            }
            Write::ChangeRow {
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

pub(crate) fn take_writes(input: &mut &[u8]) -> Option<Vec<Write>> {
    let count = u32::from_le_bytes(take(input)?);
    // A wrong count runs out of input before it can use much memory.
    let mut writes = Vec::new();
    for _ in 0..count {
        writes.push(match take(input)? {
            [1] => Write::OpenAccount(Account {
                id: AccountId(u128::from_le_bytes(take(input)?)),
                ledger: LedgerCode(u32::from_le_bytes(take(input)?)),
                limit: take_limit(input)?,
            }),
            [2] => Write::Transfer(Transfer {
                id: TransferId(u128::from_le_bytes(take(input)?)),
                debit: AccountId(u128::from_le_bytes(take(input)?)),
                credit: AccountId(u128::from_le_bytes(take(input)?)),
                amount: u128::from_le_bytes(take(input)?),
            }),
            [3] => Write::InsertRow {
                key: take_row_key(input)?,
                value: take_bytes(input)?.into(),
            },
            [4] => Write::CreateTable {
                name: std::str::from_utf8(take_bytes(input)?).ok()?.into(),
                definition: take_bytes(input)?.into(),
            },
            [5] => Write::ChangeRow {
                key: take_row_key(input)?,
                expected: match take(input)? {
                    [0] => None,
                    [1] => Some(u64::from_le_bytes(take(input)?)),
                    _ => return None,
                },
                value: match take(input)? {
                    [0] => None,
                    [1] => Some(take_bytes(input)?.into()),
                    _ => return None,
                },
            },
            _ => return None,
        });
    }
    Some(writes)
}

pub(crate) fn limit_code(limit: BalanceLimit) -> u8 {
    match limit {
        BalanceLimit::None => 0,
        BalanceLimit::DebitsWithinCredits => 1,
        BalanceLimit::CreditsWithinDebits => 2,
    }
}

pub(crate) fn take_limit(input: &mut &[u8]) -> Option<BalanceLimit> {
    Some(match take(input)? {
        [0] => BalanceLimit::None,
        [1] => BalanceLimit::DebitsWithinCredits,
        [2] => BalanceLimit::CreditsWithinDebits,
        _ => return None,
    })
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u32).to_le_bytes());
    out.extend(bytes);
}

fn put_row_key(out: &mut Vec<u8>, key: &RowKey) {
    out.extend(key.table.to_le_bytes());
    out.extend(key.place.to_le_bytes());
    put_bytes(out, &key.key);
}

fn take_row_key(input: &mut &[u8]) -> Option<RowKey> {
    Some(RowKey {
        table: u32::from_le_bytes(take(input)?),
        place: u16::from_le_bytes(take(input)?),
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
        number: u64::from_le_bytes(take(input)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_record_survives_encoding() {
        let transfer = Transfer {
            id: TransferId(u128::MAX - 1),
            debit: AccountId(u128::MAX - 7),
            credit: AccountId(8),
            amount: 1 << 100,
        };
        let attempt = Attempt {
            coordinator: ShardId(3),
            number: 99,
        };
        let opened = |limit| {
            Write::OpenAccount(Account {
                id: transfer.debit,
                ledger: LedgerCode(840),
                limit,
            })
        };
        let key = RowKey {
            table: 7,
            place: 65_535,
            key: [1, 2, 3].into(),
        };
        let changed = |expected, value| Write::ChangeRow {
            key: key.clone(),
            expected,
            value,
        };
        let writes = vec![
            changed(Some(1 << 60), Some([5; 9].into())),
            changed(Some(1), None),
            changed(None, Some([].into())),
            changed(None, None),
            opened(BalanceLimit::None),
            opened(BalanceLimit::DebitsWithinCredits),
            opened(BalanceLimit::CreditsWithinDebits),
            Write::Transfer(transfer),
            Write::InsertRow {
                key: key.clone(),
                value: [].into(),
            },
            Write::CreateTable {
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
                prepared_at: 8,
                writes: writes.clone(),
            },
            Record::Decided { attempt: 9, writes },
            Record::Attempts { until: 13 },
            Record::Committed { hold: 9 },
            Record::Aborted { hold: 9 },
            Record::Posted {
                attempt,
                posted_at: 10,
            },
            Record::Released { attempt },
            Record::Ceiling { until: 12 },
        ]
        .map(|record| Entry { at: 11, record });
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
        // A count that promises more than there is.
        assert_eq!(
            Record::decode(&mut [1, 255, 255, 255, 255].as_slice()),
            None
        );
    }
}
