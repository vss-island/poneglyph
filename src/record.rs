//! The records a shard writes to its log, and their byte encoding (see `docs/log-format.md`).

use crate::types::{Account, AccountId, BalanceLimit, LedgerCode, ShardId, Transfer, TransferId};

/// Position of a record in its shard's log. The first record is 1.
pub(crate) type Lsn = u64;

/// Names one try at a cross-shard transfer: the coordinating shard, and the position of the
/// [`Record::DebitHeld`] that started the try. A refused transfer that is sent again gets a new
/// attempt, so messages about the old one can't affect it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Attempt {
    pub coordinator: ShardId,
    pub lsn: Lsn,
}

/// A record with its timestamp.
///
/// Timestamps are nanoseconds since the Unix epoch and strictly increase within a log. A shard also
/// moves its clock past every timestamp it receives in a message, so an effect is always later than
/// its cause, even across shards. Consistent reads across shards will need this, and it can't be
/// added to history afterwards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Record {
    AccountOpened {
        account: Account,
    },
    /// A transfer with both accounts on this shard.
    TransferPosted {
        transfer: Transfer,
    },
    /// Pending, debit side. This record's position names the attempt.
    DebitHeld {
        transfer: Transfer,
    },
    /// Pending, credit side.
    CreditHeld {
        attempt: Attempt,
        transfer: Transfer,
    },
    /// The final decision to post, which also posts the debit. This record's timestamp is the
    /// posting time of the whole transfer.
    Committed {
        hold: Lsn,
    },
    /// The final decision not to post, which also releases the debit.
    Aborted {
        hold: Lsn,
    },
    /// `posted_at` is the coordinator's posting time. It is earlier than this record's timestamp,
    /// so the order of a log is not the order in which transfers became final.
    CreditPosted {
        attempt: Attempt,
        posted_at: u64,
    },
    CreditReleased {
        attempt: Attempt,
    },
}

impl Record {
    fn encode(&self, out: &mut Vec<u8>) {
        match *self {
            Self::AccountOpened { account } => {
                out.push(1);
                out.extend(account.id.as_u128().to_le_bytes());
                out.extend(account.ledger.0.to_le_bytes());
                out.push(match account.limit {
                    BalanceLimit::None => 0,
                    BalanceLimit::DebitsWithinCredits => 1,
                    BalanceLimit::CreditsWithinDebits => 2,
                });
            }
            Self::TransferPosted { transfer } => {
                out.push(2);
                put_transfer(out, &transfer);
            }
            Self::DebitHeld { transfer } => {
                out.push(3);
                put_transfer(out, &transfer);
            }
            Self::CreditHeld { attempt, transfer } => {
                out.push(4);
                put_attempt(out, attempt);
                put_transfer(out, &transfer);
            }
            Self::Committed { hold } => {
                out.push(5);
                out.extend(hold.to_le_bytes());
            }
            Self::Aborted { hold } => {
                out.push(6);
                out.extend(hold.to_le_bytes());
            }
            Self::CreditPosted { attempt, posted_at } => {
                out.push(7);
                put_attempt(out, attempt);
                out.extend(posted_at.to_le_bytes());
            }
            Self::CreditReleased { attempt } => {
                out.push(8);
                put_attempt(out, attempt);
            }
        }
    }

    fn decode(input: &mut &[u8]) -> Option<Self> {
        let [tag] = take(input)?;
        Some(match tag {
            1 => Self::AccountOpened {
                account: Account {
                    id: AccountId::from_u128(u128::from_le_bytes(take(input)?)),
                    ledger: LedgerCode(u32::from_le_bytes(take(input)?)),
                    limit: match take(input)? {
                        [0] => BalanceLimit::None,
                        [1] => BalanceLimit::DebitsWithinCredits,
                        [2] => BalanceLimit::CreditsWithinDebits,
                        _ => return None,
                    },
                },
            },
            2 => Self::TransferPosted {
                transfer: take_transfer(input)?,
            },
            3 => Self::DebitHeld {
                transfer: take_transfer(input)?,
            },
            4 => Self::CreditHeld {
                attempt: take_attempt(input)?,
                transfer: take_transfer(input)?,
            },
            5 => Self::Committed {
                hold: u64::from_le_bytes(take(input)?),
            },
            6 => Self::Aborted {
                hold: u64::from_le_bytes(take(input)?),
            },
            7 => Self::CreditPosted {
                attempt: take_attempt(input)?,
                posted_at: u64::from_le_bytes(take(input)?),
            },
            8 => Self::CreditReleased {
                attempt: take_attempt(input)?,
            },
            _ => return None,
        })
    }
}

fn put_transfer(out: &mut Vec<u8>, t: &Transfer) {
    out.extend(t.id.0.to_le_bytes());
    out.extend(t.debit.as_u128().to_le_bytes());
    out.extend(t.credit.as_u128().to_le_bytes());
    out.extend(t.amount.to_le_bytes());
}

fn put_attempt(out: &mut Vec<u8>, a: Attempt) {
    out.extend(a.coordinator.0.to_le_bytes());
    out.extend(a.lsn.to_le_bytes());
}

fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = input.split_first_chunk::<N>()?;
    *input = rest;
    Some(*head)
}

fn take_transfer(input: &mut &[u8]) -> Option<Transfer> {
    Some(Transfer {
        id: TransferId(u128::from_le_bytes(take(input)?)),
        debit: AccountId::from_u128(u128::from_le_bytes(take(input)?)),
        credit: AccountId::from_u128(u128::from_le_bytes(take(input)?)),
        amount: u128::from_le_bytes(take(input)?),
    })
}

fn take_attempt(input: &mut &[u8]) -> Option<Attempt> {
    Some(Attempt {
        coordinator: ShardId(u16::from_le_bytes(take(input)?)),
        lsn: u64::from_le_bytes(take(input)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_record_survives_encoding() {
        let transfer = Transfer {
            id: TransferId(u128::MAX - 1),
            debit: AccountId::new(ShardId(3), 7).unwrap(),
            credit: AccountId::new(ShardId(u16::MAX), 8).unwrap(),
            amount: 1 << 100,
        };
        let attempt = Attempt {
            coordinator: ShardId(3),
            lsn: 99,
        };
        let opened = |limit| Record::AccountOpened {
            account: Account {
                id: transfer.debit,
                ledger: LedgerCode(840),
                limit,
            },
        };
        let records = [
            opened(BalanceLimit::None),
            opened(BalanceLimit::DebitsWithinCredits),
            opened(BalanceLimit::CreditsWithinDebits),
            Record::TransferPosted { transfer },
            Record::DebitHeld { transfer },
            Record::CreditHeld { attempt, transfer },
            Record::Committed { hold: 9 },
            Record::Aborted { hold: 9 },
            Record::CreditPosted {
                attempt,
                posted_at: 10,
            },
            Record::CreditReleased { attempt },
        ];
        let mut bytes = Vec::new();
        let entry = |r: &Record| Entry { at: 11, record: *r };
        for r in &records {
            entry(r).encode(&mut bytes);
        }
        let mut input = bytes.as_slice();
        for r in &records {
            assert_eq!(Entry::decode(&mut input), Some(entry(r)));
        }
        assert!(input.is_empty());
        assert_eq!(Record::decode(&mut [200u8].as_slice()), None);
    }
}
