//! Everything one shard knows, rebuilt by replaying its log.
//!
//! [`State::check`] decides whether changes are allowed, and [`State::apply`] makes them. Live
//! requests and recovery share `apply`, so a restart always rebuilds the balances that clients saw.

use std::collections::{BTreeMap, HashMap, HashSet, hash_map};
use std::sync::Arc;

use crate::record::{Attempt, Entry, Key, Lsn, Record};
use crate::types::{
    Account, AccountBalance, AccountId, BalanceLimit, Duplicate, LedgerCode, PostedTransfer,
    Reject, RowKey, ShardId, ShardSummary, Totals, Transfer, TransferId, Write,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Debit,
    Credit,
}

/// One shard's part of an undecided transaction.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Hold {
    /// The other shards, if this one coordinates.
    pub participants: Vec<ShardId>,
    /// The timestamp of the coordinator's record.
    pub prepared_at: u64,
    pub writes: Vec<Write>,
}

/// Why a check failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Problem {
    /// The write with this index can't be made.
    Rejected(usize, Reject),
    /// An undecided transaction is about to write the same key.
    HeldBy(Attempt),
}

/// The result of a check that found nothing wrong.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Checked {
    /// Writes that were already made. They must be left out, and the rest checked again.
    pub duplicates: Vec<Duplicate>,
    /// The ledger of each transfer that has only one account here, by its index. The coordinator
    /// compares it with the other side's.
    pub ledgers: Vec<(usize, LedgerCode)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Row {
    pub value: Arc<[u8]>,
    pub posted_at: u64,
}

/// A table definition. Its position in [`State::tables`] is its number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Table {
    pub name: Arc<str>,
    pub definition: Arc<[u8]>,
    pub posted_at: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct State {
    shard: ShardId,
    shard_count: u16,
    accounts: HashMap<AccountId, AccountBalance>,
    /// Transfers with an account or their id on this shard.
    transfers: HashMap<TransferId, PostedTransfer>,
    /// Rows of ordinary tables, by table.
    rows: HashMap<u32, HashMap<RowKey, Row>>,
    tables: Vec<Table>,
    holds: HashMap<Attempt, Hold>,
    /// The keys that the holds are about to write.
    held_keys: HashMap<Key, Attempt>,
    /// The posting time of every transaction that this shard coordinated, for shards that ask.
    committed: HashMap<Lsn, u64>,
}

impl State {
    pub fn new(shard: ShardId, shard_count: u16) -> Self {
        Self {
            shard,
            shard_count,
            accounts: HashMap::new(),
            transfers: HashMap::new(),
            rows: HashMap::new(),
            tables: Vec::new(),
            holds: HashMap::new(),
            held_keys: HashMap::new(),
            committed: HashMap::new(),
        }
    }

    pub fn account(&self, id: AccountId) -> Option<&AccountBalance> {
        self.accounts.get(&id)
    }

    /// A transfer with an account or its id on this shard.
    pub fn transfer(&self, id: TransferId) -> Option<&PostedTransfer> {
        self.transfers.get(&id)
    }

    pub fn hold(&self, attempt: Attempt) -> Option<&Hold> {
        self.holds.get(&attempt)
    }

    pub fn holder(&self, key: &Key) -> Option<Attempt> {
        self.held_keys.get(key).copied()
    }

    /// Undecided transactions. The order is fixed, so that a simulation can be repeated.
    pub fn holds(&self) -> BTreeMap<Attempt, &Hold> {
        self.holds.iter().map(|(a, h)| (*a, h)).collect()
    }

    /// The posting time of a transaction that this shard coordinated.
    pub fn committed(&self, hold: Lsn) -> Option<u64> {
        self.committed.get(&hold).copied()
    }

    pub fn summary(&self) -> ShardSummary {
        let mut totals = BTreeMap::<LedgerCode, Totals>::new();
        for a in self.accounts.values() {
            let t = totals.entry(a.account.ledger).or_default();
            t.debits_posted = t.debits_posted.wrapping_add(a.debits_posted);
            t.credits_posted = t.credits_posted.wrapping_add(a.credits_posted);
        }
        ShardSummary {
            accounts: self.accounts.len(),
            posted_transfers: self.transfers.len(),
            pending_holds: self.holds.len(),
            totals,
        }
    }

    pub fn accounts(&self) -> impl Iterator<Item = &AccountBalance> {
        self.accounts.values()
    }

    /// Every transfer with a part on this shard.
    pub fn transfers(&self) -> impl Iterator<Item = &PostedTransfer> {
        self.transfers.values()
    }

    /// The transfers whose id belongs to this shard. Over all shards, that is each transfer once.
    pub fn own_transfers(&self) -> impl Iterator<Item = &PostedTransfer> {
        self.transfers()
            .filter(|t| t.transfer.id.shard(self.shard_count) == self.shard)
    }

    pub fn row(&self, key: &RowKey) -> Option<&Row> {
        self.rows.get(&key.table)?.get(key)
    }

    pub fn rows(&self, table: u32) -> impl Iterator<Item = &Row> {
        self.rows.get(&table).into_iter().flat_map(HashMap::values)
    }

    /// All tables, on shard 0. Other shards have none.
    pub fn tables(&self) -> &[Table] {
        &self.tables
    }

    fn is_here(&self, id: AccountId) -> bool {
        id.shard(self.shard_count) == self.shard
    }

    /// Checks this shard's part of a transaction, in order. Each write comes with its index in the
    /// transaction, and each key appears once. An error is about the first write with a problem.
    ///
    /// Held amounts count as if they had posted. So a hold can always be posted later, whatever
    /// else happens to its accounts in the meantime.
    pub fn check(&self, writes: &[(usize, Write)]) -> Result<Checked, Problem> {
        let mut checked = Checked::default();
        let mut accounts = Overlay {
            state: self,
            changed: HashMap::new(),
        };
        for (index, write) in writes {
            let index = *index;
            match self.existing(write) {
                Ok(None) => {}
                Ok(Some(posted_at)) => {
                    checked.duplicates.push(Duplicate { index, posted_at });
                    continue;
                }
                Err(reject) => return Err(Problem::Rejected(index, reject)),
            }
            if let Some(attempt) = self.holder(&write.key()) {
                return Err(Problem::HeldBy(attempt));
            }
            match write {
                Write::OpenAccount(account) => {
                    let new = new_account(*account, 0);
                    accounts.changed.insert(account.id, new);
                }
                Write::Transfer(transfer) => {
                    let ledger = accounts.add(transfer);
                    let ledger = ledger.map_err(|r| Problem::Rejected(index, r))?;
                    checked.ledgers.extend(ledger.map(|l| (index, l)));
                }
                Write::InsertRow { .. } | Write::CreateTable { .. } => {}
            }
        }
        Ok(checked)
    }

    /// When the same write was made before, or an error if its key was used for something else.
    fn existing(&self, write: &Write) -> Result<Option<u64>, Reject> {
        match write {
            Write::OpenAccount(account) => match self.accounts.get(&account.id) {
                Some(a) if a.account == *account => Ok(Some(a.opened_at)),
                Some(_) => Err(Reject::AccountConflict(account.id)),
                None => Ok(None),
            },
            Write::Transfer(transfer) => match self.transfers.get(&transfer.id) {
                Some(p) if p.transfer == *transfer => Ok(Some(p.posted_at)),
                Some(_) => Err(Reject::TransferConflict(transfer.id)),
                None => Ok(None),
            },
            // What a row or a table contains is up to the SQL layer. Here only the key counts.
            Write::InsertRow { key, .. } => Ok(self.row(key).map(|r| r.posted_at)),
            Write::CreateTable { name, .. } => {
                let table = self.tables.iter().find(|t| t.name == *name);
                Ok(table.map(|t| t.posted_at))
            }
        }
    }

    /// Makes one logged change. An error means the log contradicts itself.
    pub fn apply(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), String> {
        let own = |lsn| Attempt {
            coordinator: self.shard,
            lsn,
        };
        match &entry.record {
            Record::Applied { writes } => self.write_all(writes, entry.at),
            Record::Prepared {
                participants,
                writes,
            } => self.add_hold(own(lsn), participants, entry.at, writes),
            Record::Held {
                attempt,
                prepared_at,
                writes,
            } => {
                if attempt.coordinator == self.shard {
                    return Err(format!("{attempt:?} has the wrong coordinator"));
                }
                self.add_hold(*attempt, &[], *prepared_at, writes)
            }
            Record::Committed { hold } => {
                let ended = self.end_hold(own(*hold))?;
                self.committed.insert(*hold, entry.at);
                self.write_all(&ended.writes, entry.at)
            }
            Record::Aborted { hold } => self.end_hold(own(*hold)).map(drop),
            Record::Posted { attempt, posted_at } => {
                let ended = self.end_hold(*attempt)?;
                self.write_all(&ended.writes, *posted_at)
            }
            Record::Released { attempt } => self.end_hold(*attempt).map(drop),
        }
    }

    fn write_all(&mut self, writes: &[Write], at: u64) -> Result<(), String> {
        for write in writes {
            if !write.shards(self.shard_count).any(|s| s == self.shard) {
                return Err(format!("{:?} belongs to another shard", write.key()));
            }
            let replaced = match write {
                Write::OpenAccount(account) => {
                    let new = new_account(*account, at);
                    self.accounts.insert(account.id, new).is_some()
                }
                Write::Transfer(transfer) => {
                    self.change_accounts(transfer, |posted, _| {
                        *posted = posted.checked_add(transfer.amount)?;
                        Some(())
                    })?;
                    let new = PostedTransfer {
                        transfer: *transfer,
                        posted_at: at,
                    };
                    self.transfers.insert(transfer.id, new).is_some()
                }
                Write::InsertRow { key, value } => {
                    let row = Row {
                        value: value.clone(),
                        posted_at: at,
                    };
                    let table = self.rows.entry(key.table).or_default();
                    table.insert(key.clone(), row).is_some()
                }
                Write::CreateTable { name, definition } => {
                    let known = self.existing(write).is_ok_and(|at| at.is_some());
                    self.tables.push(Table {
                        name: name.clone(),
                        definition: definition.clone(),
                        posted_at: at,
                    });
                    known
                }
            };
            if replaced {
                return Err(format!("{:?} was written twice", write.key()));
            }
        }
        Ok(())
    }

    fn add_hold(
        &mut self,
        attempt: Attempt,
        participants: &[ShardId],
        prepared_at: u64,
        writes: &[Write],
    ) -> Result<(), String> {
        for write in writes {
            if self.held_keys.insert(write.key(), attempt).is_some() {
                return Err(format!("{:?} was held twice", write.key()));
            }
        }
        self.change_held(writes, |pending, amount| pending.checked_add(amount))?;
        let hold = Hold {
            participants: participants.to_vec(),
            prepared_at,
            writes: writes.to_vec(),
        };
        match self.holds.insert(attempt, hold) {
            None => Ok(()),
            Some(_) => Err(format!("{attempt:?} was held twice")),
        }
    }

    fn end_hold(&mut self, attempt: Attempt) -> Result<Hold, String> {
        let hold = self
            .holds
            .remove(&attempt)
            .ok_or_else(|| format!("there is no open hold for {attempt:?}"))?;
        for write in &hold.writes {
            self.held_keys.remove(&write.key());
        }
        self.change_held(&hold.writes, |pending, amount| pending.checked_sub(amount))?;
        Ok(hold)
    }

    /// Changes the pending totals for each transfer of a hold.
    ///
    /// An account that the same transaction opens doesn't exist yet. It needs no pending totals,
    /// because nobody else can use it.
    fn change_held(
        &mut self,
        writes: &[Write],
        change: impl Fn(u128, u128) -> Option<u128>,
    ) -> Result<(), String> {
        let opened: HashSet<AccountId> = writes
            .iter()
            .filter_map(|w| match w {
                Write::OpenAccount(account) => Some(account.id),
                _ => None,
            })
            .collect();
        for write in writes {
            let Write::Transfer(transfer) = write else {
                continue;
            };
            for (id, side) in [
                (transfer.debit, Side::Debit),
                (transfer.credit, Side::Credit),
            ] {
                if self.is_here(id) && !opened.contains(&id) {
                    self.change_account(id, side, |_, pending| {
                        *pending = change(*pending, transfer.amount)?;
                        Some(())
                    })?;
                }
            }
        }
        Ok(())
    }

    fn change_accounts(
        &mut self,
        transfer: &Transfer,
        change: impl Fn(&mut u128, &mut u128) -> Option<()>,
    ) -> Result<(), String> {
        for (id, side) in [
            (transfer.debit, Side::Debit),
            (transfer.credit, Side::Credit),
        ] {
            if self.is_here(id) {
                self.change_account(id, side, &change)?;
            }
        }
        Ok(())
    }

    /// Changes one side's posted and pending totals, and checks that their sum stays in range.
    fn change_account(
        &mut self,
        id: AccountId,
        side: Side,
        change: impl FnOnce(&mut u128, &mut u128) -> Option<()>,
    ) -> Result<(), String> {
        let a = self
            .accounts
            .get_mut(&id)
            .ok_or_else(|| format!("account {id} was never opened"))?;
        let (posted, pending) = totals_mut(a, side);
        change(posted, pending)
            .and_then(|()| posted.checked_add(*pending))
            .map(drop)
            .ok_or_else(|| format!("the balance of account {id} is out of range"))
    }
}

/// The accounts as they will be after the writes checked so far.
struct Overlay<'a> {
    state: &'a State,
    changed: HashMap<AccountId, AccountBalance>,
}

impl Overlay<'_> {
    /// Adds this shard's sides of a transfer. If that is only one side, returns its ledger.
    fn add(&mut self, transfer: &Transfer) -> Result<Option<LedgerCode>, Reject> {
        let mut ledger = None;
        let mut both = false;
        for (id, side) in [
            (transfer.debit, Side::Debit),
            (transfer.credit, Side::Credit),
        ] {
            if !self.state.is_here(id) {
                continue;
            }
            let this = self.add_side(id, side, transfer.amount)?;
            both = ledger.is_some();
            if ledger.is_some_and(|other| other != this) {
                return Err(Reject::LedgerMismatch);
            }
            ledger = Some(this);
        }
        Ok(ledger.filter(|_| !both))
    }

    fn add_side(&mut self, id: AccountId, side: Side, amount: u128) -> Result<LedgerCode, Reject> {
        let a = match self.changed.entry(id) {
            hash_map::Entry::Occupied(e) => e.into_mut(),
            hash_map::Entry::Vacant(e) => {
                let a = self.state.accounts.get(&id);
                e.insert(*a.ok_or(Reject::AccountNotFound(id))?)
            }
        };
        let limit = match (side, a.account.limit) {
            (Side::Debit, BalanceLimit::DebitsWithinCredits) => Some(a.credits_posted),
            (Side::Credit, BalanceLimit::CreditsWithinDebits) => Some(a.debits_posted),
            _ => None,
        };
        let (posted, pending) = totals_mut(a, side);
        // `posted + pending` is always in range, so only the last addition can overflow.
        let total = (*posted + *pending)
            .checked_add(amount)
            .ok_or(Reject::BalanceOverflow(id))?;
        if limit.is_some_and(|limit| total > limit) {
            return Err(Reject::LimitExceeded(id));
        }
        // The transaction's own amounts count as posted, because they post at the same moment.
        *posted += amount;
        Ok(a.account.ledger)
    }
}

fn new_account(account: Account, opened_at: u64) -> AccountBalance {
    AccountBalance {
        account,
        opened_at,
        debits_posted: 0,
        credits_posted: 0,
        debits_pending: 0,
        credits_pending: 0,
    }
}

fn totals_mut(a: &mut AccountBalance, side: Side) -> (&mut u128, &mut u128) {
    match side {
        Side::Debit => (&mut a.debits_posted, &mut a.debits_pending),
        Side::Credit => (&mut a.credits_posted, &mut a.credits_pending),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// None of these can happen live. Reading them back must fail, not panic or go unnoticed.
    #[test]
    fn a_log_that_contradicts_itself_is_refused() {
        let account = |id| {
            Write::OpenAccount(Account {
                id: AccountId(id),
                ledger: LedgerCode(1),
                limit: BalanceLimit::None,
            })
        };
        // Even ids are on this shard.
        let transfer = |id, amount| {
            Write::Transfer(Transfer {
                id: TransferId(id),
                debit: AccountId(0),
                credit: AccountId(2),
                amount,
            })
        };
        let applied = |writes: &[Write]| Record::Applied {
            writes: writes.to_vec(),
        };
        let prepared = |writes: &[Write]| Record::Prepared {
            participants: vec![ShardId(1)],
            writes: writes.to_vec(),
        };
        let held = |coordinator, lsn, writes: &[Write]| Record::Held {
            attempt: Attempt {
                coordinator: ShardId(coordinator),
                lsn,
            },
            prepared_at: 1,
            writes: writes.to_vec(),
        };
        let elsewhere = Write::Transfer(Transfer {
            id: TransferId(1),
            debit: AccountId(1),
            credit: AccountId(3),
            amount: 1,
        });
        let big = transfer(1, u128::MAX);
        let bad: [(&str, Vec<Record>); 13] = [
            ("wrong coordinator", vec![held(0, 1, &[])]),
            ("another shard", vec![applied(&[account(1)])]),
            ("another shard", vec![applied(&[elsewhere])]),
            ("written twice", vec![applied(&[account(0)])]),
            (
                "written twice",
                vec![applied(&[transfer(1, 1)]), applied(&[transfer(1, 1)])],
            ),
            (
                "never opened",
                vec![applied(&[Write::Transfer(Transfer {
                    id: TransferId(1),
                    debit: AccountId(4),
                    credit: AccountId(0),
                    amount: 1,
                })])],
            ),
            (
                "held twice",
                vec![prepared(&[transfer(1, 1)]), prepared(&[transfer(1, 1)])],
            ),
            ("held twice", vec![held(1, 1, &[]), held(1, 1, &[])]),
            (
                "out of range",
                vec![applied(&[big.clone(), transfer(2, 1)])],
            ),
            (
                "out of range",
                vec![applied(&[big]), prepared(&[transfer(2, 1)])],
            ),
            ("no open", vec![Record::Committed { hold: 9 }]),
            ("no open", vec![Record::Aborted { hold: 9 }]),
            (
                "no open",
                vec![Record::Released {
                    attempt: Attempt {
                        coordinator: ShardId(1),
                        lsn: 9,
                    },
                }],
            ),
        ];
        for (reason, records) in bad {
            let mut state = State::new(ShardId(0), 2);
            let all: Vec<_> = std::iter::once(applied(&[account(0), account(2)]))
                .chain(records)
                .collect();
            let (last, good) = all.split_last().unwrap();
            let mut lsn = 0;
            let mut apply = |record: &Record| {
                lsn += 1;
                state.apply(
                    lsn,
                    &Entry {
                        at: lsn,
                        record: record.clone(),
                    },
                )
            };
            for record in good {
                apply(record).unwrap();
            }
            let error = apply(last).unwrap_err();
            assert!(error.contains(reason), "{error}");
        }
    }
}
