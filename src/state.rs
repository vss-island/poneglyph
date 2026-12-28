//! Everything one shard knows, rebuilt by replaying its log.
//!
//! `check_*` decides whether a change is allowed, and [`State::apply`] makes it. Live requests and
//! recovery share `apply`, so a restart always rebuilds the balances that clients saw.

use std::collections::{BTreeMap, HashMap};

use crate::record::{Attempt, Entry, Lsn, Record};
use crate::types::{
    Account, AccountBalance, AccountId, BalanceLimit, LedgerCode, PostedTransfer, Reject, ShardId,
    ShardSummary, Totals, Transfer, TransferId,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Side {
    Debit,
    Credit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Posted {
    pub transfer: Transfer,
    pub at: u64,
    /// The attempt that posted a cross-shard transfer.
    pub attempt: Option<Attempt>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct State {
    shard: ShardId,
    shard_count: u16,
    accounts: HashMap<AccountId, AccountBalance>,
    posted: HashMap<TransferId, Posted>,
    /// Transfers this shard coordinates and has not decided yet, by the position of their hold.
    debit_holds: HashMap<Lsn, Transfer>,
    debit_hold_ids: HashMap<TransferId, Lsn>,
    /// Transfers another shard coordinates, waiting here for its decision.
    credit_holds: HashMap<Attempt, Transfer>,
    credit_hold_ids: HashMap<TransferId, Attempt>,
}

impl State {
    pub fn new(shard: ShardId, shard_count: u16) -> Self {
        Self {
            shard,
            shard_count,
            accounts: HashMap::new(),
            posted: HashMap::new(),
            debit_holds: HashMap::new(),
            debit_hold_ids: HashMap::new(),
            credit_holds: HashMap::new(),
            credit_hold_ids: HashMap::new(),
        }
    }

    pub fn account(&self, id: AccountId) -> Option<&AccountBalance> {
        self.accounts.get(&id)
    }

    pub fn posted(&self, id: TransferId) -> Option<&Posted> {
        self.posted.get(&id)
    }

    pub fn debit_hold(&self, lsn: Lsn) -> Option<&Transfer> {
        self.debit_holds.get(&lsn)
    }

    pub fn debit_hold_by_id(&self, id: TransferId) -> Option<(Lsn, &Transfer)> {
        let lsn = *self.debit_hold_ids.get(&id)?;
        Some((lsn, &self.debit_holds[&lsn]))
    }

    /// Undecided holds in log order.
    pub fn debit_holds(&self) -> BTreeMap<Lsn, Transfer> {
        self.debit_holds.iter().map(|(l, t)| (*l, *t)).collect()
    }

    pub fn credit_hold(&self, attempt: Attempt) -> Option<&Transfer> {
        self.credit_holds.get(&attempt)
    }

    pub fn credit_hold_by_id(&self, id: TransferId) -> Option<Attempt> {
        self.credit_hold_ids.get(&id).copied()
    }

    pub fn credit_holds(&self) -> BTreeMap<Attempt, Transfer> {
        self.credit_holds.iter().map(|(a, t)| (*a, *t)).collect()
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
            posted_transfers: self.posted.len(),
            pending_holds: self.debit_holds.len() + self.credit_holds.len(),
            totals,
        }
    }

    /// Checks that `amount` can move on one side of an account, and returns the account's ledger.
    ///
    /// Held amounts count as if they had posted. So a hold can always be posted later, whatever
    /// else happens to the account in the meantime.
    pub fn check_side(
        &self,
        id: AccountId,
        side: Side,
        amount: u128,
    ) -> Result<LedgerCode, Reject> {
        let a = self.accounts.get(&id).ok_or(Reject::AccountNotFound(id))?;
        let (posted, pending, limit) = match side {
            Side::Debit => (
                a.debits_posted,
                a.debits_pending,
                (a.account.limit == BalanceLimit::DebitsWithinCredits).then_some(a.credits_posted),
            ),
            Side::Credit => (
                a.credits_posted,
                a.credits_pending,
                (a.account.limit == BalanceLimit::CreditsWithinDebits).then_some(a.debits_posted),
            ),
        };
        // Holds keep `posted + pending` in range, so only the last addition can overflow.
        let total = (posted + pending)
            .checked_add(amount)
            .ok_or(Reject::BalanceOverflow(id))?;
        if limit.is_some_and(|limit| total > limit) {
            return Err(Reject::LimitExceeded(id));
        }
        Ok(a.account.ledger)
    }

    /// Makes one logged change. An error means the log contradicts itself.
    pub fn apply(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), String> {
        let at = entry.at;
        match entry.record {
            Record::AccountOpened { account } => self.open_account(account),
            Record::TransferPosted { transfer } => {
                self.add_posted(transfer, at, None)?;
                self.post(transfer.debit, Side::Debit, transfer.amount)?;
                self.post(transfer.credit, Side::Credit, transfer.amount)?;
                Ok(())
            }
            Record::DebitHeld { transfer } => {
                self.hold(transfer.debit, Side::Debit, transfer.amount)?;
                self.debit_holds.insert(lsn, transfer);
                match self.debit_hold_ids.insert(transfer.id, lsn) {
                    None => Ok(()),
                    Some(_) => Err(format!("transfer {} was held twice", transfer.id)),
                }
            }
            Record::CreditHeld { attempt, transfer } => {
                if attempt.coordinator != transfer.debit.shard(self.shard_count) {
                    return Err(format!("{attempt:?} has the wrong coordinator"));
                }
                self.hold(transfer.credit, Side::Credit, transfer.amount)?;
                let same_attempt = self.credit_holds.insert(attempt, transfer);
                let same_id = self.credit_hold_ids.insert(transfer.id, attempt);
                if same_attempt.is_some() || same_id.is_some() {
                    return Err(format!("transfer {} was held twice", transfer.id));
                }
                Ok(())
            }
            Record::Committed { hold } => {
                let transfer = self.end_debit_hold(hold)?;
                let attempt = Attempt {
                    coordinator: self.shard,
                    lsn: hold,
                };
                self.add_posted(transfer, at, Some(attempt))?;
                self.post(transfer.debit, Side::Debit, transfer.amount)?;
                Ok(())
            }
            Record::Aborted { hold } => self.end_debit_hold(hold).map(drop),
            Record::CreditPosted { attempt, posted_at } => {
                let transfer = self.end_credit_hold(attempt)?;
                self.add_posted(transfer, posted_at, Some(attempt))?;
                self.post(transfer.credit, Side::Credit, transfer.amount)?;
                Ok(())
            }
            Record::CreditReleased { attempt } => self.end_credit_hold(attempt).map(drop),
        }
    }

    fn open_account(&mut self, account: Account) -> Result<(), String> {
        if account.id.shard(self.shard_count) != self.shard {
            return Err(format!("account {} belongs to another shard", account.id));
        }
        let balance = AccountBalance {
            account,
            debits_posted: 0,
            credits_posted: 0,
            debits_pending: 0,
            credits_pending: 0,
        };
        match self.accounts.insert(account.id, balance) {
            None => Ok(()),
            Some(_) => Err(format!("account {} was opened twice", account.id)),
        }
    }

    fn post(&mut self, id: AccountId, side: Side, amount: u128) -> Result<(), String> {
        self.change(id, side, |posted, _| {
            *posted = posted.checked_add(amount)?;
            Some(())
        })
    }

    fn hold(&mut self, id: AccountId, side: Side, amount: u128) -> Result<(), String> {
        self.change(id, side, |_, pending| {
            *pending = pending.checked_add(amount)?;
            Some(())
        })
    }

    fn release(&mut self, id: AccountId, side: Side, amount: u128) -> Result<(), String> {
        self.change(id, side, |_, pending| {
            *pending = pending.checked_sub(amount)?;
            Some(())
        })
    }

    /// Changes one side's posted and pending totals, and checks that their sum stays in range.
    fn change(
        &mut self,
        id: AccountId,
        side: Side,
        change: impl FnOnce(&mut u128, &mut u128) -> Option<()>,
    ) -> Result<(), String> {
        let a = self
            .accounts
            .get_mut(&id)
            .ok_or_else(|| format!("account {id} was never opened"))?;
        let (posted, pending) = match side {
            Side::Debit => (&mut a.debits_posted, &mut a.debits_pending),
            Side::Credit => (&mut a.credits_posted, &mut a.credits_pending),
        };
        change(posted, pending)
            .and_then(|()| posted.checked_add(*pending))
            .map(drop)
            .ok_or_else(|| format!("the balance of account {id} is out of range"))
    }

    fn add_posted(
        &mut self,
        transfer: Transfer,
        at: u64,
        attempt: Option<Attempt>,
    ) -> Result<(), String> {
        let posted = Posted {
            transfer,
            at,
            attempt,
        };
        match self.posted.insert(transfer.id, posted) {
            None => Ok(()),
            Some(_) => Err(format!("transfer {} was posted twice", transfer.id)),
        }
    }

    fn end_debit_hold(&mut self, lsn: Lsn) -> Result<Transfer, String> {
        let transfer = self
            .debit_holds
            .remove(&lsn)
            .ok_or_else(|| format!("there is no open debit hold {lsn}"))?;
        self.debit_hold_ids.remove(&transfer.id);
        self.release(transfer.debit, Side::Debit, transfer.amount)?;
        Ok(transfer)
    }

    fn end_credit_hold(&mut self, attempt: Attempt) -> Result<Transfer, String> {
        let transfer = self
            .credit_holds
            .remove(&attempt)
            .ok_or_else(|| format!("there is no open credit hold {attempt:?}"))?;
        self.credit_hold_ids.remove(&transfer.id);
        self.release(transfer.credit, Side::Credit, transfer.amount)?;
        Ok(transfer)
    }

    #[cfg(test)]
    pub fn accounts(&self) -> impl Iterator<Item = &AccountBalance> {
        self.accounts.values()
    }

    #[cfg(test)]
    pub fn all_posted(&self) -> impl Iterator<Item = &Posted> {
        self.posted.values()
    }
}

impl From<&Posted> for PostedTransfer {
    fn from(p: &Posted) -> Self {
        Self {
            transfer: p.transfer,
            posted_at: p.at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// None of these can happen live. Reading them back must fail, not panic or go unnoticed.
    #[test]
    fn a_log_that_contradicts_itself_is_refused() {
        let account = |id| Record::AccountOpened {
            account: Account {
                id: AccountId(id),
                ledger: LedgerCode(1),
                limit: BalanceLimit::None,
            },
        };
        let transfer = |id, amount| Transfer {
            id: TransferId(id),
            debit: AccountId(0),
            credit: AccountId(2),
            amount,
        };
        let posted = |id, amount| Record::TransferPosted {
            transfer: transfer(id, amount),
        };
        let debit_held = |id, amount| Record::DebitHeld {
            transfer: transfer(id, amount),
        };
        let attempt = |lsn| Attempt {
            coordinator: ShardId(1),
            lsn,
        };
        let credit_held = |lsn, id| Record::CreditHeld {
            attempt: attempt(lsn),
            transfer: Transfer {
                debit: AccountId(1),
                ..transfer(id, 1)
            },
        };
        let wrong_coordinator = Record::CreditHeld {
            attempt: attempt(1),
            transfer: transfer(1, 1),
        };
        let bad: [(&str, Vec<Record>); 10] = [
            ("wrong coordinator", vec![wrong_coordinator]),
            ("another shard", vec![account(1)]),
            ("opened twice", vec![account(0)]),
            ("posted twice", vec![posted(1, 1), posted(1, 1)]),
            ("held twice", vec![debit_held(1, 1), debit_held(1, 1)]),
            ("held twice", vec![credit_held(1, 1), credit_held(1, 2)]),
            ("held twice", vec![credit_held(1, 1), credit_held(2, 1)]),
            ("out of range", vec![posted(1, u128::MAX), posted(2, 1)]),
            ("out of range", vec![posted(1, u128::MAX), debit_held(2, 1)]),
            (
                "no open",
                vec![Record::CreditReleased {
                    attempt: attempt(9),
                }],
            ),
        ];
        for (reason, records) in bad {
            let mut state = State::new(ShardId(0), 2);
            let all: Vec<_> = [account(0), account(2)]
                .into_iter()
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
                        record: *record,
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
