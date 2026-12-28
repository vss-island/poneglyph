//! Random work on a ledger, compared with a model that is too simple to be wrong.
//!
//! The model keeps balances in a map and runs one transaction after another. The ledger has shards,
//! messages, holds, a log and restarts, and must give the same answers.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use common::{LITTLE_MEMORY, Rng, for_seeds};
use poneglyph::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Balance {
    account: Account,
    debits: u128,
    credits: u128,
}

#[derive(Clone, Default)]
struct Model {
    accounts: HashMap<AccountId, Balance>,
    transfers: HashMap<TransferId, Transfer>,
}

#[derive(Clone, Copy, Debug)]
enum Change {
    Open(Account),
    Post(Transfer),
}

/// The indexes of the changes that were already made, or the reasons that are right for a refusal.
type Expected = Result<Vec<usize>, Vec<Reject>>;

impl Model {
    fn commit(&mut self, changes: &[Change]) -> Expected {
        // What is wrong with the request itself comes first.
        if changes.is_empty() {
            return Err(vec![Reject::EmptyTransaction]);
        }
        let mut accounts = HashMap::new();
        let mut transfers = HashMap::new();
        for change in changes {
            let wrong = match change {
                Change::Open(a) => match accounts.insert(a.id, *a) {
                    Some(other) if other != *a => Some(Reject::AccountConflict(a.id)),
                    _ => None,
                },
                Change::Post(t) => match transfers.insert(t.id, *t) {
                    Some(other) if other != *t => Some(Reject::TransferConflict(t.id)),
                    Some(_) => None,
                    None if t.amount == 0 => Some(Reject::ZeroAmount),
                    None if t.debit == t.credit => Some(Reject::SameAccount),
                    None => None,
                },
            };
            if let Some(reject) = wrong {
                return Err(vec![reject]);
            }
        }
        let mut next = self.clone();
        let mut duplicates = Vec::new();
        // Shards check their parts independently, so any one that is wrong can be named.
        let mut wrong = Vec::new();
        for (index, change) in changes.iter().enumerate() {
            match next.make(change) {
                Ok(true) => duplicates.push(index),
                Ok(false) => {}
                Err(reasons) => wrong.extend(reasons),
            }
        }
        if !wrong.is_empty() {
            return Err(wrong);
        }
        *self = next;
        Ok(duplicates)
    }

    /// Returns whether the change was already made, or everything that is wrong with it. A side of
    /// a transfer that has no problem is changed even if the other side has one.
    fn make(&mut self, change: &Change) -> Result<bool, Vec<Reject>> {
        let t = match change {
            Change::Open(account) => {
                let new = Balance {
                    account: *account,
                    debits: 0,
                    credits: 0,
                };
                return match self.accounts.get(&account.id) {
                    Some(b) if b.account == *account => Ok(true),
                    Some(_) => Err(vec![Reject::AccountConflict(account.id)]),
                    None => {
                        self.accounts.insert(account.id, new);
                        Ok(false)
                    }
                };
            }
            Change::Post(t) => t,
        };
        let mut wrong = Vec::new();
        match self.transfers.get(&t.id) {
            Some(known) if known == t => return Ok(true),
            // The accounts can be on shards that don't know this id.
            Some(_) => wrong.push(Reject::TransferConflict(t.id)),
            None => {}
        }
        let ledgers = [t.debit, t.credit].map(|id| {
            let Some(b) = self.accounts.get_mut(&id) else {
                wrong.push(Reject::AccountNotFound(id));
                return None;
            };
            let (side, other, limited) = if id == t.debit {
                (&mut b.debits, b.credits, BalanceLimit::DebitsWithinCredits)
            } else {
                (&mut b.credits, b.debits, BalanceLimit::CreditsWithinDebits)
            };
            match side.checked_add(t.amount) {
                None => wrong.push(Reject::BalanceOverflow(id)),
                Some(sum) if b.account.limit == limited && sum > other => {
                    wrong.push(Reject::LimitExceeded(id));
                }
                Some(sum) => *side = sum,
            }
            Some(b.account.ledger)
        });
        if let [Some(debit), Some(credit)] = ledgers
            && debit != credit
        {
            wrong.push(Reject::LedgerMismatch);
        }
        if !wrong.is_empty() {
            return Err(wrong);
        }
        self.transfers.insert(t.id, *t);
        Ok(false)
    }

    /// Compares everything.
    fn check(&self, ledger: &Ledger, ids: &[AccountId]) {
        for id in ids {
            let found = ledger.account(*id).unwrap();
            let pending = found.map(|a| (a.debits_pending, a.credits_pending));
            assert!(matches!(pending, None | Some((0, 0))), "{found:?}");
            let found = found.map(|a| Balance {
                account: a.account,
                debits: a.debits_posted,
                credits: a.credits_posted,
            });
            assert_eq!(found, self.accounts.get(id).copied());
        }
        for (id, transfer) in &self.transfers {
            let found = ledger.posted_transfer(*id).unwrap();
            assert_eq!(found.map(|p| p.transfer), Some(*transfer));
        }
        let mut accounts = 0;
        let mut totals = BTreeMap::<LedgerCode, (u128, u128)>::new();
        for shard in (0..ledger.shard_count()).map(ShardId) {
            let summary = ledger.summary(shard).unwrap();
            accounts += summary.accounts;
            assert_eq!(summary.pending_holds, 0);
            for (code, t) in summary.totals {
                let sum = totals.entry(code).or_default();
                sum.0 = sum.0.wrapping_add(t.debits_posted);
                sum.1 = sum.1.wrapping_add(t.credits_posted);
            }
        }
        assert_eq!(accounts, self.accounts.len());
        assert!(totals.values().all(|(d, c)| d == c), "{totals:?}");
    }
}

const ACCOUNTS: usize = 9;

fn account_id(n: usize, shards: u16) -> AccountId {
    AccountId((n as u128 + 1) << 16).on_shard(ShardId(n as u16 % shards))
}

fn random_change(rng: &mut Rng, shards: u16) -> Change {
    // One more than are ever opened by the first branch
    let pick = |rng: &mut Rng| account_id(rng.below(ACCOUNTS), shards);
    if rng.one_in(5) {
        let n = rng.below(ACCOUNTS - 1);
        // Almost always the same settings for an id
        let settings = if rng.one_in(15) { n + 1 } else { n };
        return Change::Open(Account {
            id: account_id(n, shards),
            ledger: LedgerCode(1 + u32::from(settings == 5)),
            limit: match settings % 3 {
                0 => BalanceLimit::None,
                1 => BalanceLimit::DebitsWithinCredits,
                _ => BalanceLimit::CreditsWithinDebits,
            },
        });
    }
    let amounts = [0, 1, 1, 2, 3, 5, 10, 100, 1 << 64, u128::MAX - 5, u128::MAX];
    let large = rng.one_in(20);
    let below = if large { amounts.len() } else { 8 };
    Change::Post(Transfer {
        // Few enough ids that they collide
        id: TransferId(u128::from(rng.next() % 400)),
        debit: pick(rng),
        credit: pick(rng),
        amount: amounts[rng.below(below).max(usize::from(!rng.one_in(20)))],
    })
}

#[test]
fn one_client_gets_the_answers_of_the_model() {
    for_seeds(16, |seed| {
        let mut rng = Rng(seed);
        let shards = 1 + (seed % 6) as u16;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let on_disk = rng.one_in(2);
        let open = || match on_disk {
            true => Ledger::open_with_memory(&path, LITTLE_MEMORY).unwrap(),
            false => Ledger::open(&path).unwrap(),
        };
        drop(Ledger::create(&path, shards).unwrap());
        let mut ledger = open();
        let mut model = Model::default();
        let ids: Vec<_> = (0..ACCOUNTS).map(|n| account_id(n, shards)).collect();
        let mut sent = Vec::<Vec<Change>>::new();
        let (mut posted, mut refused) = (0, 0);
        for step in 0..300 {
            let changes = if !sent.is_empty() && rng.one_in(10) {
                rng.pick(&sent) // A client that lost the answer
            } else {
                let count = if rng.one_in(3) { rng.below(6) } else { 1 };
                (0..count)
                    .map(|_| random_change(&mut rng, shards))
                    .collect()
            };
            let mut transaction = Transaction::new();
            for change in &changes {
                match change {
                    Change::Open(account) => transaction.open_account(*account),
                    Change::Post(transfer) => transaction.transfer(*transfer),
                };
            }
            let expected = model.commit(&changes);
            let result = ledger.commit(transaction);
            match (&expected, &result) {
                (Ok(duplicates), Ok(receipt)) => {
                    let found: Vec<_> = receipt.duplicates.iter().map(|d| d.index).collect();
                    assert_eq!(found, *duplicates, "step {step}: {changes:?}");
                    posted += 1;
                }
                (Err(reasons), Err(Error::Rejected(reject))) if reasons.contains(reject) => {
                    refused += 1;
                }
                _ => panic!("step {step}: {changes:?}\n{result:?}, but expected {expected:?}"),
            }
            sent.push(changes);
            if rng.one_in(60) {
                drop(ledger);
                ledger = open();
            }
            if rng.one_in(30) {
                model.check(&ledger, &ids);
            }
        }
        model.check(&ledger, &ids);
        assert!(
            posted > 20 && refused > 20,
            "{posted} posted, {refused} refused"
        );
    });
}

/// Many clients at once. The order isn't known, so this checks what is true in every order.
#[test]
fn many_clients_never_see_an_impossible_balance() {
    const CLIENTS: usize = 6;
    for_seeds(6, |seed| {
        let shards = 1 + (seed % 4) as u16;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        drop(Ledger::create(&path, shards).unwrap());
        let ledger = Ledger::open_with_memory(&path, LITTLE_MEMORY).unwrap();
        let ids: Vec<_> = (0..ACCOUNTS).map(|n| account_id(n, shards)).collect();
        for (n, id) in ids.iter().enumerate() {
            let limit = match n {
                0 => BalanceLimit::None,
                _ => BalanceLimit::DebitsWithinCredits,
            };
            let (id, code) = (*id, LedgerCode(1));
            ledger
                .open_account(Account {
                    id,
                    ledger: code,
                    limit,
                })
                .unwrap();
        }
        // What was sent to each account, and what of that was confirmed. The truth is between them.
        let sent: Vec<_> = ids.iter().map(|_| AtomicU64::new(0)).collect();
        let confirmed: Vec<_> = ids.iter().map(|_| AtomicU64::new(0)).collect();
        let results = thread::scope(|s| {
            let clients: Vec<_> = (0..CLIENTS)
                .map(|client| {
                    let (ledger, ids, sent, confirmed) = (&ledger, &ids, &sent, &confirmed);
                    s.spawn(move || {
                        let mut rng = Rng(seed << 8 | client as u64);
                        let mut accepted = Vec::new();
                        let mut last = vec![0; ids.len()];
                        for n in 0..80 {
                            let (from, mut to) = (rng.below(ACCOUNTS), rng.below(ACCOUNTS));
                            if from == to {
                                to = (to + 1) % ACCOUNTS;
                            }
                            let from = if rng.one_in(3) && to != 0 { 0 } else { from };
                            let amount = 1 + rng.below(20) as u64;
                            let transfer = Transfer {
                                id: TransferId(
                                    (client as u128) << 64 | n << 3 | rng.below(8) as u128,
                                ),
                                debit: ids[from],
                                credit: ids[to],
                                amount: amount.into(),
                            };
                            sent[to].fetch_add(amount, Ordering::SeqCst);
                            match ledger.transfer(transfer) {
                                Ok(_) => {
                                    confirmed[to].fetch_add(amount, Ordering::SeqCst);
                                    accepted.push(transfer);
                                }
                                Err(Error::Rejected(Reject::LimitExceeded(id))) => {
                                    assert_eq!(id, ids[from]);
                                }
                                Err(e) => panic!("{e}"),
                            }
                            let look = rng.below(ACCOUNTS);
                            let at_least = confirmed[look].load(Ordering::SeqCst);
                            let a = ledger.account(ids[look]).unwrap().unwrap();
                            let at_most = sent[look].load(Ordering::SeqCst);
                            let credits = a.credits_posted as u64;
                            assert!((at_least..=at_most).contains(&credits), "{a:?}");
                            assert!(credits >= last[look], "a balance went back: {a:?}");
                            last[look] = credits;
                            assert!(look == 0 || a.debits_posted <= a.credits_posted, "{a:?}");
                        }
                        accepted
                    })
                })
                .collect();
            let results = clients.into_iter().map(|c| c.join().unwrap());
            results.collect::<Vec<_>>().concat()
        });
        let mut model = Model::default();
        for id in &ids {
            let account = ledger.account(*id).unwrap().unwrap().account;
            let (debits, credits) = (0, 0);
            model.accounts.insert(
                *id,
                Balance {
                    account,
                    debits,
                    credits,
                },
            );
        }
        for t in results {
            model.accounts.get_mut(&t.debit).unwrap().debits += t.amount;
            model.accounts.get_mut(&t.credit).unwrap().credits += t.amount;
            assert!(model.transfers.insert(t.id, t).is_none());
        }
        model.check(&ledger, &ids);
    });
}
