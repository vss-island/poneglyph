//! Everything one shard knows. It can always be rebuilt by replaying the shard's log.
//!
//! [`State::check`] decides whether changes are allowed, and [`State::apply`] makes them. Live
//! requests and recovery share `apply`, so a restart always rebuilds the balances that clients saw.
//!
//! Accounts and undecided transactions are in memory. Transfers and rows are in the [`Store`], which
//! also keeps a copy of the rest from time to time. So a restart only has to replay the end of the
//! log.
//!
//! # Account history
//!
//! The store has the transfers of each account in the order of their posting times, each with the
//! account's totals after it. So a past balance is one lookup.
//!
//! The log is in another order, because a shard can hear late that a transaction was posted. Putting
//! an entry in the middle would make all later totals wrong. So new entries first go to `recent`, and
//! move to the store when nothing can come before them any more. A hold can only be posted later than
//! the time it was made. So everything up to the oldest hold is settled.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, hash_map};
use std::sync::Arc;

use crate::entry::{self, HistoryEntry, Place};
use crate::log::{LogIdentity, LogPosition, Replay};
use crate::record::{
    Attempt, Entry, Key, Lsn, Record, put_attempt, put_bytes, put_writes, take, take_attempt,
    take_bytes, take_writes,
};
use crate::storage::{Directory, StorageError};
use crate::store::{Checkpoint, Direction, Scan, Store};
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
    /// The timestamp of this shard's own record. The transaction can only be posted later.
    pub held_at: u64,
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

pub(crate) struct State {
    shard: ShardId,
    shard_count: u16,
    accounts: HashMap<AccountId, AccountBalance>,
    /// Accounts that are different from their copy in the store.
    changed: HashSet<AccountId>,
    /// Transfers with an account or their id on this shard.
    transfer_count: u64,
    tables: Vec<Table>,
    holds: HashMap<Attempt, Hold>,
    /// The keys that the holds are about to write.
    held_keys: HashMap<Key, Attempt>,
    /// The holds by the time they were made.
    holds_by_time: BTreeSet<(u64, Attempt)>,
    /// The end of each account's history, which is not settled yet.
    recent: BTreeMap<(Place, AccountId), PostedTransfer>,
    /// For each account in `recent`, the sum of its transfers there.
    recent_totals: HashMap<AccountId, Totals>,
    /// Has the transfers, the settled history, the rows, and the posting time of every transaction
    /// that this shard coordinated, for shards that ask.
    store: Store,
    /// The most log to replay after a restart, in bytes, and how much of the log was there when the
    /// state was last saved.
    max_replay: u64,
    saved: u64,
}

impl State {
    /// Opens what the store has. The log must then be replayed from the returned position on, or
    /// from its beginning if there is none.
    ///
    /// The store writes to disk whenever it has taken in about `memory` bytes.
    pub fn open(
        directory: Box<dyn Directory>,
        identity: &LogIdentity,
        memory: usize,
    ) -> Result<(Self, Option<LogPosition>), StorageError> {
        let (store, checkpoint) = Store::open(directory, *identity, memory, entry::filter_key)?;
        let mut state = Self {
            shard: identity.shard,
            shard_count: identity.shard_count,
            accounts: HashMap::new(),
            changed: HashSet::new(),
            transfer_count: 0,
            tables: Vec::new(),
            holds: HashMap::new(),
            held_keys: HashMap::new(),
            holds_by_time: BTreeSet::new(),
            recent: BTreeMap::new(),
            recent_totals: HashMap::new(),
            store,
            max_replay: 4 * memory as u64,
            saved: 0,
        };
        let Some(checkpoint) = checkpoint else {
            return Ok((state, None));
        };
        let accounts = decoded(state.store.scan(entry::all_accounts())?, |key, value| {
            entry::decode_account(key, value)
        });
        let accounts = accounts.map(|a| a.map(|a| (a.account.id, a)));
        let accounts = accounts.collect::<Result<_, _>>()?;
        state.accounts = accounts;
        state
            .load_extra(&checkpoint.extra)
            .ok_or_else(|| unreadable("what was open at the checkpoint"))?;
        state.saved = checkpoint.position.offset;
        Ok((state, Some(checkpoint.position)))
    }

    /// Everything that is not in the store as entries: the tables, the holds, the recent history and
    /// the number of transfers.
    fn extra(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(self.transfer_count.to_le_bytes());
        out.extend((self.tables.len() as u32).to_le_bytes());
        for table in &self.tables {
            put_bytes(&mut out, table.name.as_bytes());
            put_bytes(&mut out, &table.definition);
            out.extend(table.posted_at.to_le_bytes());
        }
        out.extend((self.holds.len() as u32).to_le_bytes());
        for (attempt, hold) in self.holds() {
            put_attempt(&mut out, attempt);
            out.extend((hold.participants.len() as u16).to_le_bytes());
            for shard in &hold.participants {
                out.extend(shard.0.to_le_bytes());
            }
            out.extend(hold.prepared_at.to_le_bytes());
            out.extend(hold.held_at.to_le_bytes());
            put_writes(&mut out, &hold.writes);
        }
        out.extend((self.recent.len() as u32).to_le_bytes());
        for ((place, account), transfer) in &self.recent {
            put_bytes(&mut out, &entry::history_key(*account, *place));
            let entry = HistoryEntry {
                transfer: *transfer,
                totals: Totals::default(),
            };
            put_bytes(&mut out, &entry::encode_history(*account, &entry));
        }
        out
    }

    fn load_extra(&mut self, mut input: &[u8]) -> Option<()> {
        let input = &mut input;
        self.transfer_count = u64::from_le_bytes(take(input)?);
        for _ in 0..u32::from_le_bytes(take(input)?) {
            self.tables.push(Table {
                name: std::str::from_utf8(take_bytes(input)?).ok()?.into(),
                definition: take_bytes(input)?.into(),
                posted_at: u64::from_le_bytes(take(input)?),
            });
        }
        for _ in 0..u32::from_le_bytes(take(input)?) {
            let attempt = take_attempt(input)?;
            let participants = (0..u16::from_le_bytes(take(input)?))
                .map(|_| Some(ShardId(u16::from_le_bytes(take(input)?))))
                .collect::<Option<_>>()?;
            let hold = Hold {
                participants,
                prepared_at: u64::from_le_bytes(take(input)?),
                held_at: u64::from_le_bytes(take(input)?),
                writes: take_writes(input)?,
            };
            // The accounts already count its amounts as pending.
            for write in &hold.writes {
                self.held_keys.insert(write.key(), attempt);
            }
            self.holds_by_time.insert((hold.held_at, attempt));
            self.holds.insert(attempt, hold);
        }
        for _ in 0..u32::from_le_bytes(take(input)?) {
            let key = take_bytes(input)?;
            let transfer = entry::decode_history(key, take_bytes(input)?)?.transfer;
            let (place, account) = entry::decode_history_key(key)?;
            self.add_recent(account, place, transfer);
        }
        input.is_empty().then_some(())
    }

    /// Must be called now and then with the end of the log. The state must be exactly what the log
    /// has up to there, and the log must be synced. Writes the state to disk, a bit at a time.
    pub fn maintain(&mut self, position: LogPosition) -> Result<(), StorageError> {
        if self.store.is_full() || position.offset - self.saved >= self.max_replay {
            self.save(position)?;
        }
        self.store.keep_up()
    }

    /// Whether [`Self::work`] has something to do.
    pub fn has_work(&self) -> bool {
        self.store.has_work()
    }

    /// Does a small piece of the work on disk that [`Self::maintain`] would do later.
    pub fn work(&mut self) -> Result<(), StorageError> {
        self.store.step()
    }

    fn save(&mut self, position: LogPosition) -> Result<(), StorageError> {
        self.saved = position.offset;
        for id in std::mem::take(&mut self.changed) {
            let value = entry::encode_account(&self.accounts[&id]);
            self.store.put(&entry::account_key(id), &value);
        }
        let extra = self.extra();
        self.store.freeze(Checkpoint { position, extra })
    }

    pub fn account(&self, id: AccountId) -> Option<&AccountBalance> {
        self.accounts.get(&id)
    }

    /// A transfer with an account or its id on this shard.
    pub fn transfer(&self, id: TransferId) -> Result<Option<PostedTransfer>, StorageError> {
        let key = entry::transfer_key(id);
        let found = self.store.get(&key)?.map(|value| {
            entry::decode_transfer(&key, &value).ok_or_else(|| unreadable("a transfer"))
        });
        found.transpose()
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
    pub fn committed(&self, hold: Lsn) -> Result<Option<u64>, StorageError> {
        let found = self.store.get(&entry::decision_key(hold))?.map(|value| {
            let at = value.try_into().map(u64::from_le_bytes);
            at.map_err(|_| unreadable("a decision"))
        });
        found.transpose()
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
            posted_transfers: self.transfer_count as usize,
            pending_holds: self.holds.len(),
            totals,
        }
    }

    pub fn accounts(&self) -> impl Iterator<Item = &AccountBalance> {
        self.accounts.values()
    }

    /// Every transfer with a part on this shard, by id.
    pub fn transfers(&self) -> Result<impl Iterator<Item = Stored<PostedTransfer>>, StorageError> {
        let scan = self.store.scan(entry::all_transfers())?;
        Ok(decoded(scan, entry::decode_transfer))
    }

    /// The transfers whose id belongs to this shard. Over all shards, that is each transfer once.
    pub fn own_transfers(
        &self,
    ) -> Result<impl Iterator<Item = Stored<PostedTransfer>>, StorageError> {
        let is_own = |t: &PostedTransfer| t.transfer.id.shard(self.shard_count) == self.shard;
        let transfers = self.transfers()?;
        Ok(transfers.filter(move |t| t.as_ref().map_or(true, is_own)))
    }

    /// An account's transfers that were posted from `first` to `last`, both included, by time.
    pub fn history(
        &self,
        account: AccountId,
        first: u64,
        last: u64,
        direction: Direction,
    ) -> impl Iterator<Item = Stored<HistoryEntry>> {
        let mut recent = Vec::new();
        if let (Some(sum), Some(a)) = (
            self.recent_totals.get(&account),
            self.accounts.get(&account),
        ) {
            let mut totals = Totals {
                debits_posted: a.debits_posted - sum.debits_posted,
                credits_posted: a.credits_posted - sum.credits_posted,
            };
            for ((_, id), transfer) in &self.recent {
                if *id == account {
                    *totals_of(&mut totals, account, transfer) += transfer.transfer.amount;
                    if (first..=last).contains(&transfer.posted_at) {
                        let transfer = *transfer;
                        recent.push(Ok(HistoryEntry { transfer, totals }));
                    }
                }
            }
        }
        let keys = entry::history_keys(account, first, last);
        let prefix = entry::history_prefix(account);
        let settled = (first <= last).then(|| {
            let scan = self.store.scan_appended(keys, direction, &prefix);
            decoded(scan, entry::decode_history)
        });
        let settled = settled.into_iter().flatten();
        // Recent entries are later than all settled ones.
        let (before, after) = match direction {
            Direction::Ascending => (Vec::new(), recent),
            Direction::Descending => {
                recent.reverse();
                (recent, Vec::new())
            }
        };
        before.into_iter().chain(settled).chain(after)
    }

    /// An account's totals at a time in the past, or `None` if it wasn't open yet.
    pub fn totals_at(&self, id: AccountId, at: u64) -> Result<Option<Totals>, StorageError> {
        if self.accounts.get(&id).is_none_or(|a| a.opened_at > at) {
            return Ok(None);
        }
        let last = self.history(id, 0, at, Direction::Descending).next();
        let totals = last.transpose()?.map(|entry| entry.totals);
        Ok(Some(totals.unwrap_or_default()))
    }

    pub fn row(&self, key: &RowKey) -> Result<Option<Row>, StorageError> {
        let found = self.store.get(&entry::row_key(key))?;
        found
            .map(|value| to_row(&value).ok_or_else(|| unreadable("a row")))
            .transpose()
    }

    pub fn rows(&self, table: u32) -> Result<impl Iterator<Item = Stored<Row>>, StorageError> {
        let scan = self.store.scan(entry::all_rows(table))?;
        Ok(decoded(scan, |_, value| to_row(value)))
    }

    /// All tables, on shard 0. Other shards have none.
    pub fn tables(&self) -> &[Table] {
        &self.tables
    }

    /// Everything that matters, in a form that doesn't depend on how the store has arranged it.
    #[cfg(test)]
    pub fn contents(&self) -> impl PartialEq + std::fmt::Debug + use<> {
        let everything = crate::store::Keys {
            start: Vec::new(),
            end: vec![u8::MAX],
        };
        let mut entries = Vec::new();
        let mut scan = self.store.scan(everything).unwrap();
        while scan.next().unwrap() {
            // The copies of the accounts are only up to date at a checkpoint.
            if entry::decode_account(scan.key(), scan.value().unwrap()).is_none() {
                entries.push((scan.key().to_vec(), scan.value().unwrap().to_vec()));
            }
        }
        let accounts: BTreeMap<_, _> = self.accounts.iter().map(|(id, a)| (*id, *a)).collect();
        let held_keys: BTreeMap<_, _> = self.held_keys.clone().into_iter().collect();
        let held = (held_keys, self.holds_by_time.clone());
        (accounts, self.extra(), held, entries)
    }

    fn is_here(&self, id: AccountId) -> bool {
        id.shard(self.shard_count) == self.shard
    }

    /// Checks this shard's part of a transaction, in order. Each write comes with its index in the
    /// transaction, and each key appears once. An error is about the first write with a problem.
    ///
    /// Held amounts count as if they had posted. So a hold can always be posted later, whatever
    /// else happens to its accounts in the meantime.
    ///
    /// The outer error means that the store can't be read.
    pub fn check(
        &self,
        writes: &[(usize, Write)],
    ) -> Result<Result<Checked, Problem>, StorageError> {
        let mut checked = Checked::default();
        let mut accounts = Overlay {
            state: self,
            changed: HashMap::new(),
        };
        for (index, write) in writes {
            let index = *index;
            match self.existing(write)? {
                Ok(None) => {}
                Ok(Some(posted_at)) => {
                    checked.duplicates.push(Duplicate { index, posted_at });
                    continue;
                }
                Err(reject) => return Ok(Err(Problem::Rejected(index, reject))),
            }
            if let Some(attempt) = self.holder(&write.key()) {
                return Ok(Err(Problem::HeldBy(attempt)));
            }
            match write {
                Write::OpenAccount(account) => {
                    let new = new_account(*account, 0);
                    accounts.changed.insert(account.id, new);
                }
                Write::Transfer(transfer) => match accounts.add(transfer) {
                    Ok(ledger) => checked.ledgers.extend(ledger.map(|l| (index, l))),
                    Err(reject) => return Ok(Err(Problem::Rejected(index, reject))),
                },
                Write::InsertRow { .. } | Write::CreateTable { .. } => {}
            }
        }
        Ok(Ok(checked))
    }

    /// When the same write was made before, or an error if its key was used for something else.
    fn existing(&self, write: &Write) -> Result<Result<Option<u64>, Reject>, StorageError> {
        Ok(match write {
            Write::OpenAccount(account) => match self.accounts.get(&account.id) {
                Some(a) if a.account == *account => Ok(Some(a.opened_at)),
                Some(_) => Err(Reject::AccountConflict(account.id)),
                None => Ok(None),
            },
            Write::Transfer(transfer) => match self.transfer(transfer.id)? {
                Some(p) if p.transfer == *transfer => Ok(Some(p.posted_at)),
                Some(_) => Err(Reject::TransferConflict(transfer.id)),
                None => Ok(None),
            },
            // What a row or a table contains is up to the SQL layer. Here only the key counts.
            Write::InsertRow { key, .. } => Ok(self.row(key)?.map(|r| r.posted_at)),
            Write::CreateTable { name, .. } => {
                let table = self.tables.iter().find(|t| t.name == *name);
                Ok(table.map(|t| t.posted_at))
            }
        })
    }

    /// Makes one logged change. An error means the log contradicts itself.
    pub fn apply(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError> {
        self.change(lsn, entry).map_err(StorageError::Corrupt)?;
        self.settle();
        Ok(())
    }

    fn change(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), String> {
        let own = |lsn| Attempt {
            coordinator: self.shard,
            lsn,
        };
        match &entry.record {
            Record::Applied { writes } => self.write_all(writes, entry.at, self.shard),
            Record::Prepared {
                participants,
                writes,
            } => {
                let hold = Hold {
                    participants: participants.clone(),
                    prepared_at: entry.at,
                    held_at: entry.at,
                    writes: writes.clone(),
                };
                self.add_hold(own(lsn), hold)
            }
            Record::Held {
                attempt,
                prepared_at,
                writes,
            } => {
                if attempt.coordinator == self.shard {
                    return Err(format!("{attempt:?} has the wrong coordinator"));
                }
                let hold = Hold {
                    participants: Vec::new(),
                    prepared_at: *prepared_at,
                    held_at: entry.at,
                    writes: writes.clone(),
                };
                self.add_hold(*attempt, hold)
            }
            Record::Committed { hold } => {
                let ended = self.end_hold(own(*hold))?;
                let key = entry::decision_key(*hold);
                self.store.put(&key, &entry.at.to_le_bytes());
                self.write_all(&ended.writes, entry.at, self.shard)
            }
            Record::Aborted { hold } => self.end_hold(own(*hold)).map(drop),
            Record::Posted { attempt, posted_at } => {
                let ended = self.end_hold(*attempt)?;
                self.write_all(&ended.writes, *posted_at, attempt.coordinator)
            }
            Record::Released { attempt } => self.end_hold(*attempt).map(drop),
        }
    }

    fn write_all(&mut self, writes: &[Write], at: u64, coordinator: ShardId) -> Result<(), String> {
        for (index, write) in writes.iter().enumerate() {
            if !write.shards(self.shard_count).any(|s| s == self.shard) {
                return Err(format!("{:?} belongs to another shard", write.key()));
            }
            let replaced = match write {
                Write::OpenAccount(account) => {
                    let new = new_account(*account, at);
                    self.changed.insert(account.id);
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
                    let place = Place {
                        posted_at: at,
                        coordinator,
                        index: u16::try_from(index)
                            .map_err(|_| "it has too many writes".to_string())?,
                    };
                    for id in [transfer.debit, transfer.credit] {
                        if self.is_here(id) {
                            self.add_recent(id, place, new);
                        }
                    }
                    self.transfer_count += 1;
                    let key = entry::transfer_key(transfer.id);
                    self.store.put(&key, &entry::encode_transfer(&new))
                }
                Write::InsertRow { key, value } => {
                    let value = entry::encode_row(at, value);
                    self.store.put(&entry::row_key(key), &value)
                }
                Write::CreateTable { name, definition } => {
                    let known = self.tables.iter().any(|t| t.name == *name);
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

    fn add_recent(&mut self, account: AccountId, place: Place, transfer: PostedTransfer) {
        let totals = self.recent_totals.entry(account).or_default();
        *totals_of(totals, account, &transfer) += transfer.transfer.amount;
        self.recent.insert((place, account), transfer);
    }

    /// Moves history to the store that nothing can come before any more.
    fn settle(&mut self) {
        while let Some(first) = self.recent.first_entry() {
            let (place, account) = *first.key();
            if let Some((held_at, _)) = self.holds_by_time.first()
                && place.posted_at > *held_at
            {
                return;
            }
            let transfer = first.remove();
            let a = &self.accounts[&account];
            let hash_map::Entry::Occupied(mut later) = self.recent_totals.entry(account) else {
                unreachable!("the account has recent history");
            };
            *totals_of(later.get_mut(), account, &transfer) -= transfer.transfer.amount;
            let totals = Totals {
                debits_posted: a.debits_posted - later.get().debits_posted,
                credits_posted: a.credits_posted - later.get().credits_posted,
            };
            if *later.get() == Totals::default() {
                later.remove();
            }
            let value = entry::encode_history(account, &HistoryEntry { transfer, totals });
            self.store.put(&entry::history_key(account, place), &value);
        }
    }

    fn add_hold(&mut self, attempt: Attempt, hold: Hold) -> Result<(), String> {
        let writes = &hold.writes;
        for write in writes {
            if self.held_keys.insert(write.key(), attempt).is_some() {
                return Err(format!("{:?} was held twice", write.key()));
            }
        }
        self.change_held(writes, |pending, amount| pending.checked_add(amount))?;
        self.holds_by_time.insert((hold.held_at, attempt));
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
        self.holds_by_time.remove(&(hold.held_at, attempt));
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
        self.changed.insert(id);
        let (posted, pending) = totals_mut(a, side);
        change(posted, pending)
            .and_then(|()| posted.checked_add(*pending))
            .map(drop)
            .ok_or_else(|| format!("the balance of account {id} is out of range"))
    }
}

/// Hands each logged record to the state, and lets the store write along the way. So the memory that
/// is needed doesn't grow with the log.
impl Replay for State {
    fn record(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError> {
        // Live, `check` has made sure of this. Here the log may be wrong.
        let writes = match &entry.record {
            Record::Applied { writes }
            | Record::Prepared { writes, .. }
            | Record::Held { writes, .. } => &writes[..],
            _ => &[],
        };
        for write in writes {
            if !matches!(self.existing(write)?, Ok(None)) {
                let message = format!("{:?} was written twice", write.key());
                return Err(StorageError::Corrupt(message));
            }
        }
        self.apply(lsn, entry)
    }

    fn end_frame(&mut self, position: LogPosition) -> Result<(), StorageError> {
        self.maintain(position)
    }
}

/// An item of the store, or why it can't be read.
type Stored<T> = Result<T, StorageError>;

fn unreadable(what: &str) -> StorageError {
    StorageError::CorruptStore {
        file: "an entry".into(),
        detail: format!("{what} can't be read"),
    }
}

/// Reads all entries of a scan that were not deleted.
fn decoded<'a, T>(
    mut scan: Scan<'a>,
    decode: impl Fn(&[u8], &[u8]) -> Option<T> + 'a,
) -> impl Iterator<Item = Stored<T>> + 'a {
    let mut failed = false;
    std::iter::from_fn(move || {
        while !failed {
            match scan.next() {
                Ok(true) => {
                    let Some(value) = scan.value() else { continue };
                    let item = decode(scan.key(), value);
                    failed = item.is_none();
                    return Some(item.ok_or_else(|| unreadable("a value")));
                }
                Ok(false) => return None,
                Err(e) => {
                    failed = true;
                    return Some(Err(e));
                }
            }
        }
        None
    })
}

fn to_row(value: &[u8]) -> Option<Row> {
    let (posted_at, value) = entry::decode_row(value)?;
    let value = value.into();
    Some(Row { value, posted_at })
}

/// The total that a transfer adds to in the history of `account`.
fn totals_of<'a>(
    totals: &'a mut Totals,
    account: AccountId,
    transfer: &PostedTransfer,
) -> &'a mut u128 {
    if transfer.transfer.debit == account {
        &mut totals.debits_posted
    } else {
        &mut totals.credits_posted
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
    use crate::sim::MemDirectory;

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
            let identity = LogIdentity {
                database: 1,
                shard: ShardId(0),
                shard_count: 2,
            };
            let directory = Box::new(MemDirectory::default());
            let (mut state, _) = State::open(directory, &identity, 1 << 20).unwrap();
            let all: Vec<_> = std::iter::once(applied(&[account(0), account(2)]))
                .chain(records)
                .collect();
            let (last, good) = all.split_last().unwrap();
            let mut lsn = 0;
            let mut apply = |record: &Record| {
                lsn += 1;
                state.record(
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
            let error = apply(last).unwrap_err().to_string();
            assert!(error.contains(reason), "{error}");
        }
    }
}
