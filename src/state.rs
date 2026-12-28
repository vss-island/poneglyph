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
//! an entry in the middle would make all later totals wrong. So while an account has holds, its new
//! entries wait in `unsettled`, and move to the store when nothing can come before them any more. A
//! hold can only be posted later than the time it was made. So everything up to the account's oldest
//! hold is settled. Without holds, that is everything.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map, hash_map};
use std::sync::Arc;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::entry::{self, HistoryEntry, Place};
use crate::log::{LogIdentity, LogPosition, Replay};
use crate::old_rows::OldRows;
use crate::record::{
    Attempt, Entry, Key, Lsn, Record, put_attempt, put_bytes, put_writes, take, take_attempt,
    take_bytes, take_writes,
};
use crate::storage::{Directory, StorageError};
use crate::store::{Checkpoint, Direction, Scan, Store};
use crate::types::{
    Account, AccountBalance, AccountId, BalanceLimit, Duplicate, LedgerCode, PostedTransfer,
    Reject, RowKey, RowRange, ShardId, ShardSummary, Totals, Transfer, TransferId, Write,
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
    /// When the coordinator started the attempt, by its clock.
    pub prepared_at: u64,
    /// The same for this shard's hold. The transaction can only be posted later.
    pub held_at: u64,
    pub writes: Vec<Write>,
    /// Whether the log has this hold. If not, this shard coordinates, and a restart calls it off.
    pub is_logged: bool,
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
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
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

/// A row with its key as in its [`RowKey`].
type KeyAndRow = (Arc<[u8]>, Row);

/// The same for a time at which the row may not have been there.
type KeyAndPastRow = (Arc<[u8]>, Option<Row>);

/// A table definition. Its position in [`State::tables`] is its number.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Table {
    pub name: Arc<str>,
    pub definition: Arc<[u8]>,
    pub posted_at: u64,
}

/// The end of one account's history, as long as something can still come before a part of it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Unsettled {
    /// The holds with transfers of the account, by the time they were made.
    holds: BTreeSet<(u64, Attempt)>,
    recent: BTreeMap<Place, PostedTransfer>,
    /// The sum of the transfers in `recent`.
    totals: Totals,
}

/// An account in memory.
struct Known {
    now: AccountBalance,
    /// No transfer of the account was posted later than this.
    last_posted: u64,
}

pub(crate) struct State {
    shard: ShardId,
    shard_count: u16,
    /// In the order in which they were opened, or read from the store.
    accounts: IndexMap<AccountId, Known>,
    /// Accounts that are different from their copy in the store.
    changed: HashSet<AccountId>,
    /// Transfers with an account or their id on this shard.
    transfer_count: u64,
    tables: Vec<Table>,
    holds: HashMap<Attempt, Hold>,
    /// The keys that the holds are about to write.
    held_keys: HashMap<Key, Attempt>,
    /// Only has accounts with a hold. Sorted, so that equal states are written in the same way.
    unsettled: BTreeMap<AccountId, Unsettled>,
    /// Has the transfers, the settled history, the rows, and the posting time of every transaction
    /// that this shard coordinated, for shards that ask.
    store: Store,
    /// What the last changes of rows replaced.
    old_rows: OldRows,
    /// The highest [`Record::Ceiling`].
    ceiling: u64,
    /// The highest [`Record::Attempts`].
    attempts: u64,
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
        let last_at = checkpoint.as_ref().map_or(0, |c| c.position.last_at);
        let mut state = Self {
            shard: identity.shard,
            shard_count: identity.shard_count,
            accounts: IndexMap::new(),
            changed: HashSet::new(),
            transfer_count: 0,
            tables: Vec::new(),
            holds: HashMap::new(),
            held_keys: HashMap::new(),
            unsettled: BTreeMap::new(),
            store,
            old_rows: OldRows::new(memory, last_at),
            ceiling: 0,
            attempts: 0,
            max_replay: 4 * memory as u64,
            saved: 0,
        };
        let Some(checkpoint) = checkpoint else {
            return Ok((state, None));
        };
        let accounts = decoded(state.store.scan(entry::all_accounts())?, |key, value| {
            entry::decode_account(key, value)
        });
        let accounts = accounts.map(|a| {
            let mut now = a?;
            // These may include holds that were never logged. `load_extra` adds up the others.
            (now.debits_pending, now.credits_pending) = (0, 0);
            let last_posted = last_at;
            Ok((now.account.id, Known { now, last_posted }))
        });
        let accounts = accounts.collect::<Result<_, StorageError>>()?;
        state.accounts = accounts;
        state
            .load_extra(&checkpoint.extra)
            .ok_or_else(|| unreadable("what was open at the checkpoint"))?;
        state.saved = checkpoint.position.offset;
        Ok((state, Some(checkpoint.position)))
    }

    /// Everything that is not in the store as entries: the number of transfers, the ceiling, the
    /// numbers of attempts, the tables, the logged holds and the recent history.
    fn extra(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(self.transfer_count.to_le_bytes());
        out.extend(self.ceiling.to_le_bytes());
        out.extend(self.attempts.to_le_bytes());
        out.extend((self.tables.len() as u32).to_le_bytes());
        for table in &self.tables {
            put_bytes(&mut out, table.name.as_bytes());
            put_bytes(&mut out, &table.definition);
            out.extend(table.posted_at.to_le_bytes());
        }
        let mut holds = self.holds();
        holds.retain(|_, hold| hold.is_logged);
        out.extend((holds.len() as u32).to_le_bytes());
        for (attempt, hold) in holds {
            put_attempt(&mut out, attempt);
            out.extend((hold.participants.len() as u16).to_le_bytes());
            for shard in &hold.participants {
                out.extend(shard.0.to_le_bytes());
            }
            out.extend(hold.prepared_at.to_le_bytes());
            out.extend(hold.held_at.to_le_bytes());
            put_writes(&mut out, &hold.writes);
        }
        let recent: usize = self.unsettled.values().map(|u| u.recent.len()).sum();
        out.extend((recent as u32).to_le_bytes());
        for (account, unsettled) in &self.unsettled {
            for (place, transfer) in &unsettled.recent {
                put_bytes(&mut out, &entry::history_key(*account, *place));
                let entry = HistoryEntry {
                    transfer: *transfer,
                    totals: Totals::default(),
                };
                put_bytes(&mut out, &entry::encode_history(*account, &entry));
            }
        }
        out
    }

    fn load_extra(&mut self, mut input: &[u8]) -> Option<()> {
        let input = &mut input;
        self.transfer_count = u64::from_le_bytes(take(input)?);
        self.ceiling = u64::from_le_bytes(take(input)?);
        self.attempts = u64::from_le_bytes(take(input)?);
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
                is_logged: true,
            };
            self.add_hold(attempt, hold).ok()?;
        }
        for _ in 0..u32::from_le_bytes(take(input)?) {
            let key = take_bytes(input)?;
            let transfer = entry::decode_history(key, take_bytes(input)?)?.transfer;
            let (place, account) = entry::decode_history_key(key)?;
            // Only accounts with a hold have such entries.
            add_recent(self.unsettled.get_mut(&account)?, account, place, transfer);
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
            let value = entry::encode_account(&self.accounts[&id].now);
            self.store.put(&entry::account_key(id), &value);
        }
        let extra = self.extra();
        self.store.freeze(Checkpoint { position, extra })
    }

    pub fn account(&self, id: AccountId) -> Option<&AccountBalance> {
        self.accounts.get(&id).map(|a| &a.now)
    }

    /// The shard has promised to post nothing up to this time, not even after a restart.
    pub fn ceiling(&self) -> u64 {
        self.ceiling
    }

    /// No attempt of this shard had this number or a higher one, unless the log is from an older
    /// version. Then the number was the position of a record.
    pub fn attempts(&self) -> u64 {
        self.attempts
    }

    /// Holds this shard's own part of an attempt that it coordinates. The log doesn't have that.
    pub fn hold_own(&mut self, number: u64, hold: Hold) -> Result<(), StorageError> {
        let result = self.add_hold(self.own(number), hold);
        result.map_err(StorageError::Corrupt)
    }

    /// Ends such a hold without making its changes.
    pub fn release_own(&mut self, number: u64) -> Result<(), StorageError> {
        let ended = self.end_hold(self.own(number));
        ended.map(drop).map_err(StorageError::Corrupt)
    }

    fn own(&self, number: u64) -> Attempt {
        Attempt {
            coordinator: self.shard,
            number,
        }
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

    pub fn has_holds(&self) -> bool {
        !self.holds.is_empty()
    }

    /// Undecided transactions with transfers of this account, oldest first.
    ///
    /// Leaves out those that the log doesn't have. This shard decides about them itself.
    pub fn holds_of(&self, account: AccountId) -> impl Iterator<Item = Attempt> {
        let unsettled = self.unsettled.get(&account).into_iter();
        unsettled.flat_map(|u| u.holds.iter().map(|(_, attempt)| *attempt))
    }

    /// The posting time of a transaction that this shard coordinated.
    pub fn committed(&self, attempt: u64) -> Result<Option<u64>, StorageError> {
        let found = self.store.get(&entry::decision_key(attempt))?.map(|value| {
            let at = value.try_into().map(u64::from_le_bytes);
            at.map_err(|_| unreadable("a decision"))
        });
        found.transpose()
    }

    pub fn summary(&self) -> ShardSummary {
        let mut totals = BTreeMap::<LedgerCode, Totals>::new();
        for a in self.accounts() {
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
        self.accounts.values().map(|a| &a.now)
    }

    /// All accounts that were open at a time, with what they had received and spent by then. The
    /// pending amounts are those of now.
    ///
    /// Leaves out the first `skip` places. A place without an account at that time gives `None`, so a
    /// read can stop anywhere and go on later behind the places that it has seen. They don't change.
    pub fn accounts_at(
        &self,
        at: u64,
        skip: usize,
    ) -> impl Iterator<Item = Stored<Option<AccountBalance>>> {
        let known = self.accounts.get_range(skip..).into_iter().flatten();
        known.map(move |(_, a)| self.known_at(a, at))
    }

    /// One account as in [`State::accounts_at`], or `None` if it wasn't open yet.
    pub fn account_at(&self, id: AccountId, at: u64) -> Stored<Option<AccountBalance>> {
        match self.accounts.get(&id) {
            Some(a) => self.known_at(a, at),
            None => Ok(None),
        }
    }

    fn known_at(&self, a: &Known, at: u64) -> Stored<Option<AccountBalance>> {
        if a.now.opened_at > at {
            return Ok(None);
        }
        let mut then = a.now;
        if a.last_posted > at {
            let totals = self.totals_at(a.now.account.id, at)?.unwrap_or_default();
            then.debits_posted = totals.debits_posted;
            then.credits_posted = totals.credits_posted;
        }
        Ok(Some(then))
    }

    /// Every transfer with a part on this shard, by id, and only those after `after`.
    pub fn transfers(
        &self,
        after: Option<TransferId>,
    ) -> Result<impl Iterator<Item = Stored<PostedTransfer>>, StorageError> {
        let mut keys = entry::all_transfers();
        if let Some(after) = after {
            keys.start = just_after(entry::transfer_key(after));
        }
        let scan = self.store.scan(keys)?;
        Ok(decoded(scan, entry::decode_transfer))
    }

    /// Whether a transfer's id belongs to this shard. Over all shards, that is each transfer once.
    pub fn is_own(&self, transfer: &PostedTransfer) -> bool {
        transfer.transfer.id.shard(self.shard_count) == self.shard
    }

    /// An account's transfers that were posted from `first` to `last`, both included, by time.
    pub fn history(
        &self,
        account: AccountId,
        first: u64,
        last: u64,
        direction: Direction,
    ) -> impl Iterator<Item = Stored<HistoryEntry>> {
        // Recent entries are later than all settled ones. Going back, their totals are counted from
        // the account's current ones, so that a read that needs only the last few stops early.
        let unsettled = self.unsettled.get(&account).zip(self.account(account));
        let is_wanted = move |t: &PostedTransfer| (first..=last).contains(&t.posted_at);
        let newest_first = (direction == Direction::Descending).then_some(unsettled);
        let newest_first = newest_first.flatten().into_iter().flat_map(move |(u, a)| {
            let mut after = posted(a);
            u.recent.values().rev().filter_map(move |transfer| {
                let totals = after;
                *totals_of(&mut after, account, transfer) -= transfer.transfer.amount;
                let transfer = *transfer;
                is_wanted(&transfer).then_some(Ok(HistoryEntry { transfer, totals }))
            })
        });
        let oldest_first = (direction == Direction::Ascending).then_some(unsettled);
        let oldest_first = oldest_first.flatten().into_iter().flat_map(move |(u, a)| {
            let mut totals = before(a, &u.totals);
            u.recent.values().filter_map(move |transfer| {
                *totals_of(&mut totals, account, transfer) += transfer.transfer.amount;
                let transfer = *transfer;
                is_wanted(&transfer).then_some(Ok(HistoryEntry { transfer, totals }))
            })
        });
        let settled = (first <= last).then(|| {
            let keys = entry::history_keys(account, first, last);
            let prefix = entry::history_prefix(account);
            let scan = self.store.scan_appended(keys, direction, &prefix);
            decoded(scan, entry::decode_history)
        });
        let settled = settled.into_iter().flatten();
        newest_first.chain(settled).chain(oldest_first)
    }

    /// An account's totals at a time in the past, or `None` if it wasn't open yet.
    pub fn totals_at(&self, id: AccountId, at: u64) -> Result<Option<Totals>, StorageError> {
        if self.account(id).is_none_or(|a| a.opened_at > at) {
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

    /// Whether rows can still be read as they were at a time.
    pub fn has_rows_at(&self, at: u64) -> bool {
        self.old_rows.reach_back_to(at)
    }

    /// A row as it was at a time. The state must still [have](Self::has_rows_at) that.
    pub fn row_at(&self, key: &RowKey, at: u64) -> Result<Option<Row>, StorageError> {
        let now = self.row(key)?.filter(|row| row.posted_at <= at);
        Ok(now.or_else(|| self.old_rows.row_at(key, at).cloned()))
    }

    /// The rows of a table with their keys, in the order of these.
    pub fn rows(
        &self,
        table: u32,
        range: &RowRange,
        direction: Direction,
    ) -> Result<impl Iterator<Item = Stored<KeyAndRow>>, StorageError> {
        let keys = entry::row_keys(table, range);
        let scan = self.store.scan_in(keys, direction)?;
        Ok(decoded(scan, |key, value| {
            Some((entry::decode_row_key(key)?.into(), to_row(value)?))
        }))
    }

    /// The same for the rows that were there at a time. The state must still
    /// [have](Self::has_rows_at) that.
    ///
    /// A key without a row at that time can give `None`. So a read can stop at any key and go on
    /// [beyond](RowRange::beyond) it later, also if rows have changed in between.
    pub fn rows_at(
        &self,
        table: u32,
        at: u64,
        range: &RowRange,
        direction: Direction,
    ) -> Result<impl Iterator<Item = Stored<KeyAndPastRow>>, StorageError> {
        let mut now = self.rows(table, range, direction)?.peekable();
        // This goes from key to key, however many old rows each has. All of them count for the pace of
        // a read, because there can be many that changed before `at` and don't matter to it.
        let mut rest = Some(range.clone());
        let replaced = std::iter::from_fn(move || {
            let range = rest.take()?;
            let key = self.old_rows.next_key(table, &range, direction)?;
            rest = Some(range.beyond(&key.key, direction));
            Some(key)
        });
        let mut replaced = replaced.peekable();
        Ok(std::iter::from_fn(move || {
            let order = match (now.peek(), replaced.peek()) {
                (None, None) => return None,
                (Some(Err(_)), _) | (_, None) => Ordering::Less,
                (None, _) => Ordering::Greater,
                (Some(Ok((a, _))), Some(b)) => match direction {
                    Direction::Ascending => a.cmp(&b.key),
                    Direction::Descending => b.key.cmp(a),
                },
            };
            let old = (order != Ordering::Less).then(|| replaced.next()).flatten();
            let new = (order != Ordering::Greater).then(|| now.next()).flatten();
            Some(match (new, old) {
                (Some(Err(e)), _) => Err(e),
                // Nothing that was replaced can be from the same time.
                (Some(Ok((key, row))), _) if row.posted_at <= at => Ok((key, Some(row))),
                (_, Some(key)) => {
                    let row = self.old_rows.row_at(&key, at).cloned();
                    Ok((key.key, row))
                }
                (Some(Ok((key, _))), None) => Ok((key, None)),
                (None, None) => unreachable!("one of them has the next key"),
            })
        }))
    }

    /// Whether the rows that this part makes may have been there before and be deleted by now, all
    /// after a time.
    pub fn may_be_deleted_since(&self, part: &[(usize, Write)], at: u64) -> bool {
        part.iter().any(|(_, write)| match write {
            Write::InsertRow { key, .. }
            | Write::ChangeRow {
                key,
                expected: None,
                ..
            } => self.old_rows.may_be_deleted_since(key, at),
            _ => false,
        })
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
            if let Some(value) = scan.value()
                && entry::decode_account(scan.key(), value).is_none()
            {
                entries.push((scan.key().to_vec(), value.to_vec()));
            }
        }
        let accounts: BTreeMap<_, _> = self.accounts().map(|a| (a.account.id, *a)).collect();
        let held_keys: BTreeMap<_, _> = self.held_keys.clone().into_iter().collect();
        let held = (held_keys, self.unsettled.clone());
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
            let holder = self.holder(&write.key());
            // A hold on a row can be about to change or delete the one that is there.
            if let (Key::Row(_), Some(attempt)) = (write.key(), holder) {
                return Ok(Err(Problem::HeldBy(attempt)));
            }
            match self.existing(index, write)? {
                Ok(None) => {}
                Ok(Some(posted_at)) => {
                    checked.duplicates.push(Duplicate { index, posted_at });
                    continue;
                }
                Err(reject) => return Ok(Err(Problem::Rejected(index, reject))),
            }
            if let Some(attempt) = holder {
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
                Write::InsertRow { .. } | Write::ChangeRow { .. } | Write::CreateTable { .. } => {}
            }
        }
        Ok(Ok(checked))
    }

    /// The [ledgers](Checked::ledgers) of a part that is held already.
    pub fn ledgers(&self, held: &[(usize, Write)]) -> Vec<(usize, LedgerCode)> {
        let opened = held.iter().filter_map(|(_, w)| match w {
            Write::OpenAccount(account) => Some((account.id, account.ledger)),
            _ => None,
        });
        let opened: HashMap<AccountId, LedgerCode> = opened.collect();
        let ledger = |id: AccountId| match self.account(id) {
            Some(a) => a.account.ledger,
            None => opened[&id],
        };
        let transfers = held.iter().filter_map(|(index, w)| match w {
            Write::Transfer(t) => Some((*index, t)),
            _ => None,
        });
        let one_side = transfers.filter_map(|(index, t)| {
            match (self.is_here(t.debit), self.is_here(t.credit)) {
                (true, false) => Some((index, ledger(t.debit))),
                (false, true) => Some((index, ledger(t.credit))),
                _ => None,
            }
        });
        one_side.collect()
    }

    /// When the same write was made before, or an error if it can't be made any more. `index` is its
    /// place in the transaction.
    fn existing(
        &self,
        index: usize,
        write: &Write,
    ) -> Result<Result<Option<u64>, Reject>, StorageError> {
        Ok(match write {
            Write::OpenAccount(account) => match self.account(account.id) {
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
            Write::ChangeRow { key, expected, .. } => {
                match (self.row(key)?.map(|r| r.posted_at), expected) {
                    (found, expected) if found == *expected => Ok(None),
                    (_, None) => Err(Reject::AlreadyExists(index)),
                    (_, Some(_)) => Err(Reject::RowChanged(index)),
                }
            }
            Write::CreateTable { name, .. } => {
                let table = self.tables.iter().find(|t| t.name == *name);
                Ok(table.map(|t| t.posted_at))
            }
        })
    }

    /// Makes one logged change. An error means the log contradicts itself.
    pub fn apply(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError> {
        self.change(lsn, entry).map_err(|e| match e {
            Wrong::Log(detail) => StorageError::Corrupt(detail),
            Wrong::Store(e) => e,
        })
    }

    fn change(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), Wrong> {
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
                    is_logged: true,
                };
                Ok(self.add_hold(self.own(lsn), hold)?)
            }
            Record::Held {
                attempt,
                prepared_at,
                writes,
            } => {
                if attempt.coordinator == self.shard {
                    return Err(format!("{attempt:?} has the wrong coordinator").into());
                }
                let hold = Hold {
                    participants: Vec::new(),
                    prepared_at: *prepared_at,
                    held_at: entry.at,
                    writes: writes.clone(),
                    is_logged: true,
                };
                Ok(self.add_hold(*attempt, hold)?)
            }
            Record::Committed { hold } => {
                let ended = self.end_hold(self.own(*hold))?;
                let key = entry::decision_key(*hold);
                self.store.put(&key, &entry.at.to_le_bytes());
                self.write_all(&ended.writes, entry.at, self.shard)?;
                self.settle(&ended.writes);
                Ok(())
            }
            Record::Aborted { hold } => {
                let ended = self.end_hold(self.own(*hold))?;
                self.settle(&ended.writes);
                Ok(())
            }
            Record::Posted { attempt, posted_at } => {
                let ended = self.end_hold(*attempt)?;
                self.write_all(&ended.writes, *posted_at, attempt.coordinator)?;
                self.settle(&ended.writes);
                Ok(())
            }
            Record::Released { attempt } => {
                let ended = self.end_hold(*attempt)?;
                self.settle(&ended.writes);
                Ok(())
            }
            Record::Ceiling { until } => {
                self.ceiling = self.ceiling.max(*until);
                Ok(())
            }
            Record::Decided { attempt, writes } => {
                // After a restart, the hold is gone.
                if self.holds.contains_key(&self.own(*attempt)) {
                    self.end_hold(self.own(*attempt))?;
                }
                let key = entry::decision_key(*attempt);
                if self.store.put(&key, &entry.at.to_le_bytes()) {
                    return Err(format!("attempt {attempt} was decided twice").into());
                }
                // This is later than everything here, so it goes to the end of each history even if
                // that still waits for holds of other shards.
                self.write_all(writes, entry.at, self.shard)
            }
            Record::Attempts { until } => {
                self.attempts = self.attempts.max(*until);
                Ok(())
            }
            Record::Leader => Ok(()),
        }
    }

    fn write_all(&mut self, writes: &[Write], at: u64, coordinator: ShardId) -> Result<(), Wrong> {
        for (index, write) in writes.iter().enumerate() {
            if !write.shards(self.shard_count).any(|s| s == self.shard) {
                return Err(format!("{:?} belongs to another shard", write.key()).into());
            }
            let replaced = match write {
                Write::OpenAccount(account) => {
                    let new = Known {
                        now: new_account(*account, at),
                        last_posted: at,
                    };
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
                            self.add_history(id, place, new);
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
                Write::ChangeRow {
                    key,
                    expected,
                    value,
                } => {
                    let found = self.row(key)?;
                    if found.as_ref().map(|r| r.posted_at) != *expected {
                        let message = format!("{key:?} is not what a change of it expects");
                        return Err(message.into());
                    }
                    match value {
                        Some(value) => {
                            let value = entry::encode_row(at, value);
                            self.store.put(&entry::row_key(key), &value);
                        }
                        None if found.is_some() => self.store.delete(&entry::row_key(key)),
                        None => {}
                    }
                    if let Some(row) = found {
                        self.old_rows.add(key, row, at, value.is_none());
                    }
                    false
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
                return Err(format!("{:?} was written twice", write.key()).into());
            }
        }
        Ok(())
    }

    /// Adds a transfer that the account's totals already include.
    fn add_history(&mut self, account: AccountId, place: Place, transfer: PostedTransfer) {
        let known = self.accounts.get_mut(&account).expect("it just changed");
        known.last_posted = known.last_posted.max(transfer.posted_at);
        let totals = posted(&known.now);
        if let Some(unsettled) = self.unsettled.get_mut(&account) {
            return add_recent(unsettled, account, place, transfer);
        }
        let value = entry::encode_history(account, &HistoryEntry { transfer, totals });
        self.store.put(&entry::history_key(account, place), &value);
    }

    /// Moves history to the store that nothing can come before any more, after a hold with these
    /// writes has ended.
    fn settle(&mut self, writes: &[Write]) {
        for account in self.accounts_of(writes) {
            let btree_map::Entry::Occupied(mut found) = self.unsettled.entry(account) else {
                continue; // It is in several of the writes.
            };
            let unsettled = found.get_mut();
            let oldest_hold = unsettled.holds.first().map_or(u64::MAX, |(at, _)| *at);
            while let Some(first) = unsettled.recent.first_entry()
                && first.key().posted_at <= oldest_hold
            {
                let (place, transfer) = first.remove_entry();
                *totals_of(&mut unsettled.totals, account, &transfer) -= transfer.transfer.amount;
                let totals = before(&self.accounts[&account].now, &unsettled.totals);
                let value = entry::encode_history(account, &HistoryEntry { transfer, totals });
                self.store.put(&entry::history_key(account, place), &value);
            }
            if unsettled.holds.is_empty() {
                found.remove();
            }
        }
    }

    /// The accounts on this shard that the transfers among these writes change. Can have repeats.
    fn accounts_of(&self, writes: &[Write]) -> Vec<AccountId> {
        let transfers = writes.iter().filter_map(|w| match w {
            Write::Transfer(t) => Some([t.debit, t.credit]),
            _ => None,
        });
        transfers.flatten().filter(|id| self.is_here(*id)).collect()
    }

    fn add_hold(&mut self, attempt: Attempt, hold: Hold) -> Result<(), String> {
        let writes = &hold.writes;
        for write in writes {
            if self.held_keys.insert(write.key(), attempt).is_some() {
                return Err(format!("{:?} was held twice", write.key()));
            }
        }
        self.change_held(writes, |pending, amount| pending.checked_add(amount))?;
        // If only this shard's memory has the hold, its decision will be the newest entry of the log, and
        // so later than all history until then. Nothing has to wait for it.
        let logged = hold.is_logged.then(|| self.accounts_of(writes));
        for account in logged.into_iter().flatten() {
            let unsettled = self.unsettled.entry(account).or_default();
            unsettled.holds.insert((hold.held_at, attempt));
        }
        match self.holds.insert(attempt, hold) {
            None => Ok(()),
            Some(_) => Err(format!("{attempt:?} was held twice")),
        }
    }

    /// The caller must [settle](Self::settle) its accounts, once its transfers are in their history.
    fn end_hold(&mut self, attempt: Attempt) -> Result<Hold, String> {
        let hold = self
            .holds
            .remove(&attempt)
            .ok_or_else(|| format!("there is no open hold for {attempt:?}"))?;
        for account in self.accounts_of(&hold.writes) {
            if let Some(unsettled) = self.unsettled.get_mut(&account) {
                unsettled.holds.remove(&(hold.held_at, attempt));
            }
        }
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
            .map(|a| &mut a.now)
            .ok_or_else(|| format!("account {id} was never opened"))?;
        self.changed.insert(id);
        let (posted, pending) = totals_mut(a, side);
        change(posted, pending)
            .and_then(|()| posted.checked_add(*pending))
            .map(drop)
            .ok_or_else(|| format!("the balance of account {id} is out of range"))
    }
}

/// Why a logged change can't be made.
enum Wrong {
    /// The log contradicts itself.
    Log(String),
    Store(StorageError),
}

impl From<String> for Wrong {
    fn from(detail: String) -> Self {
        Self::Log(detail)
    }
}

impl From<StorageError> for Wrong {
    fn from(e: StorageError) -> Self {
        Self::Store(e)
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
            | Record::Held { writes, .. }
            | Record::Decided { writes, .. } => &writes[..],
            _ => &[],
        };
        for write in writes {
            if !matches!(self.existing(0, write)?, Ok(None)) {
                let problem = match write {
                    Write::ChangeRow { .. } => "is not what a change of it expects",
                    _ => "was written twice",
                };
                let message = format!("{:?} {problem}", write.key());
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

/// The first key that comes after `key`.
fn just_after(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0);
    key
}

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

fn add_recent(
    unsettled: &mut Unsettled,
    account: AccountId,
    place: Place,
    transfer: PostedTransfer,
) {
    *totals_of(&mut unsettled.totals, account, &transfer) += transfer.transfer.amount;
    unsettled.recent.insert(place, transfer);
}

fn posted(a: &AccountBalance) -> Totals {
    Totals {
        debits_posted: a.debits_posted,
        credits_posted: a.credits_posted,
    }
}

/// What an account had before its last transfers, which add up to `last`.
fn before(a: &AccountBalance, last: &Totals) -> Totals {
    Totals {
        debits_posted: a.debits_posted - last.debits_posted,
        credits_posted: a.credits_posted - last.credits_posted,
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
                let a = self.state.account(id);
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
                number: lsn,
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
        let decided = |attempt, writes: &[Write]| Record::Decided {
            attempt,
            writes: writes.to_vec(),
        };
        let change = |expected, value: Option<Arc<[u8]>>| Write::ChangeRow {
            key: RowKey {
                table: 0,
                place: 0,
                key: [1].into(),
            },
            expected,
            value,
        };
        let row = || Some([1].into());
        let bad: [(&str, Vec<Record>); 19] = [
            ("decided twice", vec![decided(1, &[]), decided(1, &[])]),
            (
                "written twice",
                vec![applied(&[transfer(1, 1)]), decided(1, &[transfer(1, 1)])],
            ),
            ("expects", vec![applied(&[change(Some(1), row())])]),
            ("expects", vec![applied(&[change(Some(1), None)])]),
            (
                "expects",
                vec![
                    applied(&[change(None, row())]),
                    applied(&[change(None, row())]),
                ],
            ),
            // It was made at 2 and deleted at 3.
            (
                "expects",
                vec![
                    applied(&[change(None, row())]),
                    applied(&[change(Some(2), None)]),
                    applied(&[change(Some(2), row())]),
                ],
            ),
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
                        number: 9,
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

    /// A shard that has stopped can leave a hold open for a long time.
    #[test]
    fn a_hold_delays_the_history_of_its_own_accounts_only() {
        let identity = LogIdentity {
            database: 1,
            shard: ShardId(0),
            shard_count: 1,
        };
        let directory = Box::new(MemDirectory::default());
        let (mut state, _) = State::open(directory, &identity, 1 << 20).unwrap();
        let accounts = (0..4).map(|id| {
            Write::OpenAccount(Account {
                id: AccountId(id),
                ledger: LedgerCode(1),
                limit: BalanceLimit::None,
            })
        });
        let transfer = |id, debit, credit| {
            Write::Transfer(Transfer {
                id: TransferId(id),
                debit: AccountId(debit),
                credit: AccountId(credit),
                amount: id,
            })
        };
        let applied = |writes| Record::Applied { writes };
        let records = [
            applied(accounts.collect()),
            applied(vec![transfer(10, 1, 2)]),
            Record::Prepared {
                participants: Vec::new(),
                writes: vec![transfer(100, 0, 1)],
            },
            applied(vec![transfer(1_000, 1, 2)]),
            applied(vec![transfer(10_000, 2, 1)]),
            Record::Committed { hold: 3 },
        ];
        for (record, lsn) in records.into_iter().zip(1..) {
            if lsn == 6 {
                let waiting = state.unsettled.iter().map(|(id, u)| (id.0, u.recent.len()));
                assert_eq!(waiting.collect::<Vec<_>>(), [(0, 0), (1, 2)]);
            }
            state.apply(lsn, &Entry { at: lsn, record }).unwrap();
            if lsn < 5 {
                continue;
            }
            // The same before and after the hold has ended.
            let read = |first, last, direction| -> Vec<_> {
                let history = state.history(AccountId(1), first, last, direction);
                let entries = history.map(Result::unwrap);
                let entries = entries.filter(|e| e.transfer.posted_at < 6);
                entries
                    .map(|e| (e.totals.debits_posted, e.totals.credits_posted))
                    .collect()
            };
            let mut all = vec![(10, 0), (1_010, 0), (1_010, 10_000)];
            assert_eq!(read(0, u64::MAX, Direction::Ascending), all);
            assert_eq!(read(4, 4, Direction::Ascending), all[1..2]);
            assert_eq!(read(4, 4, Direction::Descending), all[1..2]);
            all.reverse();
            assert_eq!(read(0, u64::MAX, Direction::Descending), all);
        }
        assert!(state.unsettled.is_empty());
        let end = state.totals_at(AccountId(1), 6).unwrap().unwrap();
        assert_eq!((end.debits_posted, end.credits_posted), (1_010, 10_100));
    }
}
