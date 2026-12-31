//! Locks on numbers, whose meaning only the clients know: `pg_advisory_lock` and the like.
//!
//! They are in the memory of the server. So they end with it, like those of Postgres.
//!
//! Transactions also note here which rows they have changed or read with `FOR UPDATE`. That keeps nobody from changing
//! them, because the commit finds out about it. It is only for those who ask with `SKIP LOCKED` or `NOWAIT`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::task::block_in_place;

use super::error::{SqlError, code};
use super::sequence::Numbers;
use super::{Database, interrupt};
use crate::numbers::TableNumber;
use crate::types::RowKey;

/// How often to look whether a statement that waits has to end.
const STEP: Duration = Duration::from_millis(50);
/// Each client that waits has a thread of its own, and those are limited.
const MAX_WAITING: usize = 256;
/// How many rows it remembers that somebody has given back.
const MAX_RELEASED: usize = 4_096;
/// How many rows a transaction notes when it changes them. If it is more, the others find out at their commit.
const MAX_CHANGED: usize = 10_000;
/// How many locks all clients can have together, and how many of its session a statement can take.
const MAX_LOCKS: usize = 100_000;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One number, or two smaller ones. These are never the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    One(i64),
    Two(i64, i64),
    /// A row of a table, by two hashes of its key.
    Row(TableNumber, u64, u64),
}

impl Key {
    pub fn of_row(key: &RowKey) -> Self {
        let hash = |first: u8| {
            let mut hasher = DefaultHasher::new();
            first.hash(&mut hasher);
            key.hash(&mut hasher);
            hasher.finish()
        };
        Self::Row(key.table, hash(0), hash(1))
    }
}

/// What came of [`Locks::note_row`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Noted {
    Now,
    /// The transaction had it already.
    Before,
    /// Somebody else has it.
    Taken,
}

/// What a client has or wants. Any number of clients can have the same lock if all of them share it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Lock {
    pub key: Key,
    pub is_shared: bool,
}

impl Lock {
    fn conflicts(self, other: Self) -> bool {
        self.key == other.key && !(self.is_shared && other.is_shared)
    }
}

/// The number of a connection, which no other one ever gets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Owner(u64);

/// Somebody who has a lock or waits for it.
pub(crate) struct Seen {
    pub owner: Owner,
    pub lock: Lock,
    pub has_it: bool,
}

impl Owner {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

#[derive(Default)]
pub(crate) struct Advisory {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    held: HashMap<Key, Vec<Held>>,
    /// How many of them aren't about rows.
    count: usize,
    /// Those who wait, in the order in which they came.
    waiting: Vec<Waiting>,
    /// How many rows of each table somebody has.
    rows: HashMap<TableNumber, usize>,
    /// The last rows that somebody gave back, and how many there were before these.
    released_rows: VecDeque<Key>,
    forgotten: u64,
}

struct Held {
    owner: Owner,
    lock: Lock,
    /// How often its owner has taken it.
    times: usize,
}

struct Waiting {
    owner: Owner,
    lock: Lock,
    /// Wakes only this one.
    free: Arc<Condvar>,
}

impl State {
    /// Somebody has given back all that they had of this.
    fn forget(&mut self, key: Key) {
        self.held.remove(&key);
        let Key::Row(table, ..) = key else {
            return;
        };
        if let Some(count) = self.rows.get_mut(&table) {
            *count -= 1;
            if *count == 0 {
                self.rows.remove(&table);
            }
        }
    }

    /// Whom somebody has to wait for: who has the lock, and who came earlier. Whoever has it in some way need not mind the
    /// others who wait, because they may wait for that.
    fn blockers(&self, owner: Owner, lock: Lock) -> impl Iterator<Item = Owner> {
        let held = self.held.get(&lock.key).map_or(&[][..], |all| all);
        let has_it = held.iter().any(|held| held.owner == owner);
        let earlier = self
            .waiting
            .iter()
            .take_while(move |other| !has_it && other.owner != owner)
            .map(|other| (other.owner, other.lock));
        held.iter()
            .map(|held| (held.owner, held.lock))
            .chain(earlier)
            .filter(move |(other, own)| *other != owner && own.conflicts(lock))
            .map(|(other, _)| other)
    }

    fn is_free(&self, owner: Owner, lock: Lock) -> bool {
        self.blockers(owner, lock).next().is_none()
    }

    /// Can only fail for an advisory lock.
    fn take(&mut self, owner: Owner, lock: Lock) -> Result<(), SqlError> {
        let all = self.held.entry(lock.key).or_default();
        if let Some(held) = all.iter_mut().find(|h| h.owner == owner && h.lock == lock) {
            held.times += 1;
            return Ok(());
        }
        match lock.key {
            Key::Row(table, ..) if all.is_empty() => *self.rows.entry(table).or_default() += 1,
            Key::Row(..) => {}
            _ if self.count < MAX_LOCKS => self.count += 1,
            _ => {
                if all.is_empty() {
                    self.held.remove(&lock.key);
                }
                return Err(too_many());
            }
        }
        all.push(Held {
            owner,
            lock,
            times: 1,
        });
        Ok(())
    }

    /// Wakes those who wait for this and can have it now.
    fn wake(&self, key: Key) {
        for waiting in self.waiting.iter().filter(|w| w.lock.key == key) {
            if self.is_free(waiting.owner, waiting.lock) {
                waiting.free.notify_one();
            }
        }
    }

    /// Whether `owner` waits for somebody who waits for `owner`.
    fn is_deadlock(&self, owner: Owner) -> bool {
        let wanted: HashMap<_, _> = self.waiting.iter().map(|w| (w.owner, w.lock)).collect();
        let mut seen = HashSet::from([owner]);
        let mut next = vec![owner];
        while let Some(waiting) = next.pop() {
            let Some(lock) = wanted.get(&waiting) else {
                continue;
            };
            for blocker in self.blockers(waiting, *lock) {
                if blocker == owner {
                    return true;
                }
                if seen.insert(blocker) {
                    next.push(blocker);
                }
            }
        }
        false
    }
}

fn too_many() -> SqlError {
    let message = format!("there can't be more than {MAX_LOCKS} advisory locks");
    SqlError::new(code::OUT_OF_MEMORY, message)
}

impl Advisory {
    /// Takes the lock if nobody is in the way.
    fn try_take(&self, owner: Owner, wanted: Lock) -> Result<bool, SqlError> {
        let mut state = lock(&self.state);
        let is_free = state.is_free(owner, wanted);
        if is_free {
            state.take(owner, wanted)?;
        }
        Ok(is_free)
    }

    /// Waits for the lock, but not longer than this. The thread must have nothing else to do.
    fn take(&self, owner: Owner, wanted: Lock, limit: Option<Duration>) -> Result<(), SqlError> {
        let end = limit.map(|limit| Instant::now() + limit);
        let mut state = lock(&self.state);
        if state.waiting.len() >= MAX_WAITING {
            let message = "too many clients wait for advisory locks";
            return Err(SqlError::new("53300", message));
        }
        let free = Arc::new(Condvar::new());
        state.waiting.push(Waiting {
            owner,
            lock: wanted,
            free: free.clone(),
        });
        // Whoever makes the circle complete is the last one to begin to wait. So it is enough to look once.
        let result = if state.is_deadlock(owner) {
            Err(SqlError::new(code::DEADLOCK, "deadlock detected"))
        } else {
            loop {
                if state.is_free(owner, wanted) {
                    break state.take(owner, wanted);
                }
                if end.is_some_and(|end| Instant::now() >= end) {
                    let message = "canceling statement due to lock timeout";
                    break Err(SqlError::new(code::LOCK_NOT_AVAILABLE, message));
                }
                let left = end.map_or(STEP, |end| end.saturating_duration_since(Instant::now()));
                let waited = free.wait_timeout(state, STEP.min(left));
                state = waited.unwrap_or_else(PoisonError::into_inner).0;
                if let Err(e) = interrupt::check() {
                    break Err(e);
                }
            }
        };
        state.waiting.retain(|other| other.owner != owner);
        // Others may have waited only because this one came first.
        state.wake(wanted.key);
        result
    }

    /// All locks that somebody has or waits for.
    pub fn all(&self) -> Vec<Seen> {
        let state = lock(&self.state);
        let held = state.held.values().flatten();
        // As in Postgres, those of rows aren't shown.
        let held = held.filter(|own| !matches!(own.lock.key, Key::Row(..)));
        let held = held.map(|own| (own.owner, own.lock, true));
        let waiting = state.waiting.iter().map(|own| (own.owner, own.lock, false));
        let all = held.chain(waiting).map(|(owner, lock, has_it)| Seen {
            owner,
            lock,
            has_it,
        });
        all.collect()
    }

    /// How many rows somebody has given back so far.
    pub fn released_rows(&self) -> u64 {
        let state = lock(&self.state);
        state.forgotten + state.released_rows.len() as u64
    }

    /// Whether somebody has given back the row after there were `count` of them, or could have.
    pub fn is_released_since(&self, key: Key, count: u64) -> bool {
        let state = lock(&self.state);
        match count.checked_sub(state.forgotten) {
            Some(first) => state
                .released_rows
                .iter()
                .skip(first as usize)
                .any(|k| *k == key),
            None => true,
        }
    }

    /// How many rows of the table somebody has.
    pub fn rows_of(&self, table: TableNumber) -> usize {
        lock(&self.state).rows.get(&table).copied().unwrap_or(0)
    }

    /// Returns `false` if the owner doesn't have it.
    fn release(&self, owner: Owner, given: Lock) -> bool {
        let mut state = lock(&self.state);
        let Some(all) = state.held.get_mut(&given.key) else {
            return false;
        };
        let index = all.iter().position(|h| h.owner == owner && h.lock == given);
        let Some(index) = index else {
            return false;
        };
        all[index].times -= 1;
        if all[index].times > 0 {
            return true;
        }
        all.swap_remove(index);
        if all.is_empty() {
            state.forget(given.key);
        }
        if let Key::Row(..) = given.key {
            state.released_rows.push_back(given.key);
            if state.released_rows.len() > MAX_RELEASED {
                state.released_rows.pop_front();
                state.forgotten += 1;
            }
            return true;
        }
        state.count -= 1;
        state.wake(given.key);
        true
    }
}

/// The locks that a connection has.
#[derive(Default)]
pub(crate) struct Own {
    /// Until it gives them back or ends, and how often it has taken each before this statement.
    of_session: HashMap<Lock, usize>,
    /// How many locks of the session it has taken or given back. So each time has a number.
    changes: u64,
    /// Those of the session that this statement has taken, in this order. If it runs again, it gives them back first.
    new: Vec<Taken>,
    /// What this statement has given back in this order, and the number of that. Somebody else can have it since.
    given: Vec<(u64, Taken)>,
    /// The same of its earlier tries. To give these back again changes nothing.
    given_before: Vec<Taken>,
    /// In the order in which they were taken, and each only once, because nothing but the end of the transaction or a
    /// savepoint gives them back.
    of_transaction: Vec<Lock>,
    /// The same ones.
    is_of_transaction: HashSet<Lock>,
    /// How many of these stay until the statement ends, also if its transaction ends before that. See
    /// [`Locks::keep_for_statement`].
    of_statement: usize,
}

/// A lock of the session.
#[derive(Clone, Copy, Debug)]
struct Taken {
    lock: Lock,
    /// The number of [`Own::changes`], or 0 if it was before this statement.
    at: u64,
}

impl Own {
    fn next_change(&mut self) -> u64 {
        self.changes += 1;
        self.changes
    }

    /// Returns whether it had the lock, and whether that has to be given back now.
    fn remove(&mut self, lock: Lock) -> (bool, bool) {
        let is_it = |own: &Taken| own.lock == lock;
        let at = self.next_change();
        if let Some(index) = self.given_before.iter().position(is_it) {
            let taken = self.given_before.swap_remove(index);
            self.given.push((at, taken));
            return (true, false);
        }
        if let Some(index) = self.new.iter().rposition(is_it) {
            let taken = self.new.remove(index);
            self.given.push((at, taken));
            return (true, true);
        }
        let Some(times) = self.of_session.get_mut(&lock) else {
            return (false, false);
        };
        *times -= 1;
        if *times == 0 {
            self.of_session.remove(&lock);
        }
        self.given.push((at, Taken { lock, at: 0 }));
        (true, true)
    }
}

/// What a connection does with its locks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum LockCall {
    Take,
    /// The same, but only if nobody has to wait.
    Try,
    Release,
}

/// One of the functions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LockFunction {
    pub call: LockCall,
    is_shared: bool,
    /// Or of the session.
    is_of_transaction: bool,
}

impl LockFunction {
    /// Such as `pg_try_advisory_xact_lock_shared`.
    pub fn named(name: &str) -> Option<Self> {
        let name = name.strip_prefix("pg_")?;
        let (is_try, name) = match name.strip_prefix("try_") {
            Some(name) => (true, name),
            None => (false, name),
        };
        let name = name.strip_prefix("advisory_")?;
        let (is_of_transaction, name) = match name.strip_prefix("xact_") {
            Some(name) => (true, name),
            None => (false, name),
        };
        let (is_shared, name) = match name.strip_suffix("_shared") {
            Some(name) => (true, name),
            None => (false, name),
        };
        let call = match name {
            "lock" if is_try => LockCall::Try,
            "lock" => LockCall::Take,
            "unlock" if !is_try && !is_of_transaction => LockCall::Release,
            _ => return None,
        };
        Some(Self {
            call,
            is_shared,
            is_of_transaction,
        })
    }
}

/// What a statement and its transaction have taken so far.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Mark {
    /// The number of [`Own::changes`].
    changes: u64,
    pub of_transaction: usize,
}

/// A connection, and its locks.
pub(crate) struct Locks {
    db: Arc<Database>,
    owner: Owner,
    own: Mutex<Own>,
}

impl Locks {
    pub fn new(db: Arc<Database>) -> Self {
        Self {
            db,
            owner: Owner::new(),
            own: Mutex::default(),
        }
    }

    /// Returns `false` if it can't have the lock now, or doesn't have the one that it gives back. It doesn't wait longer
    /// than `limit`.
    pub fn call(
        &self,
        function: LockFunction,
        key: Key,
        limit: Option<Duration>,
    ) -> Result<bool, SqlError> {
        if self.db.has_other_nodes() {
            // Two nodes would give the same lock to two clients.
            return Err(SqlError::unsupported("an advisory lock in a cluster"));
        }
        let wanted = Lock {
            key,
            is_shared: function.is_shared,
        };
        let all = &self.db.advisory;
        if function.call == LockCall::Release {
            let mut own = lock(&self.own);
            let (had_it, has_it) = own.remove(wanted);
            if has_it {
                all.release(self.owner, wanted);
            }
            return Ok(had_it);
        }
        {
            let own = lock(&self.own);
            if function.is_of_transaction && own.is_of_transaction.contains(&wanted) {
                return Ok(true);
            }
            if own.new.len() >= MAX_LOCKS {
                return Err(too_many());
            }
        }
        if !all.try_take(self.owner, wanted)? {
            if function.call == LockCall::Try {
                return Ok(false);
            }
            // Other clients share this thread, and one of them can have the lock.
            block_in_place(|| all.take(self.owner, wanted, limit))?;
        }
        let mut own = lock(&self.own);
        if function.is_of_transaction {
            own.of_transaction.push(wanted);
            own.is_of_transaction.insert(wanted);
        } else {
            let at = own.next_change();
            own.new.push(Taken { lock: wanted, at });
        }
        Ok(true)
    }

    /// Notes that the transaction needs a row, unless somebody else does.
    pub fn note_row(&self, key: Key, is_shared: bool) -> Noted {
        self.note(key, is_shared, false)
    }

    /// The same for who takes it anyway. So it stays taken until all of them have ended.
    pub fn note_row_of_several(&self, key: Key, is_shared: bool) {
        self.note(key, is_shared, true);
    }

    fn note(&self, key: Key, is_shared: bool, with_others: bool) -> Noted {
        let wanted = Lock { key, is_shared };
        let mut state = lock(&self.db.advisory.state);
        let held = state.held.get(&key).map_or(&[][..], |held| held);
        let mut had = false;
        for Held { owner, lock, .. } in held {
            if !with_others && *owner != self.owner && lock.conflicts(wanted) {
                return Noted::Taken;
            }
            had |= *owner == self.owner && (is_shared || !lock.is_shared);
        }
        if had {
            return Noted::Before;
        }
        let taken = state.take(self.owner, wanted);
        debug_assert!(taken.is_ok());
        drop(state);
        lock(&self.own).of_transaction.push(wanted);
        Noted::Now
    }

    /// The same for a row that the transaction has changed.
    pub fn note_change(&self, key: &RowKey) {
        if lock(&self.own).of_transaction.len() < MAX_CHANGED {
            self.note_row_of_several(Key::of_row(key), false);
        }
    }

    pub fn owner(&self) -> Owner {
        self.owner
    }

    /// What was taken until now doesn't belong to the next statement.
    pub fn begin_statement(&self) {
        let mut own = lock(&self.own);
        let own = &mut *own;
        for Taken { lock, .. } in own.new.drain(..) {
            *own.of_session.entry(lock).or_default() += 1;
        }
        own.given.clear();
        own.given_before.clear();
        own.of_statement = 0;
    }

    /// The statement has ended. `alone` says that there is no transaction now.
    pub fn end_statement(&self, alone: bool) {
        lock(&self.own).of_statement = 0;
        if alone {
            self.keep_of_transaction(0);
        }
    }

    /// The statement keeps the locks that it has now also if its transaction fails and it tries again with another one,
    /// because it doesn't call the functions again that have taken them.
    pub fn keep_for_statement(&self) {
        let mut own = lock(&self.own);
        own.of_statement = own.of_transaction.len();
    }

    /// Gives back the locks of the transaction, except for those that the statement still needs.
    fn end_transaction(&self) {
        let count = lock(&self.own).of_statement;
        self.keep_of_transaction(count);
    }

    pub fn mark(&self) -> Mark {
        let own = lock(&self.own);
        Mark {
            changes: own.changes,
            of_transaction: own.of_transaction.len(),
        }
    }

    /// The statement runs again from there. So this gives back what it has taken since then, and remembers what it has
    /// given back since then, if it had that before.
    pub fn go_back(&self, to: Mark) {
        self.keep_of_transaction(to.of_transaction);
        let mut own = lock(&self.own);
        let own = &mut *own;
        let was_there = |taken: &Taken| taken.at <= to.changes;
        let first = own.new.partition_point(was_there);
        for taken in own.new.drain(first..) {
            self.db.advisory.release(self.owner, taken.lock);
        }
        let first = own.given.partition_point(|(at, _)| *at <= to.changes);
        let given = own.given.drain(first..).map(|(_, taken)| taken);
        own.given_before.extend(given);
        own.given_before.retain(was_there);
    }

    /// Gives back the locks of the transaction, except for the first ones.
    pub fn keep_of_transaction(&self, count: usize) {
        let mut own = lock(&self.own);
        let own = &mut *own;
        for lock in own
            .of_transaction
            .drain(count.min(own.of_transaction.len())..)
        {
            own.is_of_transaction.remove(&lock);
            self.db.advisory.release(self.owner, lock);
        }
    }

    /// Gives back all of the session, but not those of the transaction.
    pub fn release_session(&self) {
        let mut own = lock(&self.own);
        let own = &mut *own;
        let old = own.of_session.drain();
        let old = old.flat_map(|(lock, times)| std::iter::repeat_n(lock, times));
        for lock in old.chain(own.new.drain(..).map(|taken| taken.lock)) {
            self.db.advisory.release(self.owner, lock);
        }
    }
}

/// Gives back all locks when the session has ended.
pub(crate) struct OfSession(pub Arc<Numbers>);

impl Drop for OfSession {
    fn drop(&mut self) {
        self.0.locks.keep_of_transaction(0);
        self.0.locks.release_session();
    }
}

/// Gives back the locks of a transaction when that has ended in any way.
pub(crate) struct OfTransaction(pub Arc<Numbers>);

impl Drop for OfTransaction {
    fn drop(&mut self) {
        self.0.locks.end_transaction();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE: Lock = Lock {
        key: Key::One(1),
        is_shared: false,
    };

    #[test]
    fn who_came_first_gets_the_lock_first() {
        let all = Advisory::default();
        let [a, b, c] = [(); 3].map(|()| Owner::new());
        let shared = Lock {
            is_shared: true,
            ..ONE
        };
        assert!(all.try_take(a, shared).unwrap());
        assert!(all.try_take(b, shared).unwrap());
        assert!(!all.try_take(c, ONE).unwrap());
        std::thread::scope(|scope| {
            let waits = scope.spawn(|| all.take(c, ONE, None));
            while lock(&all.state).waiting.is_empty() {
                std::thread::yield_now();
            }
            // Somebody new must not overtake the one who waits, but who has the lock already can share it again.
            assert!(!all.try_take(Owner::new(), shared).unwrap());
            assert!(all.try_take(a, shared).unwrap());
            for owner in [a, a, b] {
                assert!(!waits.is_finished());
                assert!(all.release(owner, shared));
            }
            assert!(waits.join().unwrap().is_ok());
        });
        assert!(!all.release(a, shared));
        assert!(!all.release(c, shared));
        assert!(all.release(c, ONE));
        assert!(lock(&all.state).held.is_empty());
    }

    #[test]
    fn two_who_wait_for_each_other_are_noticed() {
        let all = Advisory::default();
        let (a, b) = (Owner::new(), Owner::new());
        let two = Lock {
            key: Key::Two(0, 1),
            is_shared: false,
        };
        assert!(all.try_take(a, ONE).unwrap() && all.try_take(b, two).unwrap());
        std::thread::scope(|scope| {
            let waits = scope.spawn(|| all.take(a, two, None));
            while lock(&all.state).waiting.is_empty() {
                std::thread::yield_now();
            }
            assert_eq!(all.take(b, ONE, None).unwrap_err().code, code::DEADLOCK);
            assert!(all.release(b, two));
            assert!(waits.join().unwrap().is_ok());
        });
    }

    #[test]
    fn there_can_only_be_so_many() {
        let all = Advisory::default();
        let owner = Owner::new();
        let with = |n| Lock {
            key: Key::One(n),
            is_shared: false,
        };
        for n in 0..MAX_LOCKS as i64 {
            assert!(all.try_take(owner, with(n)).unwrap());
        }
        let more = with(-1);
        let error = all.try_take(owner, more).unwrap_err();
        assert_eq!(error.code, code::OUT_OF_MEMORY);
        // The same one again needs no room.
        assert!(all.try_take(owner, with(0)).unwrap());
        assert!(all.release(owner, with(1)) && all.try_take(owner, more).unwrap());
    }
}
