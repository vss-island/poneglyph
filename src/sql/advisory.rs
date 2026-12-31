//! Locks on numbers, whose meaning only the clients know: `pg_advisory_lock` and the like.
//!
//! They are in the memory of the server. So they end with it, like those of Postgres.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::task::block_in_place;

use super::error::{SqlError, code};
use super::sequence::Numbers;
use super::{Database, interrupt};

/// How often to look whether a statement that waits has to end.
const STEP: Duration = Duration::from_millis(50);
/// Each client that waits has a thread of its own, and those are limited.
const MAX_WAITING: usize = 256;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One number, or two smaller ones. These are never the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    One(i64),
    Two(i64, i64),
}

/// What a client has or wants. Any number of clients can have the same lock if all of them share it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

impl Owner {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

#[derive(Default)]
pub(crate) struct Advisory {
    state: Mutex<State>,
    released: Condvar,
}

#[derive(Default)]
struct State {
    /// Every lock as often as its owner has taken it.
    held: HashMap<Key, Vec<(Owner, Lock)>>,
    /// Those who wait, in the order in which they came.
    waiting: Vec<(Owner, Lock)>,
}

impl State {
    /// Whom somebody has to wait for: who has the lock, and who came earlier. Whoever has it in some way need not mind the
    /// others who wait, because they may wait for that.
    fn blockers(&self, owner: Owner, lock: Lock) -> impl Iterator<Item = Owner> {
        let held = self.held.get(&lock.key).map_or(&[][..], |all| all);
        let has_it = held.iter().any(|(other, _)| *other == owner);
        let earlier = self
            .waiting
            .iter()
            .take_while(move |(other, _)| *other != owner);
        let earlier = earlier.filter(move |_| !has_it);
        let is_blocker =
            move |(other, own): &&(Owner, Lock)| *other != owner && own.conflicts(lock);
        held.iter()
            .chain(earlier)
            .filter(is_blocker)
            .map(|(other, _)| *other)
    }

    fn take(&mut self, owner: Owner, lock: Lock) {
        self.held.entry(lock.key).or_default().push((owner, lock));
    }

    /// Whether `owner` waits for somebody who waits for `owner`.
    fn is_deadlock(&self, owner: Owner) -> bool {
        let mut seen = vec![owner];
        let mut next = 0;
        while let Some(waiting) = seen.get(next).copied() {
            next += 1;
            let wanted = self.waiting.iter().find(|(other, _)| *other == waiting);
            for blocker in wanted
                .into_iter()
                .flat_map(|(_, lock)| self.blockers(waiting, *lock))
            {
                if blocker == owner {
                    return true;
                }
                if !seen.contains(&blocker) {
                    seen.push(blocker);
                }
            }
        }
        false
    }
}

impl Advisory {
    /// Takes the lock if nobody is in the way.
    fn try_take(&self, owner: Owner, wanted: Lock) -> bool {
        let mut state = lock(&self.state);
        let is_free = state.blockers(owner, wanted).next().is_none();
        if is_free {
            state.take(owner, wanted);
        }
        is_free
    }

    /// Waits for the lock, but not longer than this. The thread must have nothing else to do.
    fn take(&self, owner: Owner, wanted: Lock, limit: Option<Duration>) -> Result<(), SqlError> {
        let end = limit.map(|limit| Instant::now() + limit);
        let mut state = lock(&self.state);
        if state.waiting.len() >= MAX_WAITING {
            let message = "too many clients wait for advisory locks";
            return Err(SqlError::new("53300", message));
        }
        state.waiting.push((owner, wanted));
        let result = loop {
            if state.blockers(owner, wanted).next().is_none() {
                state.take(owner, wanted);
                break Ok(());
            }
            // Whoever makes the circle complete is the last one to begin to wait.
            if state.is_deadlock(owner) {
                break Err(SqlError::new(code::DEADLOCK, "deadlock detected"));
            }
            if end.is_some_and(|end| Instant::now() >= end) {
                let message = "canceling statement due to lock timeout";
                break Err(SqlError::new(code::LOCK_NOT_AVAILABLE, message));
            }
            let left = end.map_or(STEP, |end| end.saturating_duration_since(Instant::now()));
            let waited = self.released.wait_timeout(state, STEP.min(left));
            state = waited.unwrap_or_else(PoisonError::into_inner).0;
            if let Err(e) = interrupt::check() {
                break Err(e);
            }
        };
        state.waiting.retain(|(other, _)| *other != owner);
        // Others may have waited only because this one came first.
        self.released.notify_all();
        result
    }

    /// Returns `false` if the owner doesn't have it.
    fn release(&self, owner: Owner, given: Lock) -> bool {
        let mut state = lock(&self.state);
        let Some(held) = state.held.get_mut(&given.key) else {
            return false;
        };
        let Some(index) = held.iter().rposition(|own| *own == (owner, given)) else {
            return false;
        };
        held.remove(index);
        if held.is_empty() {
            state.held.remove(&given.key);
        }
        self.released.notify_all();
        true
    }
}

/// The locks that a connection has.
#[derive(Default)]
pub(crate) struct Own {
    /// Until it gives them back or ends.
    of_session: Vec<Lock>,
    of_transaction: Vec<Lock>,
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

/// How many locks the session and the transaction have.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Counts {
    pub of_session: usize,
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
            let index = own.of_session.iter().rposition(|own| *own == wanted);
            let Some(index) = index else {
                return Ok(false);
            };
            own.of_session.remove(index);
            return Ok(all.release(self.owner, wanted));
        }
        if !all.try_take(self.owner, wanted) {
            if function.call == LockCall::Try {
                return Ok(false);
            }
            // Other clients share this thread, and one of them can have the lock.
            block_in_place(|| all.take(self.owner, wanted, limit))?;
        }
        let mut own = lock(&self.own);
        match function.is_of_transaction {
            true => own.of_transaction.push(wanted),
            false => own.of_session.push(wanted),
        }
        Ok(true)
    }

    pub fn counts(&self) -> Counts {
        let own = lock(&self.own);
        Counts {
            of_session: own.of_session.len(),
            of_transaction: own.of_transaction.len(),
        }
    }

    /// Gives back all but the first ones, for example because a statement runs again.
    pub fn go_back(&self, to: Counts) {
        self.keep_of_transaction(to.of_transaction);
        self.keep_of_session(to.of_session);
    }

    /// Gives back the locks of the transaction, except for the first ones.
    pub fn keep_of_transaction(&self, count: usize) {
        self.keep(&mut lock(&self.own).of_transaction, count);
    }

    /// The same for those of the session.
    pub fn keep_of_session(&self, count: usize) {
        self.keep(&mut lock(&self.own).of_session, count);
    }

    fn keep(&self, own: &mut Vec<Lock>, count: usize) {
        for lock in own.drain(count.min(own.len())..) {
            self.db.advisory.release(self.owner, lock);
        }
    }
}

/// Gives back all locks when the session has ended.
pub(crate) struct OfSession(pub Arc<Numbers>);

impl Drop for OfSession {
    fn drop(&mut self) {
        self.0.locks.go_back(Counts::default());
    }
}

/// Gives back the locks of a transaction when that has ended in any way.
pub(crate) struct OfTransaction(pub Arc<Numbers>);

impl Drop for OfTransaction {
    fn drop(&mut self) {
        self.0.locks.keep_of_transaction(0);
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
        assert!(all.try_take(a, shared));
        assert!(all.try_take(b, shared));
        assert!(!all.try_take(c, ONE));
        std::thread::scope(|scope| {
            let waits = scope.spawn(|| all.take(c, ONE, None));
            while lock(&all.state).waiting.is_empty() {
                std::thread::yield_now();
            }
            // Somebody new must not overtake the one who waits, but who has the lock already can share it again.
            assert!(!all.try_take(Owner::new(), shared));
            assert!(all.try_take(a, shared));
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
        assert!(all.try_take(a, ONE) && all.try_take(b, two));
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
}
