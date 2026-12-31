//! The clients of a server, so that one connection can end what another one does.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use tokio::sync::Notify;

use super::advisory::Owner;
use super::channels::Mailbox;
use super::interrupt::{Interrupt, Reason};
use super::rights::Role;
use super::session::Status;
use crate::actor::now;
use crate::numbers::Time;

/// The clients that have signed in, by the numbers that they know themselves by.
#[derive(Default)]
pub(crate) struct Clients(Mutex<HashMap<i32, Entry>>);

struct Entry {
    /// Whoever wants to cancel a statement without a connection has to know this.
    key: Vec<u8>,
    client: Arc<Client>,
}

/// What a client is doing.
#[derive(Default)]
pub(crate) struct Client {
    /// Once it has signed in.
    number: OnceLock<i32>,
    /// The one that it has signed in as.
    user: OnceLock<Role>,
    /// Where it is, and when it came.
    address: OnceLock<(SocketAddr, Time)>,
    owner: OnceLock<Owner>,
    now: Mutex<Now>,
    is_terminated: AtomicBool,
    terminated: Notify,
    pub mailbox: Mailbox,
}

#[derive(Default)]
struct Now {
    /// Whether the server is working on what the client has sent.
    is_busy: bool,
    /// Whether that, or everything, has to end.
    reason: Option<Reason>,
    /// The last one, which can have ended.
    statement: Option<Interrupt>,
    /// The beginning of the text of the last one.
    query: String,
    query_at: Option<Time>,
    /// Since when the client can send the next one.
    idle_at: Option<Time>,
    /// When its transaction began, if it is in one.
    transaction_at: Option<Time>,
    /// Whether that has failed.
    has_failed: bool,
    /// What it says that it is.
    application: String,
}

/// More bytes of a statement than this aren't kept.
const MAX_QUERY: usize = 1024;

/// What `pg_stat_activity` says about a client.
pub(crate) struct Activity {
    pub number: i32,
    pub user: Option<Role>,
    pub address: Option<SocketAddr>,
    pub began_at: Option<Time>,
    pub state: &'static str,
    pub query: String,
    pub query_at: Option<Time>,
    pub changed_at: Option<Time>,
    pub transaction_at: Option<Time>,
    pub application: String,
    /// Whose advisory locks are its own.
    pub owner: Option<Owner>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Clients {
    /// What all of them do, by their numbers.
    pub fn activities(&self) -> Vec<Activity> {
        let clients: Vec<_> = lock(&self.0).values().map(|e| e.client.clone()).collect();
        let mut all: Vec<_> = clients.iter().filter_map(|c| c.activity()).collect();
        all.sort_by_key(|activity| activity.number);
        all
    }

    pub fn enter(&self, number: i32, key: Vec<u8>, user: Role, client: Arc<Client>) {
        let _ = client.number.set(number);
        let _ = client.user.set(user);
        lock(&self.0).insert(number, Entry { key, client });
    }

    pub fn leave(&self, client: &Client) {
        if let Some(number) = client.number.get() {
            lock(&self.0).remove(number);
        }
    }

    /// Cancels what a client is doing for somebody who knows its key.
    pub fn cancel(&self, number: i32, key: &[u8]) {
        let client = lock(&self.0)
            .get(&number)
            .filter(|entry| entry.key == key)
            .map(|entry| entry.client.clone());
        if let Some(client) = client {
            client.interrupt(Reason::Canceled);
        }
    }

    /// The user of a client.
    pub fn user_of(&self, number: i64) -> Option<Role> {
        let clients = lock(&self.0);
        let client = &clients.get(&i32::try_from(number).ok()?)?.client;
        client.user.get().copied()
    }

    /// Does the same for another client. Returns whether there is one with this number.
    pub fn interrupt(&self, number: i64, reason: Reason) -> bool {
        let client = i32::try_from(number).ok();
        let client = client.and_then(|n| Some(lock(&self.0).get(&n)?.client.clone()));
        client.map(|client| client.interrupt(reason)).is_some()
    }
}

impl Client {
    /// The client has sent something.
    pub fn begin(&self) {
        lock(&self.now).is_busy = true;
    }

    /// What the server calls it, or 0 without a server.
    pub fn number(&self) -> i32 {
        self.number.get().copied().unwrap_or(0)
    }

    pub fn has_locks_of(&self, owner: Owner) {
        let _ = self.owner.set(owner);
    }

    /// It has come from there.
    pub fn is_at(&self, address: SocketAddr) {
        let _ = self.address.set((address, now()));
    }

    /// The statement that it runs now.
    pub fn runs(&self, query: &str) {
        let at = now();
        let mut now = lock(&self.now);
        now.query.clear();
        let end = query.floor_char_boundary(MAX_QUERY);
        now.query.push_str(&query[..end]);
        now.query_at = Some(at);
        now.transaction_at.get_or_insert(at);
    }

    /// A script goes on with another transaction.
    pub fn begins_transaction(&self) {
        lock(&self.now).transaction_at = Some(now());
    }

    /// What it says that it is.
    pub fn is_called(&self, application: &str) {
        let mut now = lock(&self.now);
        if now.application != application {
            now.application = application.into();
        }
    }

    fn activity(&self) -> Option<Activity> {
        let now = lock(&self.now);
        let (address, began_at) = self.address.get().copied().unzip();
        Some(Activity {
            number: *self.number.get()?,
            user: self.user.get().copied(),
            address,
            began_at,
            state: match (now.is_busy, now.transaction_at) {
                (true, _) => "active",
                (false, None) => "idle",
                (false, Some(_)) if now.has_failed => "idle in transaction (aborted)",
                (false, Some(_)) => "idle in transaction",
            },
            query: now.query.clone(),
            query_at: now.query_at,
            changed_at: if now.is_busy {
                now.query_at
            } else {
                now.idle_at
            },
            transaction_at: now.transaction_at,
            application: now.application.clone(),
            owner: self.owner.get().copied(),
        })
    }

    /// It has got the answer, so there is nothing to cancel any more. Its transaction can go on.
    pub fn end(&self, status: Status) {
        let at = now();
        let mut now = lock(&self.now);
        now.idle_at = Some(at);
        now.has_failed = status == Status::Failed;
        if status == Status::Idle {
            now.transaction_at = None;
        }
        now.is_busy = false;
        now.reason = now.reason.filter(|reason| *reason == Reason::Terminated);
    }

    pub fn interrupt(&self, reason: Reason) {
        let mut now = lock(&self.now);
        if reason == Reason::Canceled && (!now.is_busy || now.reason.is_some()) {
            return;
        }
        now.reason = Some(reason);
        if let Some(statement) = &now.statement {
            statement.interrupt(reason);
        }
        if reason == Reason::Terminated {
            self.is_terminated.store(true, Ordering::Release);
            self.terminated.notify_one();
        }
    }

    pub fn is_terminated(&self) -> bool {
        self.is_terminated.load(Ordering::Acquire)
    }

    /// Ends when somebody has ended the connection.
    pub async fn terminated(&self) {
        while !self.is_terminated() {
            self.terminated.notified().await;
        }
    }

    /// A statement begins, which can have to end at `deadline`.
    pub fn start(&self, deadline: Option<std::time::Instant>) -> Interrupt {
        let mut now = lock(&self.now);
        let reason = now.reason;
        match &mut now.statement {
            Some(statement) => {
                statement.renew(deadline, reason);
                statement.clone()
            }
            none => none.insert(Interrupt::new(deadline, reason)).clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_what_runs_is_canceled() {
        let clients = Clients::default();
        let client = Arc::new(Client::default());
        clients.enter(7, vec![1, 2], Role::FIRST, client.clone());
        // Nothing runs.
        clients.cancel(7, &[1, 2]);
        client.begin();
        let first = client.start(None);
        assert!(first.check().is_ok());
        clients.cancel(7, &[1, 3]);
        clients.cancel(8, &[1, 2]);
        assert!(first.check().is_ok());
        clients.cancel(7, &[1, 2]);
        assert!(first.check().is_err());
        // The rest of a script goes too, but not what comes afterwards.
        assert!(client.start(None).check().is_err());
        client.end(Status::Idle);
        client.begin();
        assert!(client.start(None).check().is_ok());
        client.end(Status::Idle);

        assert!(!clients.interrupt(8, Reason::Terminated));
        assert!(!clients.interrupt(i64::MAX, Reason::Terminated));
        assert!(clients.interrupt(7, Reason::Terminated));
        client.begin();
        client.end(Status::Idle);
        assert!(client.is_terminated() && client.start(None).check().is_err());
        futures::executor::block_on(client.terminated());
        clients.leave(&client);
        assert!(!clients.interrupt(7, Reason::Canceled));
    }
}
