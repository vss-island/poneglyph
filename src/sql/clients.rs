//! The clients of a server, so that one connection can end what another one does.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use tokio::sync::Notify;

use super::interrupt::{Interrupt, Reason};
use super::rights::Role;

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
    now: Mutex<Now>,
    is_terminated: AtomicBool,
    terminated: Notify,
}

#[derive(Default)]
struct Now {
    /// Whether the server is working on what the client has sent.
    is_busy: bool,
    /// Whether that, or everything, has to end.
    reason: Option<Reason>,
    /// The last one, which can have ended.
    statement: Option<Interrupt>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Clients {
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

    /// It has got the answer, so there is nothing to cancel any more.
    pub fn end(&self) {
        let mut now = lock(&self.now);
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
        client.end();
        client.begin();
        assert!(client.start(None).check().is_ok());
        client.end();

        assert!(!clients.interrupt(8, Reason::Terminated));
        assert!(!clients.interrupt(i64::MAX, Reason::Terminated));
        assert!(clients.interrupt(7, Reason::Terminated));
        client.begin();
        client.end();
        assert!(client.is_terminated() && client.start(None).check().is_err());
        futures::executor::block_on(client.terminated());
        clients.leave(&client);
        assert!(!clients.interrupt(7, Reason::Canceled));
    }
}
