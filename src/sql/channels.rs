//! `LISTEN` and `NOTIFY`, with which clients tell each other that something has happened.
//!
//! What a transaction says goes out when it has committed. The channels are in the memory of the server, so whoever
//! isn't connected misses it, as in Postgres.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;

use super::advisory::Owner;
use super::clients::Client;
use super::error::{SqlError, code};
use super::interrupt::Reason;
use super::sequence::Numbers;

/// The most bytes in a message, as in Postgres.
const MAX_PAYLOAD: usize = 7_999;
/// The same for the name of a channel.
const MAX_NAME: usize = 63;
/// How many bytes a transaction can say, and how many can wait for a client that doesn't take them.
const MAX_BYTES: usize = 64 << 20;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What somebody says in a channel.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Notice {
    pub channel: Arc<str>,
    pub payload: Arc<str>,
}

impl Notice {
    /// Checks what a client gives for `pg_notify`.
    pub fn new(channel: &str, payload: &str) -> Result<Self, SqlError> {
        let problem = match () {
            () if channel.is_empty() => "channel name cannot be empty",
            () if channel.len() > MAX_NAME => "channel name too long",
            () if payload.len() > MAX_PAYLOAD => "payload string too long",
            () => {
                return Ok(Self {
                    channel: channel.into(),
                    payload: payload.into(),
                });
            }
        };
        Err(SqlError::new(code::INVALID_PARAMETER, problem))
    }

    fn size(&self) -> usize {
        size_of::<(i32, Self)>() + self.channel.len() + self.payload.len()
    }
}

/// What the commit of a transaction does.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Event {
    Listen(Arc<str>),
    Unlisten(Arc<str>),
    UnlistenAll,
    Notify(Notice),
}

/// What a transaction has said so far.
#[derive(Default)]
pub(crate) struct Events(Mutex<(Vec<Event>, usize)>);

impl Events {
    pub fn add(&self, event: Event) -> Result<(), SqlError> {
        let mut events = lock(&self.0);
        let (all, bytes) = &mut *events;
        // Triggers and loops often say the same again. The rest of these is found at the commit.
        if all.last() == Some(&event) {
            return Ok(());
        }
        let size = match &event {
            Event::Notify(notice) => notice.size(),
            _ => 0,
        };
        if *bytes + size > MAX_BYTES {
            let message = "a transaction can't have more than 64 MiB of notifications";
            return Err(SqlError::new("54000", message));
        }
        *bytes += size;
        all.push(event);
        Ok(())
    }

    pub fn len(&self) -> usize {
        lock(&self.0).0.len()
    }

    /// Forgets all but the first ones.
    pub fn go_back(&self, count: usize) {
        let mut events = lock(&self.0);
        let (all, bytes) = &mut *events;
        for event in all.drain(count.min(all.len())..) {
            if let Event::Notify(notice) = event {
                *bytes -= notice.size();
            }
        }
    }

    pub fn take(&self) -> Vec<Event> {
        std::mem::take(&mut *lock(&self.0)).0
    }
}

/// Who listens to what.
#[derive(Default)]
pub(crate) struct Channels(Mutex<HashMap<Arc<str>, Listeners>>);

type Listeners = HashMap<Owner, Arc<Client>>;

impl Channels {
    /// Does what a transaction has said after its commit. All clients get everything in the same order.
    pub fn publish(&self, owner: Owner, client: &Arc<Client>, events: Vec<Event>) {
        if events.is_empty() {
            return;
        }
        let mut channels = lock(&self.0);
        let mut notices = Vec::new();
        let mut seen = HashSet::new();
        // Whoever begins to listen in a transaction also hears what that says.
        for event in events {
            match event {
                Event::Listen(name) => {
                    let listeners = channels.entry(name).or_default();
                    listeners.insert(owner, client.clone());
                }
                Event::Unlisten(name) => {
                    if let Some(listeners) = channels.get_mut(&name) {
                        listeners.remove(&owner);
                        if listeners.is_empty() {
                            channels.remove(&name);
                        }
                    }
                }
                Event::UnlistenAll => leave(&mut channels, owner),
                Event::Notify(notice) => {
                    // Each only once.
                    if seen.insert(notice.clone()) {
                        notices.push(notice);
                    }
                }
            }
        }
        let number = client.number();
        for notice in notices {
            for listener in channels.get(&notice.channel).into_iter().flatten() {
                let (_, listener) = listener;
                if !listener.mailbox.put(number, &notice) {
                    // It must not miss any without knowing.
                    listener.interrupt(Reason::Terminated);
                }
            }
        }
    }

    /// The channels that a client listens to.
    pub fn of(&self, owner: Owner) -> Vec<Arc<str>> {
        let channels = lock(&self.0);
        let own = channels.iter().filter(|(_, all)| all.contains_key(&owner));
        let mut names: Vec<_> = own.map(|(name, _)| name.clone()).collect();
        names.sort();
        names
    }
}

fn leave(channels: &mut HashMap<Arc<str>, HashMap<Owner, Arc<Client>>>, owner: Owner) {
    channels.retain(|_, listeners| {
        listeners.remove(&owner);
        !listeners.is_empty()
    });
}

/// Stops listening when the session has ended.
pub(crate) struct Listening(pub Arc<Numbers>);

impl Drop for Listening {
    fn drop(&mut self) {
        let mut channels = lock(&self.0.db.channels.0);
        leave(&mut channels, self.0.locks.owner());
    }
}

/// What a client hasn't got yet, with the numbers of those who said it.
#[derive(Default)]
pub(crate) struct Mailbox {
    notices: Mutex<(VecDeque<(i32, Notice)>, usize)>,
    arrived: Notify,
}

impl Mailbox {
    /// Returns `false` if there is no room.
    fn put(&self, from: i32, notice: &Notice) -> bool {
        let mut notices = lock(&self.notices);
        let (all, bytes) = &mut *notices;
        if *bytes + notice.size() > MAX_BYTES {
            return false;
        }
        *bytes += notice.size();
        all.push_back((from, notice.clone()));
        self.arrived.notify_one();
        true
    }

    pub fn take(&self) -> VecDeque<(i32, Notice)> {
        std::mem::take(&mut *lock(&self.notices)).0
    }

    /// Ends when there is something in it.
    pub async fn arrived(&self) {
        while lock(&self.notices).0.is_empty() {
            self.arrived.notified().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(client: &Client) -> Vec<(String, String)> {
        let notices = client.mailbox.take().into_iter();
        let text = |(_, n): (_, Notice)| (n.channel.to_string(), n.payload.to_string());
        notices.map(text).collect()
    }

    #[test]
    fn everybody_who_listens_gets_each_message_once() {
        let channels = Channels::default();
        let [a, b] = [(); 2].map(|()| (Owner::new(), Arc::new(Client::default())));
        let say = |text| Event::Notify(Notice::new("a", text).unwrap());
        channels.publish(
            a.0,
            &a.1,
            vec![say("nobody"), Event::Listen("a".into()), say("x")],
        );
        channels.publish(
            b.0,
            &b.1,
            vec![Event::Listen("a".into()), Event::Listen("b".into())],
        );
        channels.publish(b.0, &b.1, vec![say("x"), say("y"), say("x")]);
        let pair = |text: &str| ("a".to_string(), text.to_string());
        assert_eq!(texts(&a.1), ["nobody", "x", "x", "y"].map(pair));
        assert_eq!(texts(&b.1), ["x", "y"].map(pair));
        assert_eq!(channels.of(b.0), ["a", "b"].map(Arc::from));
        channels.publish(b.0, &b.1, vec![Event::UnlistenAll]);
        channels.publish(a.0, &a.1, vec![Event::Unlisten("a".into()), say("z")]);
        assert!(texts(&a.1).is_empty() && texts(&b.1).is_empty());
        assert!(lock(&channels.0).is_empty());
    }

    #[test]
    fn who_does_not_read_is_ended() {
        let channels = Channels::default();
        let (owner, client) = (Owner::new(), Arc::new(Client::default()));
        channels.publish(owner, &client, vec![Event::Listen("a".into())]);
        let mut count = 0;
        while !client.is_terminated() {
            let text = format!("{count:0>7999}");
            let notice = Notice::new("a", &text).unwrap();
            channels.publish(owner, &client, vec![Event::Notify(notice)]);
            count += 1;
            assert!(count < 10_000);
        }
        assert!(count > 5_000);
        assert!(Notice::new("a", &"x".repeat(8_000)).is_err());
    }
}
