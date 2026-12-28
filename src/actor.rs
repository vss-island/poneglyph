//! The actor runtime: it gives each shard a mailbox and something to run on.
//!
//! A shard actor owns its log and balances. Actors share no memory and only talk by messages, so
//! their data needs no locks. A shard can also be on another node, and [`Places`] knows which one.
//! That makes no difference to the shards. The ledger's rules all live in [`Shard`], which knows
//! nothing about threads, mailboxes or nodes. That leaves this file and [`Storage`] as the only
//! parts to replace when shards move to one thread per core.
//!
//! For now every actor has its own thread, and a disk sync blocks that thread. Sharing a core
//! between shards will need a sync that doesn't block.

use std::io;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError, channel};
use std::sync::{Arc, OnceLock, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot;

use crate::cluster::link::{Link, Responder};
use crate::cluster::wire::{Frame, ReadError, Request, Response};
use crate::question::{Answer, Question};
use crate::shard::{CommitResult, Input, Output, PeerMessage, Shard, is_too_large};
use crate::state::State;
use crate::storage::{Storage, StorageError};
use crate::types::{Reject, ShardId, Transaction};

/// The most messages an actor handles with one disk sync.
const MAX_BATCH: usize = 4096;

/// How often a shard sends messages again that have got no answer.
const REMIND: Duration = Duration::from_secs(1);

/// Where the answer to a commit goes.
pub(crate) enum ReplyTo {
    /// A client of this node, with the request's position in its call.
    Here {
        index: usize,
        channel: Sender<(usize, CommitResult)>,
    },
    /// Another node.
    Node(Responder),
}

impl ReplyTo {
    fn reply(self, result: CommitResult) {
        match self {
            Self::Here { index, channel } => {
                let _ = channel.send((index, result));
            }
            Self::Node(responder) => responder.respond(Response::Commit(result)),
        }
    }
}

/// Why a shard didn't answer a question.
pub(crate) enum ReadFailure {
    /// It had to wait for this shard, which has stopped.
    Stopped(ShardId),
    Storage(StorageError),
    /// The same on another node.
    Remote(String),
}

/// A shard computes the conditions of queries, which takes stack space for each level of nesting.
/// Only what is used takes memory. Debug builds need most of this.
pub(crate) const STACK_SIZE: usize = 64 << 20;

pub(crate) enum Mail {
    Input(Input<ReplyTo>),
    Stop,
}

/// Knows where each shard runs, and brings it messages.
///
/// The lock also puts the news about shards in order: what [`Input::PeerStarted`],
/// [`Input::PeerStopped`] and their messages to other nodes say last is how it is.
pub(crate) struct Places {
    places: RwLock<Vec<Place>>,
    /// Why each shard of this node stopped, set just before its clients notice.
    failures: Vec<OnceLock<String>>,
    /// The other nodes.
    links: Vec<Arc<Link>>,
}

enum Place {
    Here {
        mailbox: Sender<Mail>,
        is_running: bool,
    },
    /// On another node, which may be away.
    Node(Arc<Link>),
    /// On a node that has not been connected yet.
    Unknown,
}

impl Place {
    fn send(&self, input: Input<ReplyTo>) {
        if let Self::Here { mailbox, .. } = self {
            let _ = mailbox.send(Mail::Input(input));
        }
    }
}

impl Places {
    fn read(&self) -> RwLockReadGuard<'_, Vec<Place>> {
        self.places.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Vec<Place>> {
        self.places.write().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn link(&self, node: u16) -> Option<&Arc<Link>> {
        self.links.iter().find(|link| link.node == node)
    }

    /// Sends what a shard has to say.
    fn deliver(&self, from: ShardId, outputs: Vec<Output<ReplyTo>>) {
        let places = self.read();
        for output in outputs {
            match output {
                Output::Reply { to, result } => to.reply(result),
                Output::Send { to, at, message } => match &places[to.0 as usize] {
                    Place::Node(link) => link.send(Frame::Peer {
                        from,
                        to,
                        at,
                        message,
                    }),
                    place => place.send(Input::Peer { from, at, message }),
                },
            }
        }
    }

    /// Tells every other shard that one of this node has stopped.
    fn stopped(&self, shard: ShardId) {
        let mut places = self.write();
        if let Place::Here { is_running, .. } = &mut places[shard.0 as usize] {
            *is_running = false;
        }
        for place in places.iter() {
            place.send(Input::PeerStopped(shard));
        }
        for link in &self.links {
            link.send(Frame::Stopped(shard));
        }
    }

    /// Stops all shards of this node for good, because another one has them.
    pub fn stop(&self, reason: &str) {
        for (place, failure) in self.read().iter().zip(&self.failures) {
            if let Place::Here { mailbox, .. } = place {
                let _ = failure.set(reason.into());
                let _ = mailbox.send(Mail::Stop);
            }
        }
    }

    /// Uses a new connection to a node instead of the one before.
    pub fn connected(
        &self,
        link: &Arc<Link>,
        outgoing: UnboundedSender<Frame>,
        keep: oneshot::Sender<()>,
    ) {
        let places = self.write();
        link.set(None);
        tell_about_node(&places, link);
        let running = (0..).zip(places.iter()).filter_map(|(shard, place)| {
            let is_running = matches!(
                place,
                Place::Here {
                    is_running: true,
                    ..
                }
            );
            is_running.then_some(ShardId(shard))
        });
        let _ = outgoing.send(Frame::Running(running.collect()));
        link.set(Some((outgoing, keep)));
    }

    /// Must be called when a connection has ended. Does nothing if there is a newer one.
    pub fn disconnected(&self, link: &Arc<Link>, outgoing: &UnboundedSender<Frame>) {
        let places = self.write();
        if link.uses(outgoing) {
            link.set(None);
            tell_about_node(&places, link);
        }
    }

    /// Another node has said which shards run there.
    ///
    /// Like the next two, this does nothing if it comes from a connection that has been replaced.
    /// What an old one still brings says nothing about now.
    pub fn running_on(
        &self,
        link: &Arc<Link>,
        connection: &UnboundedSender<Frame>,
        shards: &[ShardId],
    ) {
        let mut places = self.write();
        if !link.uses(connection) {
            return;
        }
        for shard in shards {
            let index = usize::from(shard.0);
            match places.get(index) {
                None => continue,
                Some(Place::Here { .. }) => {
                    eprintln!(
                        "node {} also has shard {}, which is here",
                        link.node, shard.0
                    );
                    continue;
                }
                Some(Place::Node(other)) if !Arc::ptr_eq(other, link) => {
                    eprintln!(
                        "node {} also has shard {}, which is on node {}",
                        link.node, shard.0, other.node
                    );
                    continue;
                }
                Some(_) => places[index] = Place::Node(link.clone()),
            }
            for place in places.iter() {
                place.send(Input::PeerStarted(*shard));
            }
        }
    }

    /// Finds a shard that a node says it has, although it is here or on a third node. Two nodes with
    /// the same shard would each take payments that the other one doesn't know.
    pub fn conflict(&self, node: u16, shards: &[ShardId]) -> Option<ShardId> {
        let places = self.read();
        let is_elsewhere = |shard: &&ShardId| match places.get(usize::from(shard.0)) {
            Some(Place::Here { .. }) | None => true,
            Some(Place::Node(link)) => link.node != node,
            Some(Place::Unknown) => false,
        };
        shards.iter().find(is_elsewhere).copied()
    }

    pub fn stopped_on(
        &self,
        link: &Arc<Link>,
        connection: &UnboundedSender<Frame>,
        shard: ShardId,
    ) {
        let places = self.read();
        if link.uses(connection) && is_on(&places, shard, link) {
            for place in places.iter() {
                place.send(Input::PeerStopped(shard));
            }
        }
    }

    pub fn message_from(
        &self,
        link: &Arc<Link>,
        connection: &UnboundedSender<Frame>,
        from: ShardId,
        to: ShardId,
        at: u64,
        message: PeerMessage,
    ) {
        let places = self.read();
        if link.uses(connection)
            && is_on(&places, from, link)
            && let Some(place) = places.get(usize::from(to.0))
        {
            place.send(Input::Peer { from, at, message });
        }
    }

    /// Handles a request of another node.
    pub fn request(&self, shard: ShardId, request: Request, responder: Responder) {
        let input = match request {
            Request::Commit(transaction) => Input::Commit {
                reply_to: ReplyTo::Node(responder),
                transaction,
            },
            Request::Read(question) => read_input(question, move |answer| {
                let answer = answer.map_err(|e| match e {
                    ReadFailure::Stopped(shard) => ReadError::Stopped(shard),
                    ReadFailure::Storage(e) => ReadError::Failed(e.to_string()),
                    ReadFailure::Remote(e) => ReadError::Failed(e),
                });
                responder.respond(Response::Read(answer));
            }),
            Request::Clock => {
                Input::Clock(Box::new(move |at| responder.respond(Response::Clock(at))))
            }
        };
        // If the shard isn't here, dropping the responder says so.
        if let Some(place) = self.read().get(usize::from(shard.0)) {
            place.send(input);
        }
    }

    /// Commits a transaction on the shard that must coordinate it. If the shard has stopped, the
    /// channel is dropped without an answer.
    pub fn commit(
        &self,
        shard: ShardId,
        transaction: Transaction,
        index: usize,
        channel: Sender<(usize, CommitResult)>,
    ) {
        match &self.read()[usize::from(shard.0)] {
            // Not worth sending, and it may not even fit into a message.
            Place::Node(_) if is_too_large(&transaction) => {
                let _ = channel.send((index, Err(Reject::TransactionTooLarge)));
            }
            Place::Node(link) if link.is_up() => {
                let on_response = move |response| {
                    if let Response::Commit(result) = response {
                        let _ = channel.send((index, result));
                    }
                };
                link.ask(shard, Request::Commit(transaction), Box::new(on_response));
            }
            Place::Node(_) | Place::Unknown => {
                // Nothing was sent, so nothing can have happened.
                let _ = channel.send((index, Err(Reject::ShardUnavailable(shard))));
            }
            place => place.send(Input::Commit {
                reply_to: ReplyTo::Here { index, channel },
                transaction,
            }),
        }
    }

    /// Asks a shard. If it has stopped, `on_answer` is dropped.
    pub fn ask(
        &self,
        shard: ShardId,
        question: Question,
        on_answer: impl FnOnce(Result<Answer, ReadFailure>) + Send + 'static,
    ) {
        match &self.read()[usize::from(shard.0)] {
            Place::Node(link) => {
                let on_response = move |response| {
                    if let Response::Read(answer) = response {
                        on_answer(answer.map_err(|e| match e {
                            ReadError::Stopped(shard) => ReadFailure::Stopped(shard),
                            ReadError::Failed(message) => ReadFailure::Remote(message),
                        }));
                    }
                };
                link.ask(shard, Request::Read(question), Box::new(on_response));
            }
            place => place.send(read_input(question, on_answer)),
        }
    }

    /// Asks a shard for its clock. If it has stopped, `tell` is dropped.
    pub fn clock(&self, shard: ShardId, tell: impl FnOnce(u64) + Send + 'static) {
        match &self.read()[usize::from(shard.0)] {
            Place::Node(link) => {
                let on_response = move |response| {
                    if let Response::Clock(at) = response {
                        tell(at);
                    }
                };
                link.ask(shard, Request::Clock, Box::new(on_response));
            }
            place => place.send(Input::Clock(Box::new(tell))),
        }
    }

    /// Whether a shard is on this node.
    pub fn has(&self, shard: ShardId) -> bool {
        let places = self.read();
        matches!(places.get(usize::from(shard.0)), Some(Place::Here { .. }))
    }

    /// Why a shard doesn't answer, if that is known.
    pub fn failure(&self, shard: ShardId) -> Option<String> {
        match &self.read()[usize::from(shard.0)] {
            Place::Here { .. } => self.failures[usize::from(shard.0)].get().cloned(),
            Place::Node(link) if link.is_up() => None,
            Place::Node(link) => Some(format!("node {} can't be reached", link.node)),
            Place::Unknown => Some("its node has not been connected yet".into()),
        }
    }
}

fn is_on(places: &[Place], shard: ShardId, link: &Arc<Link>) -> bool {
    let place = places.get(usize::from(shard.0));
    matches!(place, Some(Place::Node(there)) if Arc::ptr_eq(there, link))
}

/// Tells the shards here that those of a node are away.
fn tell_about_node(places: &[Place], link: &Arc<Link>) {
    for shard in (0..places.len() as u16).map(ShardId) {
        if is_on(places, shard, link) {
            for place in places {
                place.send(Input::PeerStopped(shard));
            }
        }
    }
}

fn read_input(
    question: Question,
    on_answer: impl FnOnce(Result<Answer, ReadFailure>) + Send + 'static,
) -> Input<ReplyTo> {
    let scope = question.scope();
    let run = Box::new(move |state: Result<&State, ShardId>| {
        on_answer(match state {
            Ok(state) => question.answer(state).map_err(ReadFailure::Storage),
            Err(stopped) => Err(ReadFailure::Stopped(stopped)),
        });
    });
    Input::Read { scope, run }
}

/// The running shard actors of this node. Dropping it stops them.
pub(crate) struct ActorSystem {
    places: Arc<Places>,
    threads: Vec<JoinHandle<()>>,
}

impl ActorSystem {
    /// Starts one actor per recovered shard. All other shards are on the nodes behind `links`.
    pub fn start<S: Storage + Send + 'static>(
        shards: Vec<Shard<S, ReplyTo>>,
        shard_count: u16,
        links: Vec<Arc<Link>>,
    ) -> io::Result<Self> {
        let mut places: Vec<_> = (0..shard_count).map(|_| Place::Unknown).collect();
        let mut inboxes = Vec::new();
        for shard in &shards {
            let (mailbox, inbox) = channel();
            places[usize::from(shard.id().0)] = Place::Here {
                mailbox,
                is_running: true,
            };
            inboxes.push(inbox);
        }
        for (other, place) in (0..).map(ShardId).zip(&places) {
            if matches!(place, Place::Unknown) {
                for place in &places {
                    place.send(Input::PeerStopped(other));
                }
            }
        }
        let mut system = Self {
            places: Arc::new(Places {
                places: RwLock::new(places),
                failures: (0..shard_count).map(|_| OnceLock::new()).collect(),
                links,
            }),
            threads: Vec::new(),
        };
        for (shard, inbox) in shards.into_iter().zip(inboxes) {
            let own_id = shard.id();
            let peers = Peers {
                own_id,
                places: system.places.clone(),
            };
            let thread = std::thread::Builder::new()
                .name(format!("shard-{}", own_id.0))
                .stack_size(STACK_SIZE)
                .spawn(move || run(shard, inbox, peers))?;
            system.threads.push(thread);
        }
        Ok(system)
    }

    pub fn places(&self) -> &Arc<Places> {
        &self.places
    }
}

impl Drop for ActorSystem {
    fn drop(&mut self) {
        // Decisions still on their way to another shard arrive when the ledger is next opened.
        for place in self.places.read().iter() {
            if let Place::Here { mailbox, .. } = place {
                let _ = mailbox.send(Mail::Stop);
            }
        }
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// An actor's way to reach the others. It tells them when its own actor stops for any reason, even
/// a panic. Without that, clients waiting for this shard's vote would wait forever.
struct Peers {
    own_id: ShardId,
    places: Arc<Places>,
}

impl Peers {
    /// A failed send means that the peer has stopped, and it announces that itself.
    fn deliver(&self, outputs: Vec<Output<ReplyTo>>) {
        if !outputs.is_empty() {
            self.places.deliver(self.own_id, outputs);
        }
    }
}

impl Drop for Peers {
    fn drop(&mut self) {
        self.places.stopped(self.own_id);
    }
}

fn run<S: Storage>(mut shard: Shard<S, ReplyTo>, inbox: Receiver<Mail>, peers: Peers) {
    if let Err(e) = handle_mail(&mut shard, &inbox, &peers) {
        // Clients see the failure when `shard` and `inbox` are dropped, which is after this.
        let failure = &peers.places.failures[usize::from(peers.own_id.0)];
        let _ = failure.set(e.to_string());
    }
}

fn handle_mail<S: Storage>(
    shard: &mut Shard<S, ReplyTo>,
    inbox: &Receiver<Mail>,
    peers: &Peers,
) -> Result<(), StorageError> {
    let mut last_reminder = Instant::now();
    loop {
        if last_reminder.elapsed() >= REMIND {
            last_reminder = Instant::now();
            peers.deliver(shard.remind());
        }
        let first = match inbox.try_recv() {
            Ok(mail) => mail,
            // Use the time for work that would otherwise get in the way of later requests.
            Err(TryRecvError::Empty) if shard.has_work() => {
                shard.work()?;
                continue;
            }
            Err(_) if shard.is_waiting() => {
                match inbox.recv_timeout(REMIND.saturating_sub(last_reminder.elapsed())) {
                    Ok(mail) => mail,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            }
            Err(_) => match inbox.recv() {
                Ok(mail) => mail,
                Err(_) => break,
            },
        };
        // Whatever arrived during the last sync becomes the next batch.
        let mut inputs = Vec::new();
        let mut stopping = false;
        for mail in std::iter::once(first)
            .chain(inbox.try_iter())
            .take(MAX_BATCH)
        {
            match mail {
                Mail::Input(input) => inputs.push(input),
                Mail::Stop => {
                    stopping = true;
                    break;
                }
            }
        }
        peers.deliver(shard.step(inputs, now())?);
        shard.maintain()?;
        if stopping {
            break;
        }
    }
    Ok(())
}

/// Nanoseconds since the Unix epoch, or 0 if the clock is set to a time that doesn't fit. Shards
/// then count on from their last timestamp.
pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_nanos()).ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::{Log, LogIdentity};
    use crate::sim::MemDirectory;
    use crate::types::*;
    use std::fs::File;

    /// A real file whose syncs fail once the switch is on.
    struct FailingFile(File, std::sync::Arc<std::sync::atomic::AtomicBool>);

    impl Storage for FailingFile {
        fn len(&self) -> io::Result<u64> {
            Storage::len(&self.0)
        }
        fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
            Storage::read_exact_at(&self.0, offset, buf)
        }
        fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
            self.0.append(bytes)
        }
        fn rewrite(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
            self.0.rewrite(offset, bytes)
        }
        fn sync(&mut self) -> io::Result<()> {
            if self.1.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(io::Error::other("disk failed"));
            }
            self.0.sync()
        }
        fn truncate(&mut self, len: u64) -> io::Result<()> {
            self.0.truncate(len)
        }
    }

    #[test]
    fn a_failed_disk_stops_one_shard_and_hangs_nobody() {
        let switches = [(); 2].map(|_| std::sync::Arc::default());
        let shards = (0..2u16)
            .map(|i| {
                let identity = LogIdentity {
                    database: 1,
                    shard: ShardId(i),
                    shard_count: 2,
                };
                let file = tempfile::tempfile().unwrap();
                let mut storage = FailingFile(file, std::sync::Arc::clone(&switches[i as usize]));
                Log::create(&mut storage, &identity).unwrap();
                let directory = Box::new(MemDirectory::default());
                Shard::open(storage, directory, &identity, 1 << 20).unwrap()
            })
            .collect();
        let link = Arc::new(Link::new(2));
        let system = ActorSystem::start(shards, 2, vec![link.clone()]).unwrap();
        let places = system.places();
        let (outgoing, mut frames) = tokio::sync::mpsc::unbounded_channel();
        places.connected(&link, outgoing.clone(), oneshot::channel().0);
        let commit = |transaction: Transaction| {
            let (channel, replies) = channel();
            places.commit(transaction.coordinator(2), transaction, 0, channel);
            replies.recv().ok().map(|(_, result)| result)
        };
        let read = |shard, question| {
            let (channel, replies) = channel();
            places.ask(ShardId(shard), question, move |answer| {
                let _ = channel.send(answer.ok());
            });
            replies.recv().ok().flatten()
        };
        let id = |shard, local: u8| AccountId(u128::from(local) << 16).on_shard(ShardId(shard));
        for id in [id(0, 1), id(0, 2), id(1, 1)] {
            let mut open = Transaction::new();
            open.open_account(Account {
                id,
                ledger: LedgerCode(1),
                limit: BalanceLimit::None,
            });
            assert!(commit(open).unwrap().is_ok());
        }
        // Even ids are coordinated by shard 0.
        let transfer = |n, credit| {
            let mut transaction = Transaction::new();
            transaction.transfer(Transfer {
                id: TransferId(n),
                debit: id(0, 1),
                credit,
                amount: 1,
            });
            transaction
        };

        switches[1].store(true, std::sync::atomic::Ordering::SeqCst);
        for n in [2, 4] {
            let reject = Reject::ShardUnavailable(ShardId(1));
            assert_eq!(commit(transfer(n, id(1, 1))), Some(Err(reject)));
        }
        assert!(read(1, Question::Summary).is_none());
        assert_eq!(
            places.failure(ShardId(1)).unwrap(),
            "I/O error: disk failed"
        );
        assert_eq!(places.failure(ShardId(0)), None);
        // Other nodes hear about it.
        let Ok(Frame::Running(running)) = frames.try_recv() else {
            panic!("that is the first thing to say");
        };
        assert_eq!(running, [ShardId(0), ShardId(1)]);
        let stopped = frames.try_recv();
        assert!(matches!(stopped, Ok(Frame::Stopped(ShardId(1)))));
        // Their clients get an answer too.
        let requests = [
            Request::Clock,
            Request::Read(Question::Summary),
            Request::Commit(transfer(1, id(1, 1))),
        ];
        for (n, request) in (0..).zip(requests) {
            places.request(ShardId(1), request, Responder::new(n, outgoing.clone()));
            match frames.blocking_recv() {
                Some(Frame::Response { id, response }) => {
                    assert!(
                        id == n && matches!(response, Response::Lost),
                        "{response:?}"
                    );
                }
                other => panic!("{other:?}"),
            }
        }
        // The healthy shard carries on, and the holds were released.
        assert!(commit(transfer(6, id(0, 2))).unwrap().is_ok());
        let Some(Answer::Summary(summary)) = read(0, Question::Summary) else {
            panic!("shard 0 is healthy");
        };
        assert_eq!(summary.totals[&LedgerCode(1)].debits_posted, 1);
        assert_eq!(summary.pending_holds, 0);
    }
}
