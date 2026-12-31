//! The actor runtime: it gives each shard a mailbox and something to run on.
//!
//! A shard actor owns its log and rows, and only talks to the others by messages. Nobody else changes
//! what it has. But while it isn't changing that, clients of this node may look at it, and while it sleeps, they may even
//! commit a small change in its place (see [`Shared`]), also across several shards (see [`Places::commit_together`] and
//! [`Places::commit_here`]). That is faster than a message and an answer. A shard can also be on another node, and [`Places`]
//! knows which one. That makes no difference to the shards. All the rules live in [`Shard`], which knows
//! nothing about threads, mailboxes or nodes. That leaves this file and [`Storage`] as the only
//! parts to replace when shards move to one thread per core.
//!
//! For now every actor has its own thread, and a disk sync blocks that thread. Sharing a core
//! between shards will need a sync that doesn't block.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError, channel};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError,
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::{Notify, oneshot};

use self::signs::Signs;
use crate::cluster::link::{Link, Responder};
use crate::cluster::node_file::LogEnd;
use crate::cluster::wire::{Frame, ReadError, Request, Response, Whereabouts};
use crate::journal::Journal;
use crate::ledger::LOOKING_TIME;
use crate::log::LogPosition;
use crate::numbers::{Epoch, ShardCount, Time};
use crate::pace::Pace;
use crate::question::{
    Answer, Ask, EndsBefore, HoldsHaveEnded, Question, ReadFailure, Size, Tables,
};
use crate::record::Entry;
use crate::replica::{Change, Members, Remedy};
use crate::shard::{
    self, CommitResult, Direct, Input, Output, PeerMessage, READING_TIME, ReadFn, Ready, Rest,
    Scope, Shard, Unwritten, is_too_large,
};
use crate::sql::select::Running;
use crate::state::State;
use crate::storage::{Storage, StorageError};
use crate::together::{self, Hand, MIN_LARGE, Member};
use crate::types::{Reject, ShardId, Transaction};

mod combine;
mod copy;
mod later;
mod signs;

use combine::{Combiner, Job};
use later::Later;

/// The most messages an actor handles with one disk sync.
const MAX_BATCH: usize = 4096;
/// The most changes of a transaction that a client's thread makes itself.
const MAX_WRITES_HERE: usize = 32;
/// The most batches that it handles for that. Usually it takes two for each shard, but others can be in the way.
const MAX_BATCHES_HERE: usize = 32;
/// How long a shard goes on with a read between two batches at most. If the batches take longer than
/// that, commits go first.
const MAX_READING_TIME: Duration = Duration::from_millis(2);

/// How often a shard sends messages again that have got no answer.
const REMIND: Duration = Duration::from_secs(1);

/// How long the shard of the first row coordinates again after transactions have got in each other's way.
const CROWDED: Duration = Duration::from_secs(5);

/// Where the answer to a commit goes.
pub(crate) enum ReplyTo {
    /// A client of this node. It blocks no thread meanwhile.
    Client {
        channel: oneshot::Sender<CommitResult>,
        /// The shard that coordinates the transaction now. If there is no answer, that is the one that has failed.
        coordinator: Arc<AtomicU16>,
    },
    /// Another node.
    Node(Responder),
}

impl ReplyTo {
    /// For a transaction that `coordinator` gets.
    pub fn client(channel: oneshot::Sender<CommitResult>, coordinator: ShardId) -> Self {
        Self::Client {
            channel,
            coordinator: Arc::new(AtomicU16::new(coordinator.0)),
        }
    }

    /// Notes that another shard coordinates the transaction from now on. Clients of other nodes don't hear of that, but they
    /// only give theirs to the shard of the first row, which never passes it on.
    fn goes_to(&self, shard: ShardId) {
        if let Self::Client { coordinator, .. } = self {
            coordinator.store(shard.0, Ordering::Release);
        }
    }

    fn reply(self, result: CommitResult) {
        match self {
            Self::Client { channel, .. } => {
                let _ = channel.send(result);
            }
            Self::Node(responder) => responder.respond(Response::Commit(result)),
        }
    }
}

/// The stack space of every thread that handles statements. They take some for each level of nesting, and running out
/// ends the whole process. Only what is used takes memory.
///
/// The most that was measured is 19 MiB in a release build, and 120 MiB without optimization, for `1 NOTNULL NOTNULL …`
/// with 2,000 parts.
pub(crate) const STACK_SIZE: usize = if cfg!(debug_assertions) {
    256 << 20
} else {
    64 << 20
};

pub(crate) enum Mail {
    Input(Input<ReplyTo>),
    /// From another copy of the same shard.
    Copy(Box<raft::prelude::Message>),
    /// Only for the leader of a shard with several copies.
    Change(Change, Responder),
    /// There is something to do that nobody else tells the actor of.
    Nudge,
    Stop,
}

/// Knows where each shard runs, and brings it messages.
///
/// The lock also puts the news about shards in order: what [`Input::PeerStarted`],
/// [`Input::PeerStopped`] and their messages to other nodes say last is how it is.
pub(crate) struct Places {
    places: RwLock<Vec<Place>>,
    /// The other nodes.
    links: Vec<Arc<Link>>,
    is_closed: AtomicBool,
    /// For transactions across shards of this node.
    journal: Option<Journal>,
    combiner: Combiner,
    signs: Signs,
    /// For each shard, until when it only coordinates what begins with one of its rows, in milliseconds since `started`.
    crowded: Vec<AtomicU64>,
    started: Instant,
}

struct Place {
    at: At,
    is_running: bool,
    /// Goes up by one each time that the shard moves to another node. If two nodes say that they
    /// have it, the higher number is right. With several copies, this is the term of the leader.
    epoch: Epoch,
    /// Why it stopped, if it was on this node. Set just before its clients notice.
    failure: Option<String>,
    /// What this node can do about the failure of its copy.
    remedy: Option<Remedy>,
    /// The mailbox of the copy on this node, if there are others on other nodes. Then the shard is where
    /// the leader is.
    copy: Option<Sender<Mail>>,
    /// Which nodes have the copies, or `None` if only one node can have the shard.
    members: Option<Members>,
    /// To look at the shard or change it without a message, if it is here and has no other copies.
    glass: Option<Arc<dyn Glass>>,
    /// The same for the copy on this node, if there are others.
    front: Option<Arc<copy::CopyWindow>>,
}

enum At {
    Here(Sender<Mail>),
    /// On another node, which may be away.
    Node(Arc<Link>),
    /// On a node that has not been connected yet, or between two nodes. Or no copy leads.
    Unknown,
}

impl Place {
    /// Gives a transaction to the shard that is here, to coordinate it.
    fn commit(&self, shard: ShardId, transaction: Transaction, reply_to: ReplyTo) {
        match &self.at {
            // A shard that has failed drops the message, and then the client hears why.
            At::Here(_) if self.is_running || self.failure.is_some() => self.send(Input::Commit {
                reply_to,
                transaction,
            }),
            // Not worth sending, and it may not even fit into a message.
            At::Node(_) if is_too_large(&transaction) => {
                reply_to.reply(Err(Reject::TransactionTooLarge));
            }
            At::Node(link) if self.is_running => {
                let on_response = move |response| {
                    if let Response::Commit(result) = response {
                        reply_to.reply(result);
                    }
                };
                link.ask(shard, Request::Commit(transaction), Box::new(on_response));
            }
            _ => {
                // Nothing was sent, so nothing can have happened.
                reply_to.reply(Err(Reject::ShardUnavailable(shard)));
            }
        }
    }

    fn send(&self, input: Input<ReplyTo>) {
        if let At::Here(mailbox) = &self.at {
            if let Some(glass) = &self.glass
                && is_news(&input)
            {
                glass.expect_news();
            }
            let _ = mailbox.send(Mail::Input(input));
        }
    }

    /// The mailbox and the glass, if the shard runs on this node and has no other copies.
    fn here(&self) -> Option<(&Sender<Mail>, &Arc<dyn Glass>)> {
        match (&self.at, &self.glass) {
            (At::Here(mailbox), Some(glass)) if self.is_running => Some((mailbox, glass)),
            _ => None,
        }
    }

    /// To look at the shard, if it runs on this node.
    fn window(&self) -> Option<&dyn Window> {
        if !self.is_running || !matches!(self.at, At::Here(_)) {
            return None;
        }
        match (&self.glass, &self.front) {
            (Some(glass), _) => Some(&**glass),
            (None, Some(front)) => Some(&**front),
            (None, None) => None,
        }
    }

    /// The same for longer.
    fn window_to_keep(&self) -> Option<Arc<dyn Window>> {
        self.window()?;
        match &self.glass {
            Some(glass) => Some(glass.clone()),
            None => self.front.clone().map(|front| front as _),
        }
    }

    /// Tells the actor on this node to stop. Returns whether there is one.
    fn stop(&self) -> bool {
        let mailbox = match (&self.copy, &self.at) {
            (Some(mailbox), _) | (None, At::Here(mailbox)) => mailbox,
            _ => return false,
        };
        let _ = mailbox.send(Mail::Stop);
        true
    }

    fn is_on(&self, link: &Arc<Link>) -> bool {
        matches!(&self.at, At::Node(there) if Arc::ptr_eq(there, link))
    }

    /// Whether another node may have this shard with this epoch, as far as this node knows.
    fn may_run_on(&self, node: u16, epoch: Epoch) -> bool {
        let is_elsewhere = match &self.at {
            At::Here(_) => true,
            At::Node(link) => link.node != node,
            At::Unknown => false,
        };
        epoch > self.epoch || (epoch == self.epoch && !is_elsewhere)
    }
}

/// Whether it says that another shard runs, or doesn't. See [`Glass::expect_news`].
fn is_news(input: &Input<ReplyTo>) -> bool {
    matches!(input, Input::PeerStarted(_) | Input::PeerStopped(_))
}

/// Tells the shards here that another one runs, or doesn't.
fn tell(places: &[Place], shard: ShardId, is_running: bool) {
    for place in places {
        place.send(match is_running {
            true => Input::PeerStarted(shard),
            false => Input::PeerStopped(shard),
        });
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

    /// Whether this node leads all shards.
    pub fn are_all_here(&self) -> bool {
        let is_here = |place: &Place| place.is_running && matches!(place.at, At::Here(_));
        self.read().iter().all(is_here)
    }

    /// See [`Place::here`].
    fn here(&self, shard: ShardId) -> Option<(Sender<Mail>, Arc<dyn Glass>)> {
        let places = self.read();
        let (mailbox, glass) = places.get(usize::from(shard.0))?.here()?;
        Some((mailbox.clone(), glass.clone()))
    }

    fn shard_count(&self) -> ShardCount {
        let count = u16::try_from(self.read().len()).ok();
        count.and_then(ShardCount::new).expect("that many shards")
    }

    /// Commits a transaction on this thread, which waits for the disk. All of its shards must be [here](Self::here).
    ///
    /// It does what their actors would do, one after another, and brings the messages from one to the next. If an actor is
    /// awake, it gets its message as usual, and goes on from there.
    fn commit_here(&self, coordinator: ShardId, input: Input<ReplyTo>) {
        let mut inboxes = VecDeque::from([(coordinator, vec![input])]);
        let mut nudges = Vec::<Nudge>::new();
        let mut batches = 0;
        while let Some((shard, inputs)) = inboxes.pop_front() {
            // If it isn't here any more, dropping a commit says so, and other messages can get lost.
            let Some((mailbox, glass)) = self.here(shard) else {
                continue;
            };
            batches += 1;
            // One for each actor and not for each shard, because the shard can have got another one meanwhile.
            if !nudges.iter().any(|n| Arc::ptr_eq(&n.glass, &glass)) {
                nudges.push(Nudge {
                    mailbox: mailbox.clone(),
                    glass: glass.clone(),
                });
            }
            let mut send = |outputs: Vec<Output<ReplyTo>>| {
                for output in outputs {
                    let Output::Send { to, at, message } = output else {
                        self.deliver(shard, vec![output]);
                        continue;
                    };
                    if self.read()[usize::from(to.0)].here().is_none() {
                        self.deliver(shard, vec![Output::Send { to, at, message }]);
                        continue;
                    }
                    let input = Input::Peer {
                        from: shard,
                        at,
                        message,
                    };
                    match inboxes.iter_mut().find(|(s, _)| *s == to) {
                        Some((_, inbox)) => inbox.push(input),
                        None => inboxes.push_back((to, vec![input])),
                    }
                }
            };
            let left = match batches <= MAX_BATCHES_HERE {
                true => glass.handle_here(inputs, &mut send),
                false => Err(inputs),
            };
            for input in left.err().into_iter().flatten() {
                // If it stopped since, dropping the message says so.
                let _ = mailbox.send(Mail::Input(input));
            }
        }
    }

    /// Must be called before anybody does something else with the log of a shard than to add to its end. See
    /// [`Journal::release`].
    pub fn release_log(&self, shard: ShardId) -> Result<(), StorageError> {
        self.journal.iter().try_for_each(|j| j.release(shard))
    }

    /// Sends what a shard has to say.
    fn deliver(&self, from: ShardId, outputs: Vec<Output<ReplyTo>>) {
        let places = self.read();
        for output in outputs {
            match output {
                Output::Reply { to, result } => to.reply(result),
                Output::Forward {
                    to,
                    reply_to,
                    transaction,
                } => {
                    self.note_crowd(from);
                    reply_to.goes_to(to);
                    places[usize::from(to.0)].commit(to, transaction, reply_to);
                }
                Output::Send { to, at, message } => {
                    let place = &places[usize::from(to.0)];
                    match &place.at {
                        At::Node(link) => link.send(Frame::Peer {
                            from,
                            to,
                            at,
                            message,
                        }),
                        _ => place.send(Input::Peer { from, at, message }),
                    }
                }
            }
        }
    }

    /// Tells every other shard that one of this node has stopped.
    fn stopped(&self, shard: ShardId) {
        let mut places = self.write();
        let place = &mut places[usize::from(shard.0)];
        if !matches!(place.at, At::Here(_)) {
            return; // It is running on another node by now.
        }
        place.is_running = false;
        tell(&places, shard, false);
        for link in &self.links {
            link.send(Frame::Stopped(shard));
        }
    }

    /// Stops all shards of this node for good, because another one has them.
    pub fn stop(&self, reason: &str) {
        for place in self.write().iter_mut() {
            if place.stop() {
                place.failure.get_or_insert_with(|| reason.into());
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
        let mut places = self.write();
        disconnect(&mut places, link);
        if self.is_closed.load(Ordering::SeqCst) {
            return;
        }
        let running = (0..).map(ShardId).zip(places.iter());
        let running = running.filter(|(_, p)| p.is_running && matches!(p.at, At::Here(_)));
        let running = running.map(|(shard, place)| (shard, place.epoch));
        let _ = outgoing.send(Frame::Running(running.collect()));
        let members = known_members(&places);
        if !members.is_empty() {
            let _ = outgoing.send(Frame::Members(members));
        }
        link.set(Some((outgoing, keep)));
    }

    /// Must be called when a connection has ended. Does nothing if there is a newer one.
    pub fn disconnected(&self, link: &Arc<Link>, outgoing: &UnboundedSender<Frame>) {
        let mut places = self.write();
        if link.uses(outgoing) {
            disconnect(&mut places, link);
        }
    }

    pub fn is_closed(&self) -> bool {
        self.is_closed.load(Ordering::SeqCst)
    }

    /// Ends all connections for good. Whoever waits for an answer from another node hears that there
    /// won't be one.
    pub fn close(&self) {
        let mut places = self.write();
        self.is_closed.store(true, Ordering::SeqCst);
        for link in &self.links {
            disconnect(&mut places, link);
        }
    }

    /// Another node has said which shards run there, and their epochs.
    ///
    /// Like the next two, this does nothing if it comes from a connection that has been replaced.
    /// What an old one still brings says nothing about now.
    pub fn running_on(
        &self,
        link: &Arc<Link>,
        connection: &UnboundedSender<Frame>,
        shards: &[(ShardId, Epoch)],
    ) {
        let mut places = self.write();
        if !link.uses(connection) {
            return;
        }
        for (shard, epoch) in shards {
            let Some(place) = places.get_mut(usize::from(shard.0)) else {
                continue;
            };
            if !place.may_run_on(link.node, *epoch) {
                let (node, shard) = (link.node, shard.0);
                eprintln!("node {node} also has shard {shard}, but that copy is ignored");
                continue;
            }
            if matches!(place.at, At::Here(_)) && place.copy.is_none() {
                // The files here are from before the shard moved. Its actor stops, because this drops
                // its mailbox.
                eprintln!(
                    "shard {} stops, because node {} has a newer one",
                    shard.0, link.node
                );
            }
            let was_running = std::mem::replace(&mut place.is_running, true);
            place.at = At::Node(link.clone());
            place.epoch = *epoch;
            if was_running {
                // It must have stopped in between, and the news of that may come too late.
                tell(&places, *shard, false);
            }
            tell(&places, *shard, true);
        }
    }

    /// Finds a shard that a node says it has with some epoch, although it is here or on a third node
    /// with the same one. Two nodes with the same shard would each take payments that the other one
    /// doesn't know. If the epochs differ, it is clear which one is right.
    pub fn conflict(&self, node: u16, shards: &[(ShardId, Epoch)]) -> Option<ShardId> {
        let places = self.read();
        let is_wrong = |(shard, epoch): &&(ShardId, Epoch)| {
            let place = places.get(usize::from(shard.0));
            place.is_none_or(|p| p.epoch == *epoch && !p.may_run_on(node, *epoch))
        };
        shards.iter().find(is_wrong).map(|(shard, _)| *shard)
    }

    pub fn stopped_on(
        &self,
        link: &Arc<Link>,
        connection: &UnboundedSender<Frame>,
        shard: ShardId,
    ) {
        let mut places = self.write();
        let place = places.get_mut(usize::from(shard.0));
        if let Some(place) = place.filter(|p| link.uses(connection) && p.is_on(link)) {
            place.is_running = false;
            tell(&places, shard, false);
        }
    }

    pub fn message_from(
        &self,
        link: &Arc<Link>,
        connection: &UnboundedSender<Frame>,
        from: ShardId,
        to: ShardId,
        at: Time,
        message: PeerMessage,
    ) {
        let places = self.read();
        if link.uses(connection)
            && places
                .get(usize::from(from.0))
                .is_some_and(|p| p.is_on(link))
            && let Some(place) = places.get(usize::from(to.0))
        {
            place.send(Input::Peer { from, at, message });
        }
    }

    /// Handles a request of another node.
    pub fn request(&self, shard: ShardId, request: Request, responder: Responder) {
        if let Request::Read(question) = &request
            && let Some(answer) = self.answer_here(shard, question)
        {
            responder.respond(Response::Read(Ok(answer)));
            return;
        }
        let input = match request {
            Request::Commit(transaction) => Input::Commit {
                reply_to: ReplyTo::Node(responder),
                transaction,
            },
            Request::Read(Question::Tables(until)) => {
                respond_to(Tables { until }, Answer::Tables, responder)
            }
            Request::Read(Question::HoldsHaveEnded) => {
                respond_to(HoldsHaveEnded, |()| Answer::HoldsHaveEnded, responder)
            }
            Request::Read(Question::EndsBefore(at)) => {
                respond_to(EndsBefore(at), |()| Answer::EndsBefore, responder)
            }
            Request::Read(Question::Size(tables)) => {
                respond_to(Size(tables), Answer::Size, responder)
            }
            Request::Read(Question::Scan(scan)) => respond_to(scan, Answer::Scan, responder),
            Request::Clock => {
                Input::Clock(Box::new(move |at| responder.respond(Response::Clock(at))))
            }
            Request::End(at) => Input::End {
                at,
                tell: Box::new(move |end| responder.respond(Response::End(end.into()))),
            },
            Request::Change(change) => {
                let places = self.read();
                let place = places.get(usize::from(shard.0));
                if let Some(copy) = place.and_then(|p| p.copy.as_ref()) {
                    let _ = copy.send(Mail::Change(change, responder));
                }
                return;
            }
            Request::Move(_) | Request::Places => unreachable!("these are not for a shard"),
        };
        // If the shard isn't here, dropping the responder says so.
        if let Some(place) = self.read().get(usize::from(shard.0)) {
            place.send(input);
        }
    }

    /// Answers a question of another node on this thread, if that is quick. Otherwise the shard has to do it.
    fn answer_here(&self, shard: ShardId, question: &Question) -> Option<Answer> {
        match question {
            Question::Tables(until) => {
                let scope = Tables { until: *until }.scope();
                let tables = |state: &State, _| state.tables().clone();
                self.look_at(shard, &scope, tables).ok().map(Answer::Tables)
            }
            // One that must not pause could keep this thread for long.
            Question::Scan(scan) if scan.can_stop() => {
                let look = |state: &State, at| {
                    let scans = [(scan, state, at)];
                    // The connection must outlive a bug in this. The shard finds it again.
                    let run = || Running::run_all(scans, &Pace::strict_time(LOOKING_TIME));
                    catch_unwind(AssertUnwindSafe(run)).ok()
                };
                match self.look_at(shard, &scan.scope(), look).ok()?? {
                    Ok(mut parts) => parts.pop().map(|part| Answer::Scan(Ok(part))),
                    // Among others, it may take too long.
                    Err(_) => None,
                }
            }
            // The others also ask about what the shard is just doing.
            Question::Scan(_)
            | Question::Size(_)
            | Question::HoldsHaveEnded
            | Question::EndsBefore(_) => None,
        }
    }

    /// The shard that should coordinate a transaction. One on this node saves the way to another one and back.
    ///
    /// If clients of several nodes want the same rows, it is the shard of the first one again. Then transactions that have
    /// these rows in the same order wait for each other in one place.
    pub fn coordinator(&self, transaction: &Transaction) -> ShardId {
        let places = self.read();
        let count = u16::try_from(places.len()).ok().and_then(ShardCount::new);
        let count = count.expect("that many shards");
        let first = transaction.coordinator(count);
        let is_here = |shard: &ShardId| {
            let place = &places[usize::from(shard.0)];
            place.is_running && matches!(place.at, At::Here(_))
        };
        if is_here(&first) {
            return first;
        }
        let some = transaction.writes.iter().take(MAX_WRITES_HERE);
        let here = some.map(|w| w.shard(count)).find(is_here);
        let is_free = |shard: &ShardId| {
            let until = self.crowded[usize::from(shard.0)].load(Ordering::Relaxed);
            until == 0 || self.started.elapsed().as_millis() as u64 >= until
        };
        here.filter(is_free).unwrap_or(first)
    }

    /// Notes that others got in the way of a transaction that this shard has coordinated.
    fn note_crowd(&self, shard: ShardId) {
        let until = (self.started.elapsed() + CROWDED).as_millis() as u64;
        self.crowded[usize::from(shard.0)].store(until, Ordering::Relaxed);
    }

    /// Commits a transaction on the shard that must coordinate it. If the shard has stopped,
    /// `reply_to` is dropped without an answer.
    ///
    /// If this thread `can_wait` for the disk, and does nothing for anybody else, it may commit the transaction itself.
    /// That saves waking up the actor and being woken up.
    pub fn commit(
        &self,
        shard: ShardId,
        transaction: Transaction,
        reply_to: ReplyTo,
        can_wait: bool,
    ) {
        let places = self.read();
        let place = &places[usize::from(shard.0)];
        let count = u16::try_from(places.len()).ok().and_then(ShardCount::new);
        let count = count.expect("that many shards");
        let is_here = |shard: ShardId| places[usize::from(shard.0)].here().is_some();
        let is_large = transaction.len() >= MIN_LARGE && can_wait && self.journal.is_some();
        let is_small = transaction.len() <= MAX_WRITES_HERE;
        if (is_large || is_small && (can_wait || self.journal.is_some()))
            && is_here(shard)
            && (transaction.writes.iter()).all(|w| is_here(w.shard(count)))
        {
            let shards = (transaction.writes.iter()).map(|w| w.shard(count));
            let shards: BTreeSet<_> = shards.chain([shard]).collect();
            let is_across = shards.len() > 1;
            if is_large && is_across {
                // Its shards work on it side by side, if none of them has something else to do. Without that, several clients
                // with large transactions would take the shards from each other, and the actors would never get a turn for
                // what others want.
                drop(places);
                let job = Job {
                    shards,
                    coordinator: shard,
                    reply_to,
                    transaction,
                };
                for job in self.commit_together(vec![job], false) {
                    self.give(job);
                }
                return;
            }
            let is_combined =
                is_small && self.journal.is_some() && self.combiner.wants(shards.len());
            if is_small && (can_wait || is_combined) {
                drop(places); // The answers need it again.
                let job = Job {
                    shards,
                    coordinator: shard,
                    reply_to,
                    transaction,
                };
                if is_combined {
                    self.combine(job, can_wait);
                    return;
                }
                let left = match is_across && self.journal.is_some() {
                    true => self.commit_together(vec![job], false),
                    false => vec![job],
                };
                for job in left {
                    let input = Input::Commit {
                        reply_to: job.reply_to,
                        transaction: job.transaction,
                    };
                    self.commit_here(shard, input);
                }
                return;
            }
        }
        place.commit(shard, transaction, reply_to);
    }

    /// Asks a shard. If it has stopped, `on_answer` is dropped.
    pub fn ask<Q: Ask>(
        &self,
        shard: ShardId,
        question: Q,
        on_answer: impl FnOnce(Result<Q::Answer, ReadFailure>) + Send + Sync + 'static,
    ) {
        let place = &self.read()[usize::from(shard.0)];
        match &place.at {
            At::Node(link) => {
                let question = match question.into_question() {
                    Ok(question) => question,
                    Err(answer) => return on_answer(Ok(answer)),
                };
                let on_response = move |response| {
                    if let Response::Read(answer) = response {
                        on_answer(match answer {
                            Ok(answer) => Q::from_answer(answer).ok_or_else(|| {
                                ReadFailure::Remote("it answered another question".into())
                            }),
                            Err(ReadError::Stopped(shard)) => Err(ReadFailure::Stopped(shard)),
                            Err(ReadError::Failed(message)) => Err(ReadFailure::Remote(message)),
                        });
                    }
                };
                link.ask(shard, Request::Read(question), Box::new(on_response));
            }
            _ => place.send(read_input(question, on_answer)),
        }
    }

    /// Looks at some shards at the same moment, without waiting for anything. If that isn't possible, they have to be
    /// [asked](Self::ask).
    ///
    /// None of them can do anything until `read` returns.
    pub fn look<R>(
        &self,
        shards: &[(ShardId, Scope)],
        read: impl FnOnce(&[(&State, Option<Time>)]) -> R,
    ) -> Result<R, CantLook> {
        let places = self.read();
        // First of all, because it's no use to try again if one of them can't be looked at.
        let windows = shards.iter().map(|(shard, _)| window_of(&places, *shard));
        let windows: Vec<_> = windows.collect::<Option<_>>().ok_or(CantLook::Ever)?;
        let views = windows.iter().map(|window| window.look());
        let views: Vec<_> = views.collect::<Option<_>>().ok_or(CantLook::Now)?;
        let states = views.iter().zip(shards);
        let states = states.map(|(view, (_, scope))| view.settled(scope));
        let states: Vec<_> = states.collect::<Option<_>>().ok_or(CantLook::Now)?;
        Ok(read(&states))
    }

    /// The same for a single shard.
    pub fn look_at<R>(
        &self,
        shard: ShardId,
        scope: &Scope,
        read: impl FnOnce(&State, Option<Time>) -> R,
    ) -> Result<R, CantLook> {
        let places = self.read();
        let window = window_of(&places, shard).ok_or(CantLook::Ever)?;
        let view = window.look().ok_or(CantLook::Now)?;
        let (state, confirmed) = view.settled(scope).ok_or(CantLook::Now)?;
        Ok(read(state, confirmed))
    }

    /// The time of now for a snapshot of all shards, if they are all here and can be looked at.
    pub fn look_at_clocks(&self) -> Result<Time, CantLook> {
        let places = self.read();
        let clock = |place: &Place| {
            let window = place.window().ok_or(CantLook::Ever)?;
            let view = window.look().ok_or(CantLook::Now)?;
            view.seen().ok_or(CantLook::Now)
        };
        places
            .iter()
            .map(clock)
            .try_fold(Time::ZERO, |latest, at| Ok(latest.max(at?)))
    }

    /// Up to where the file of a shard's log can be read, if the shard runs here, or has since the node started. After that,
    /// the file can have reserved space. `None` if it has no such space.
    pub fn log_end(&self, shard: ShardId) -> Option<u64> {
        let places = self.read();
        let glass = places.get(usize::from(shard.0))?.glass.as_ref()?;
        Some(glass.log_end())
    }

    /// Looks at the clock of a shard, see [`Shard::seen`]. If that isn't possible, it has to be [asked](Self::clock).
    pub fn seen(&self, shard: ShardId) -> Option<Time> {
        window_of(&self.read(), shard)?.look()?.seen()
    }

    /// To wait until a shard that is busy lets others look for a moment. `None` if one can never look at it.
    pub fn wait_to_look(&self, shard: ShardId) -> Option<Looker> {
        let places = self.read();
        let place = places.get(usize::from(shard.0))?;
        Some(Looker::new(place.window_to_keep()?))
    }

    /// Asks a shard for its clock. If it has stopped, `tell` is dropped.
    pub fn clock(&self, shard: ShardId, tell: impl FnOnce(Time) + Send + Sync + 'static) {
        let place = &self.read()[usize::from(shard.0)];
        match &place.at {
            At::Node(link) => {
                let on_response = move |response| {
                    if let Response::Clock(at) = response {
                        tell(at);
                    }
                };
                link.ask(shard, Request::Clock, Box::new(on_response));
            }
            _ => place.send(Input::Clock(Box::new(tell))),
        }
    }

    /// Asks a shard where its log ends once it has every record up to a time. See [`Input::End`]. If the
    /// shard has stopped, `tell` is dropped.
    pub fn end(&self, shard: ShardId, at: Time, tell: impl FnOnce(LogEnd) + Send + Sync + 'static) {
        let place = &self.read()[usize::from(shard.0)];
        match &place.at {
            At::Node(link) => {
                let on_response = move |response| {
                    if let Response::End(end) = response {
                        tell(end);
                    }
                };
                link.ask(shard, Request::End(at), Box::new(on_response));
            }
            _ => place.send(Input::End {
                at,
                tell: Box::new(move |end| tell(end.into())),
            }),
        }
    }

    /// Whether a shard is on this node and has failed. One that only stops to move has not.
    pub fn has_failed(&self, shard: ShardId) -> bool {
        let places = self.read();
        let place = places.get(usize::from(shard.0));
        place.is_some_and(|p| p.failure.is_some() && matches!(p.at, At::Here(_)))
    }

    /// Whether a shard is on this node.
    pub fn has(&self, shard: ShardId) -> bool {
        let places = self.read();
        let place = places.get(usize::from(shard.0));
        place.is_some_and(|p| matches!(p.at, At::Here(_)))
    }

    /// Whether a shard is on this node and hasn't failed.
    pub fn runs_here(&self, shard: ShardId) -> bool {
        let places = self.read();
        let place = places.get(usize::from(shard.0));
        place.is_some_and(|p| p.is_running && matches!(p.at, At::Here(_)))
    }

    /// Whether a shard has already run with this epoch or a later one, as far as this node knows.
    pub fn is_past(&self, shard: ShardId, epoch: Epoch) -> bool {
        self.read()[usize::from(shard.0)].epoch >= epoch
    }

    /// The other node that has a shard, as far as this one knows.
    pub fn node_of(&self, shard: ShardId) -> Option<Arc<Link>> {
        match &self.read().get(usize::from(shard.0))?.at {
            At::Node(link) => Some(link.clone()),
            _ => None,
        }
    }

    /// Where each shard is. `own` is the number of this node.
    pub fn list(&self, own: u16) -> Vec<Whereabouts> {
        let places = self.read();
        let list = places.iter().map(|place| {
            let node = match &place.at {
                At::Here(_) => Some(own),
                At::Node(link) => Some(link.node),
                At::Unknown => None,
            };
            Whereabouts {
                node,
                is_running: place.is_running,
                copies: place.members.as_ref().map(|m| m.copies.clone()),
            }
        });
        list.collect()
    }

    /// Why a shard doesn't answer, if that is known.
    pub fn failure(&self, shard: ShardId) -> Option<String> {
        let place = &self.read()[usize::from(shard.0)];
        match &place.at {
            At::Here(_) => place.failure.clone(),
            At::Node(link) if link.is_up() => None,
            _ if place.failure.is_some() => place.failure.clone(),
            _ if place.copy.is_some() => Some(
                "too few of the nodes with a copy can be reached, or they are choosing a leader"
                    .into(),
            ),
            At::Node(link) => Some(format!("node {} can't be reached", link.node)),
            At::Unknown => Some("no node that can be reached has it".into()),
        }
    }
}

fn known_members(places: &[Place]) -> Vec<(ShardId, Members)> {
    let places = (0..).map(ShardId).zip(places);
    let known = places.filter_map(|(shard, place)| Some((shard, place.members.clone()?)));
    known.collect()
}

/// Ends the connection to a node, and tells the shards here that those of the node are away.
fn disconnect(places: &mut [Place], link: &Arc<Link>) {
    link.set(None);
    for index in 0..places.len() {
        if places[index].is_running && places[index].is_on(link) {
            places[index].is_running = false;
            tell(places, ShardId(index as u16), false);
        }
    }
}

fn read_input<Q: Ask>(
    question: Q,
    on_answer: impl FnOnce(Result<Q::Answer, ReadFailure>) + Send + Sync + 'static,
) -> Input<ReplyTo> {
    Input::Read {
        scope: question.scope(),
        run: question.read(on_answer),
    }
}

/// See [`Place::window`].
fn window_of(places: &[Place], shard: ShardId) -> Option<&dyn Window> {
    places.get(usize::from(shard.0))?.window()
}

/// Answers a question of another node. `wrap` makes the answer to `Q` an [`Answer`].
fn respond_to<Q: Ask>(
    question: Q,
    wrap: fn(Q::Answer) -> Answer,
    responder: Responder,
) -> Input<ReplyTo> {
    read_input(question, move |answer| {
        let answer = answer.map(wrap).map_err(|e| match e {
            ReadFailure::Stopped(shard) => ReadError::Stopped(shard),
            ReadFailure::Remote(e) => ReadError::Failed(e),
        });
        responder.respond(Response::Read(answer));
    })
}

/// Why [`Places::look`] hasn't looked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CantLook {
    /// One of the shards is busy, or holds something that the read has to wait for.
    Now,
    /// One of them has stopped, is on another node, or has copies there.
    Ever,
}

/// A shard that its actor shares with short reads.
///
/// The actor has it for itself while it changes something. At all other times, also while it waits for the disk or reads,
/// the thread that wants to know something can look for itself. That saves two thread switches, which take longer than
/// most reads.
///
/// A client whose thread has nothing else to do can also make a small change itself while the actor sleeps, see
/// [`Places::commit_here`].
struct Shared<S> {
    inside: RwLock<Inside<S>>,
    /// Not while the actor waits for messages. Once it has stopped, it stays awake.
    is_awake: AtomicBool,
    /// Whether the actor wakes up by itself after a while, so that it can send messages again.
    has_timeout: AtomicBool,
    /// How many messages about other shards the actor hasn't handled yet.
    news: AtomicUsize,
    /// How many threads wait for the turn although the actor may be awake.
    wanted: AtomicUsize,
    /// Set by the actor in its last turn, also if that ends with a failure.
    has_stopped: AtomicBool,
    /// One batch after the other.
    turn: Mutex<Option<StorageError>>,
    /// The reads that go on later. If they were in the shard, the actor would have to lock it for each.
    paused: Mutex<VecDeque<Rest>>,
    /// Up to where the log is on disk. The file can be longer.
    log_end: AtomicU64,
    lookers: Lookers,
}

/// Those who wait to look at a shard that makes a large change.
///
/// The actor makes that in steps. It would lock the shard again before anybody else has noticed that it is free, so it waits for
/// them for a moment.
#[derive(Default)]
struct Lookers {
    /// How many wait, or look right now.
    count: AtomicUsize,
    /// Tells them that the shard is free.
    is_free: Notify,
}

/// The longest time that a shard waits between two steps for those who want to look.
const LET_LOOK: Duration = Duration::from_micros(300);

impl Lookers {
    /// Must be called when the shard isn't locked. Waits for them only if there `is_more` to do at once that takes long.
    /// Otherwise they can look anyway, or wait for something that the shard has yet to hear.
    fn let_look(&self, is_more: bool) {
        if self.count.load(Ordering::SeqCst) == 0 {
            return;
        }
        self.is_free.notify_waiters();
        if !is_more {
            return;
        }
        let start = Instant::now();
        while self.count.load(Ordering::SeqCst) > 0 && start.elapsed() < LET_LOOK {
            thread::yield_now();
        }
    }
}

/// Somebody who waits for a shard to be free. See [`Places::wait_to_look`].
pub(crate) struct Looker(Arc<dyn Window>);

impl Looker {
    fn new(window: Arc<dyn Window>) -> Self {
        window.lookers().count.fetch_add(1, Ordering::SeqCst);
        Self(window)
    }

    /// Ends when the shard is free for a moment, which can also be never. After that, this must be dropped as soon as possible.
    pub async fn is_free(&self) {
        self.0.lookers().is_free.notified().await;
    }
}

impl Drop for Looker {
    fn drop(&mut self) {
        self.0.lookers().count.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Inside<S> {
    /// `None` once the actor has stopped.
    shard: Option<Shard<S, ReplyTo>>,
    /// Not while the actor changes something, and never again if that failed, because then the state can be ahead of the
    /// disk.
    is_clear: bool,
}

/// A shard that others can look at.
trait Window: Send + Sync {
    /// Returns nothing if the actor is busy, or has stopped.
    fn look(&self) -> Option<Box<dyn View + '_>>;

    fn lookers(&self) -> &Lookers;
}

/// A [`Shared`] with any storage.
trait Glass: Window {
    /// See [`Places::log_end`].
    fn log_end(&self) -> u64;

    /// Handles a batch on this thread, which waits for the disk. Gives the messages back if the actor has to do it. After
    /// that, the actor may [need a nudge](Self::needs_nudge).
    fn handle_here(
        &self,
        inputs: Vec<Input<ReplyTo>>,
        send: &mut dyn FnMut(Vec<Output<ReplyTo>>),
    ) -> Result<(), Vec<Input<ReplyTo>>>;

    /// Takes the turn for transactions across shards, see `src/together.rs`. If it `can_wait`, an awake actor lets go of it
    /// after its batch. Otherwise the actor must be asleep. Returns nothing if the actor has [news](Self::expect_news), or stops.
    fn take_part(&self, can_wait: bool) -> Option<Box<dyn Taken + '_>>;

    /// Must be called before each message to the actor that [is news](is_news). Nobody else takes a turn until the actor has
    /// handled it. Otherwise a client could overtake it, and be refused because of a shard that runs again.
    fn expect_news(&self);

    /// Whether the actor sleeps although it has something to do, or something to wait for.
    fn needs_nudge(&self) -> bool;
}

/// As long as this is there, the actor can't change the shard. If another copy may lead by now, there is nothing to see. So whoever
/// looks at several shards must have all views before asking the first of them.
trait View {
    /// See [`Shard::settled`].
    fn settled(&self, scope: &Scope) -> Option<(&State, Option<Time>)>;

    /// See [`Shard::seen`].
    fn seen(&self) -> Option<Time>;
}

impl<S: Storage + Send + Sync> Window for Shared<S> {
    fn look(&self) -> Option<Box<dyn View + '_>> {
        // Only a bug in the actor poisons it.
        let inside = self.inside.try_read().ok()?;
        (inside.is_clear && inside.shard.is_some()).then(|| Box::new(inside) as _)
    }

    fn lookers(&self) -> &Lookers {
        &self.lookers
    }
}

impl<S: Storage + Send + Sync> Glass for Shared<S> {
    fn log_end(&self) -> u64 {
        self.log_end.load(Ordering::SeqCst)
    }

    fn handle_here(
        &self,
        inputs: Vec<Input<ReplyTo>>,
        send: &mut dyn FnMut(Vec<Output<ReplyTo>>),
    ) -> Result<(), Vec<Input<ReplyTo>>> {
        let Some(mut turn) = self.try_turn() else {
            return Err(inputs);
        };
        if let Err(e) = self.handle(inputs, send) {
            *turn = Some(e);
        }
        Ok(())
    }

    fn take_part(&self, can_wait: bool) -> Option<Box<dyn Taken + '_>> {
        let turn = match can_wait {
            true => self.wait_for_turn()?,
            false => self.try_turn()?,
        };
        Some(Box::new(Turned {
            shared: self,
            turn,
            worked: Worked {
                shared: self,
                unwritten: Mutex::new(None),
            },
            old: Vec::new(),
            locked: None,
            ready: Vec::new(),
        }))
    }

    fn expect_news(&self) {
        self.news.fetch_add(1, Ordering::SeqCst);
    }

    fn needs_nudge(&self) -> bool {
        if self.is_awake.load(Ordering::SeqCst) {
            return false; // It looks for itself before it sleeps.
        }
        // The actor has to notice an error or a panic, too.
        match self.turn.try_lock() {
            Ok(turn) if turn.is_none() => {}
            Err(TryLockError::WouldBlock) => {} // Whoever has the turn looks again after it.
            _ => return true,
        }
        let Ok(inside) = self.inside.read() else {
            return true;
        };
        let has_to_wait = !self.has_timeout.load(Ordering::SeqCst);
        let needs_actor =
            |shard: &Shard<S, ReplyTo>| shard.has_work() || shard.is_waiting() && has_to_wait;
        !inside.is_clear || self.is_reading() || inside.shard.as_ref().is_some_and(needs_actor)
    }
}

/// A shard whose turn a client's thread has.
trait Taken: Member<ReplyTo> {
    /// Does what can wait until the client has its answer.
    fn finish(&mut self);

    /// Lets the actor know of an error.
    fn fail(&mut self, e: StorageError);
}

struct Turned<'a, S> {
    shared: &'a Shared<S>,
    turn: Turn<'a>,
    worked: Worked<'a, S>,
    /// What is on disk now.
    old: Vec<Entry>,
    locked: Option<RwLockWriteGuard<'a, Inside<S>>>,
    /// The reads that have waited for something in this batch.
    ready: Vec<ReadFn>,
}

/// A shard whose turn somebody has, for the threads that help.
struct Worked<'a, S> {
    shared: &'a Shared<S>,
    unwritten: Mutex<Option<Unwritten<S>>>,
}

impl<S> Worked<'_, S> {
    fn unwritten(&self) -> MutexGuard<'_, Option<Unwritten<S>>> {
        let unwritten = self.unwritten.lock();
        unwritten.unwrap_or_else(PoisonError::into_inner)
    }
}

impl<S: Storage + Send + Sync> Hand<ReplyTo> for Worked<'_, S> {
    fn change(
        &self,
        f: &mut dyn FnMut(&mut dyn Direct<ReplyTo>) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        self.shared.change(|shard| f(shard.change()))
    }

    fn unwritten(&self) -> Result<(u64, Vec<u8>), StorageError> {
        let unwritten = self.shared.change(|shard| Ok(shard.end_batch()))?;
        Ok(self.unwritten().insert(unwritten).new_frames())
    }
}

impl<S: Storage + Send + Sync> Member<ReplyTo> for Turned<'_, S> {
    fn handle(
        &mut self,
        inputs: Vec<Input<ReplyTo>>,
        is_member: &dyn Fn(ShardId) -> bool,
    ) -> Result<Vec<Output<ReplyTo>>, StorageError> {
        self.shared
            .change(|shard| shard.handle_part(inputs, now(), is_member))
    }

    fn change(
        &mut self,
        f: &mut dyn FnMut(&mut dyn Direct<ReplyTo>) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        self.worked.change(f)
    }

    fn hand(&self) -> Option<&dyn Hand<ReplyTo>> {
        Some(&self.worked)
    }

    fn unwritten(&mut self) -> Result<(u64, Vec<u8>), StorageError> {
        Hand::unwritten(&self.worked)
    }

    fn write(&mut self, offset: u64, bytes: &[u8]) -> Result<(), StorageError> {
        let mut unwritten = self.worked.unwritten();
        let unwritten = unwritten.as_mut().expect("it was asked for");
        unwritten.write_frames(offset, bytes)
    }

    fn lock(&mut self) {
        let inside = self.shared.inside.write();
        self.locked = Some(inside.expect("only a bug can poison it"));
    }

    fn confirm(&mut self) -> Vec<Output<ReplyTo>> {
        let inside = self.locked.as_mut().expect("it is locked");
        let shard = inside.shard.as_mut().expect("the actor still runs");
        let unwritten = self.worked.unwritten().take();
        self.old = shard.written(unwritten.expect("it was asked for"));
        let (outputs, ready) = shard.confirm_changes();
        let end = shard.position().offset;
        self.shared.log_end.store(end, Ordering::SeqCst);
        self.ready = ready;
        outputs
    }

    fn unlock(&mut self) {
        self.locked = None;
    }
}

impl<S: Storage + Send + Sync> Taken for Turned<'_, S> {
    fn finish(&mut self) {
        self.old = Vec::new();
        self.shared.read(std::mem::take(&mut self.ready));
        if let Err(e) = self.shared.maintain() {
            *self.turn = Some(e);
        }
    }

    fn fail(&mut self, e: StorageError) {
        self.locked = None;
        // It can be ahead of the disk, so nobody may look at it any more.
        if let Ok(mut inside) = self.shared.inside.write() {
            inside.is_clear = false;
        }
        *self.turn = Some(e);
    }
}

impl<'a> Member<ReplyTo> for Box<dyn Taken + 'a> {
    fn handle(
        &mut self,
        inputs: Vec<Input<ReplyTo>>,
        is_member: &dyn Fn(ShardId) -> bool,
    ) -> Result<Vec<Output<ReplyTo>>, StorageError> {
        (**self).handle(inputs, is_member)
    }
    fn change(
        &mut self,
        f: &mut dyn FnMut(&mut dyn Direct<ReplyTo>) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        (**self).change(f)
    }
    fn hand(&self) -> Option<&dyn Hand<ReplyTo>> {
        (**self).hand()
    }
    fn unwritten(&mut self) -> Result<(u64, Vec<u8>), StorageError> {
        (**self).unwritten()
    }
    fn write(&mut self, offset: u64, bytes: &[u8]) -> Result<(), StorageError> {
        (**self).write(offset, bytes)
    }
    fn lock(&mut self) {
        (**self).lock();
    }
    fn confirm(&mut self) -> Vec<Output<ReplyTo>> {
        (**self).confirm()
    }
    fn unlock(&mut self) {
        (**self).unlock();
    }
}

/// Wakes the actor when it is dropped, if that is needed.
struct Nudge {
    mailbox: Sender<Mail>,
    glass: Arc<dyn Glass>,
}

impl Drop for Nudge {
    fn drop(&mut self) {
        if self.glass.needs_nudge() {
            let _ = self.mailbox.send(Mail::Nudge);
        }
    }
}

impl<S: Storage> View for RwLockReadGuard<'_, Inside<S>> {
    fn settled(&self, scope: &Scope) -> Option<(&State, Option<Time>)> {
        self.shard.as_ref()?.settled(scope)
    }

    fn seen(&self) -> Option<Time> {
        self.shard.as_ref().and_then(Shard::seen)
    }
}

/// The actor's end of a [`Shared`]. The shard is gone when this is dropped, and its files are closed.
struct Owned<S>(Arc<Shared<S>>);

impl<S: Storage> Owned<S> {
    fn new(shard: Shard<S, ReplyTo>) -> Self {
        let log_end = shard.position().offset;
        let inside = Inside {
            shard: Some(shard),
            is_clear: true,
        };
        Self(Arc::new(Shared {
            inside: RwLock::new(inside),
            is_awake: AtomicBool::new(true),
            has_timeout: AtomicBool::new(false),
            news: AtomicUsize::new(0),
            turn: Mutex::new(None),
            paused: Mutex::default(),
            wanted: AtomicUsize::new(0),
            has_stopped: AtomicBool::new(false),
            log_end: AtomicU64::new(log_end),
            lookers: Lookers::default(),
        }))
    }
}

impl<S: Storage> Shared<S> {
    /// Does something to the shard while nobody looks.
    fn change<R>(
        &self,
        f: impl FnOnce(&mut Shard<S, ReplyTo>) -> Result<R, StorageError>,
    ) -> Result<R, StorageError> {
        let mut inside = self.inside.write().expect("only a bug can poison it");
        inside.is_clear = false;
        let result = f(inside.shard.as_mut().expect("the actor still runs"))?;
        inside.is_clear = true;
        if let Some(position) = inside.shard.as_ref().and_then(Shard::synced) {
            self.log_end.store(position.offset, Ordering::SeqCst);
        }
        Ok(result)
    }

    /// Answers some reads. Others can look at the shard meanwhile.
    fn read(&self, reads: Vec<ReadFn>) {
        if reads.is_empty() {
            return;
        }
        let rest: Vec<_> = self.get(|shard| {
            let read = |read| shard::read(shard.state(), read, &Pace::time(READING_TIME));
            reads.into_iter().filter_map(read).collect()
        });
        self.paused().extend(rest);
    }

    /// Goes on with the read that has paused for the longest time.
    fn read_on(&self, pace: &Pace) {
        let next = self.paused().pop_front();
        if let Some(Rest(read)) = next {
            let rest = self.get(|shard| shard::read(shard.state(), read, pace));
            self.paused().extend(rest);
        }
    }

    fn paused(&self) -> MutexGuard<'_, VecDeque<Rest>> {
        self.paused.lock().expect("only a bug can poison it")
    }

    fn is_reading(&self) -> bool {
        !self.paused().is_empty()
    }

    fn get<R>(&self, f: impl FnOnce(&Shard<S, ReplyTo>) -> R) -> R {
        let inside = self.inside.read().expect("only a bug can poison it");
        f(inside.shard.as_ref().expect("the actor still runs"))
    }

    /// Handles some messages with one disk sync. Only for who has the turn.
    fn handle(
        &self,
        inputs: Vec<Input<ReplyTo>>,
        send: &mut dyn FnMut(Vec<Output<ReplyTo>>),
    ) -> Result<(), StorageError> {
        // While the shard is locked for a change, nobody can look at it, and whoever wants to sends another message. So it
        // isn't locked for those.
        let inputs = match self.get(|shard| shard.take_in_reads(inputs, now())) {
            Ok(reads) => {
                self.read(reads);
                return Ok(());
            }
            Err(inputs) => inputs,
        };
        self.batch(|shard| shard.handle_unwritten(inputs, now()), send)
    }

    /// The same for a message about many rows. It can become a [job](Shard::has_job).
    fn begin(
        &self,
        input: Input<ReplyTo>,
        send: &mut dyn FnMut(Vec<Output<ReplyTo>>),
    ) -> Result<(), StorageError> {
        let ready = Ready::new(input, self.get(Shard::shard_count));
        self.batch(|shard| shard.begin_unwritten(ready, now()), send)
    }

    /// Makes a batch with one disk sync.
    fn batch(
        &self,
        work: impl FnOnce(&mut Shard<S, ReplyTo>) -> Result<Unwritten<S>, StorageError>,
        send: &mut dyn FnMut(Vec<Output<ReplyTo>>),
    ) -> Result<(), StorageError> {
        // Those who get an answer can look at the shard again at once.
        let (mut unwritten, outputs, early) = self.change(|shard| {
            let unwritten = work(shard)?;
            if !unwritten.is_empty() {
                return Ok((Some(unwritten), None, shard.take_early()));
            }
            shard.written(unwritten);
            Ok((None, Some(shard.confirm_changes()), Vec::new()))
        })?;
        if !early.is_empty() {
            send(early);
        }
        // Others can look at what was there before while the disk works.
        if let Some(unwritten) = &mut unwritten {
            unwritten.write()?;
        }
        // These are only freed after the answers.
        let mut old = Vec::new();
        let (outputs, ready) = match outputs {
            Some(outputs) => outputs,
            None => self.change(|shard| {
                old = shard.written(unwritten.expect("there is one or the other"));
                Ok(shard.confirm_changes())
            })?,
        };
        send(outputs);
        drop(old);
        self.read(ready);
        self.maintain()
    }

    /// Does what [`Shard::maintain`] does, and lets others look in between.
    fn maintain(&self) -> Result<(), StorageError> {
        let mut has_more = self.change(Shard::start_maintaining)?;
        while has_more {
            self.lookers.let_look(true);
            has_more = self.change(Shard::maintain_on)?;
        }
        Ok(())
    }

    /// Gives the actor the turn, or the failure that somebody else had with the shard.
    fn wake(&self) -> Result<Turn<'_>, StorageError> {
        // First of all, so that nobody else takes one turn after the other.
        self.is_awake.store(true, Ordering::SeqCst);
        let mut turn = self.turn.lock().expect("only a bug can poison it");
        match turn.take() {
            Some(failure) => {
                self.has_stopped.store(true, Ordering::SeqCst);
                Err(failure)
            }
            None => Ok(turn),
        }
    }

    /// Lets those have a turn who [wait](Glass::take_part) for it.
    fn let_others_go_first<'a>(&'a self, turn: Turn<'a>) -> Result<Turn<'a>, StorageError> {
        if self.wanted.load(Ordering::SeqCst) == 0 {
            return Ok(turn);
        }
        drop(turn);
        // The lock alone doesn't make sure that they get it.
        while self.wanted.load(Ordering::SeqCst) > 0 {
            std::thread::yield_now();
        }
        self.wake()
    }

    /// Lets others have turns until the actor wakes up.
    fn sleep(&self, turn: Turn<'_>, has_timeout: bool) {
        self.has_timeout.store(has_timeout, Ordering::SeqCst);
        self.is_awake.store(false, Ordering::SeqCst);
        drop(turn);
    }

    /// Takes the turn, if the actor sleeps, has no [news](Glass::expect_news), and nobody else has it.
    fn try_turn(&self) -> Option<Turn<'_>> {
        self.try_turn_after(|| {})
    }

    /// Takes the turn even if somebody else has it now, or if the actor is awake. That lets go of it after its batch.
    fn wait_for_turn(&self) -> Option<Turn<'_>> {
        self.wanted.fetch_add(1, Ordering::SeqCst);
        let turn = self.turn.lock();
        self.wanted.fetch_sub(1, Ordering::SeqCst);
        let turn = turn.ok()?;
        let has_news = self.news.load(Ordering::SeqCst) > 0;
        let has_stopped = self.has_stopped.load(Ordering::SeqCst);
        (turn.is_none() && !has_news && !has_stopped).then_some(turn)
    }

    /// The same as [`Self::try_turn`]. A test does something at the worst moment.
    fn try_turn_after(&self, meanwhile: impl FnOnce()) -> Option<Turn<'_>> {
        let is_awake = || self.is_awake.load(Ordering::SeqCst);
        if is_awake() {
            return None;
        }
        meanwhile();
        let turn = self.turn.try_lock().ok()?;
        // The actor can have been there in the meantime, for the last time even.
        let has_news = self.news.load(Ordering::SeqCst) > 0;
        (!is_awake() && !has_news && turn.is_none()).then_some(turn)
    }
}

/// Notes that the actor stops when it is dropped, see [`Shared::has_stopped`].
struct LastTurn<'a>(&'a AtomicBool);

impl Drop for LastTurn<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Who has it can change the shard. It holds a failure that the actor has to hear of.
type Turn<'a> = MutexGuard<'a, Option<StorageError>>;

impl<S> Drop for Owned<S> {
    fn drop(&mut self) {
        let mut inside = self
            .0
            .inside
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let shard = inside.shard.take();
        drop(inside);
        drop(shard);
        // Whoever waits for one of these hears that the shard has stopped.
        let paused = self.0.paused.lock();
        paused.unwrap_or_else(PoisonError::into_inner).clear();
    }
}

/// The running shard actors of this node. Dropping it stops them.
pub(crate) struct ActorSystem {
    places: Arc<Places>,
    /// See [`Places::keep_committing`].
    committer: Option<JoinHandle<()>>,
    /// Each one ends with the last position in its log, if it was told to stop and nothing failed.
    threads: Mutex<HashMap<ShardId, JoinHandle<Option<LogPosition>>>>,
}

impl ActorSystem {
    /// Starts one actor per recovered shard, which comes with its epoch. All other shards are on the
    /// nodes behind `links`.
    pub fn start<S: Storage + Send + Sync + 'static>(
        shards: Vec<(Shard<S, ReplyTo>, Epoch)>,
        shard_count: ShardCount,
        links: Vec<Arc<Link>>,
        journal: Option<Journal>,
    ) -> io::Result<Self> {
        let places = shard_count.shards().map(|_| Place {
            at: At::Unknown,
            is_running: false,
            epoch: Epoch::ZERO,
            failure: None,
            remedy: None,
            copy: None,
            members: None,
            glass: None,
            front: None,
        });
        let mut system = Self {
            committer: None,
            places: Arc::new(Places {
                places: RwLock::new(places.collect()),
                links,
                is_closed: AtomicBool::new(false),
                journal,
                combiner: Combiner::default(),
                signs: Signs::default(),
                crowded: shard_count.shards().map(|_| AtomicU64::new(0)).collect(),
                started: Instant::now(),
            }),
            threads: Mutex::default(),
        };
        let places = system.places.clone();
        let thread = std::thread::Builder::new()
            .name("committer".into())
            .stack_size(STACK_SIZE);
        let committer = thread.spawn(move || places.keep_committing())?;
        system.committer = Some(committer);
        for (shard, epoch) in shards {
            system.add(shard, epoch)?;
        }
        Ok(system)
    }

    pub fn places(&self) -> &Arc<Places> {
        &self.places
    }

    fn threads(&self) -> MutexGuard<'_, HashMap<ShardId, JoinHandle<Option<LogPosition>>>> {
        self.threads.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts an actor for a recovered shard, and tells everybody that it is here. Returns `false` if it
    /// has already run elsewhere with this epoch, because then this is a copy that must not run.
    pub fn add<S: Storage + Send + Sync + 'static>(
        &self,
        shard: Shard<S, ReplyTo>,
        epoch: Epoch,
    ) -> io::Result<bool> {
        let own_id = shard.id();
        let (mailbox, inbox) = channel();
        let shard = Owned::new(shard);
        let glass = shard.0.clone();
        let mut places = self.places.write();
        if places[usize::from(own_id.0)].epoch >= epoch {
            return Ok(false);
        }
        for (other, place) in (0..).map(ShardId).zip(places.iter()) {
            if other != own_id && !place.is_running {
                glass.expect_news();
                let _ = mailbox.send(Mail::Input(Input::PeerStopped(other)));
            }
        }
        // It gets its `Peers` last, because dropping them takes the lock.
        let (start, started) = channel();
        let thread = std::thread::Builder::new()
            .name(format!("shard-{}", own_id.0))
            .stack_size(STACK_SIZE)
            .spawn(move || {
                let peers = started.recv().ok()?;
                run(shard, inbox, Later::default(), peers)
            })?;
        let _ = start.send(Peers {
            own_id,
            places: self.places.clone(),
        });
        places[usize::from(own_id.0)] = Place {
            at: At::Here(mailbox),
            is_running: true,
            epoch,
            failure: None,
            remedy: None,
            copy: None,
            members: None,
            glass: Some(glass),
            front: None,
        };
        for (other, place) in (0..).map(ShardId).zip(places.iter()) {
            if other != own_id {
                place.send(Input::PeerStarted(own_id));
            }
        }
        for link in &self.places.links {
            link.send(Frame::Running(vec![(own_id, epoch)]));
        }
        self.threads().insert(own_id, thread);
        Ok(true)
    }

    /// Stops the actor of a shard, so that the shard can move. Clients who still wait for it hear that
    /// the outcome is unknown. Returns the end of its log, or nothing if the shard isn't running or
    /// something failed, or if another node has a newer one.
    pub fn stop(&self, shard: ShardId) -> Option<LogPosition> {
        let thread = {
            // With the lock, this can't find the thread of an actor that has just been added, and that
            // was not told to stop.
            let places = self.places.read();
            if let At::Here(mailbox) = &places[usize::from(shard.0)].at {
                let _ = mailbox.send(Mail::Stop);
            }
            self.threads().remove(&shard)?
        };
        let position = thread.join().ok()??;
        let place = &mut self.places.write()[usize::from(shard.0)];
        if place.failure.is_some() {
            return None; // Another node has all shards of this one, see `Places::stop`.
        }
        if !matches!(place.at, At::Here(_)) {
            return None; // Another node has a newer one, so this one must not go anywhere.
        }
        // From now on, requests are refused and not lost.
        place.at = At::Unknown;
        Some(position)
    }

    /// Stops all actors, and waits until they have let go of their files.
    pub fn stop_all(&self) {
        // Decisions still on their way to another shard arrive when the database is next opened.
        for place in self.places.read().iter() {
            place.stop();
        }
        for (_, thread) in self.threads().drain() {
            let _ = thread.join();
        }
    }
}

impl Drop for ActorSystem {
    fn drop(&mut self) {
        self.stop_all();
        self.places.combiner.end();
        if let Some(committer) = self.committer.take() {
            let _ = committer.join();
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
        if std::thread::panicking() {
            let place = &mut self.places.write()[usize::from(self.own_id.0)];
            let bug = || "it hit a bug, so its node has to be restarted".into();
            place.failure.get_or_insert_with(bug);
        }
        self.places.stopped(self.own_id);
    }
}

fn run<S: Storage>(
    shard: Owned<S>,
    inbox: Receiver<Mail>,
    mut later: Later,
    peers: Peers,
) -> Option<LogPosition> {
    let result = handle_mail(&shard.0, &inbox, &mut later, &peers)
        .and_then(|()| shard.0.change(Shard::close_log));
    let result = result.and_then(|()| peers.places.release_log(peers.own_id));
    match result {
        Ok(()) => Some(shard.0.get(Shard::position)),
        Err(e) => {
            // Clients see the failure when `shard`, `inbox` and `later` are dropped, which is after this.
            let mut places = peers.places.write();
            places[usize::from(peers.own_id.0)].failure = Some(e.to_string());
            None
        }
    }
}

fn handle_mail<S: Storage>(
    shard: &Shared<S>,
    inbox: &Receiver<Mail>,
    later: &mut Later,
    peers: &Peers,
) -> Result<(), StorageError> {
    let mut last_reminder = Instant::now();
    let mut turn = shard.wake()?;
    // It is dropped before the turn, so also after an error nobody else gets that.
    let _last_turn = LastTurn(&shard.has_stopped);
    loop {
        turn = shard.let_others_go_first(turn)?;
        if last_reminder.elapsed() >= REMIND {
            last_reminder = Instant::now();
            peers.deliver(shard.change(|shard| {
                shard.remind(now())?;
                Ok(shard.confirm())
            })?);
            shard.maintain()?;
        }
        let first = match inbox.try_recv() {
            Ok(mail) => Some(mail),
            Err(_) if !later.is_empty() || shard.get(Shard::has_job) => None,
            // Use the time for work that would otherwise get in the way of later requests.
            Err(TryRecvError::Empty) if shard.is_reading() || shard.get(Shard::has_work) => {
                shard.read_on(&Pace::time(READING_TIME));
                if shard.get(Shard::has_work) {
                    shard.change(Shard::work)?;
                }
                continue;
            }
            Err(_) => {
                let is_waiting = shard.get(Shard::is_waiting);
                shard.sleep(turn, is_waiting);
                let mail = match is_waiting {
                    true => inbox.recv_timeout(REMIND.saturating_sub(last_reminder.elapsed())),
                    false => inbox.recv().map_err(RecvTimeoutError::from),
                };
                turn = shard.wake()?;
                match mail {
                    Ok(mail) => Some(mail),
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            }
        };
        // Whatever arrived during the last sync becomes the next batch.
        let mut inputs = Vec::new();
        let mut stopping = false;
        for mail in first.into_iter().chain(inbox.try_iter()).take(MAX_BATCH) {
            match mail {
                Mail::Input(input) => inputs.push(input),
                Mail::Copy(_) | Mail::Change(..) => unreachable!("there are no other copies"),
                Mail::Nudge => {}
                Mail::Stop => {
                    stopping = true;
                    break;
                }
            }
        }
        let start = Instant::now();
        let handle = |inputs: Vec<_>| {
            if inputs.is_empty() {
                return Ok(());
            }
            let news = inputs.iter().filter(|input| is_news(input)).count();
            shard.handle(inputs, &mut |outputs| peers.deliver(outputs))?;
            shard.news.fetch_sub(news, Ordering::SeqCst);
            Ok::<_, StorageError>(())
        };
        handle(shard.get(|shard| later.sort(inputs, |input| shard.size_of(input))))?;
        loop {
            let is_more = !later.is_empty() || shard.get(Shard::has_job);
            shard.lookers.let_look(is_more);
            if shard.get(Shard::has_job) {
                shard.batch(|shard| shard.go_on_unwritten(now()), &mut |outputs| {
                    peers.deliver(outputs);
                })?;
            } else if let Some(input) = later.take_large() {
                let news = usize::from(is_news(&input));
                shard.begin(input, &mut |outputs| peers.deliver(outputs))?;
                shard.news.fetch_sub(news, Ordering::SeqCst);
            } else {
                handle(later.take())?;
            }
            if !stopping || later.is_empty() && !shard.get(Shard::has_job) {
                break;
            }
        }
        if stopping {
            while shard.is_reading() {
                shard.read_on(&Pace::to_the_end());
            }
            break;
        }
        // If there is always more to do, reads get half of the time.
        let time = start.elapsed().clamp(READING_TIME, MAX_READING_TIME);
        shard.read_on(&Pace::time(time));
    }
    Ok(())
}

/// The wall clock, or 0 if the clock is set to a time that doesn't fit. Shards
/// then count on from their last timestamp.
pub(crate) fn now() -> Time {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_nanos()).ok())
        .map_or(Time::ZERO, Time::new)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::{Log, LogIdentity};
    use crate::sim::{MemDirectory, ROWS, all_of, insert, row_key};
    use crate::sql::select::{ReadAt, Scan};
    use crate::sql::value::Value;
    use crate::types::*;
    use std::fs::File;

    /// A real file whose syncs fail once the switch is on.
    struct FailingFile(File, std::sync::Arc<std::sync::atomic::AtomicBool>);

    type FailingShard = Shard<FailingFile, ReplyTo>;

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
        fn reserve(&mut self, bytes: u64) -> io::Result<()> {
            self.0.reserve(bytes)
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
    fn a_shard_on_this_node_coordinates_if_there_is_one() {
        let count = ShardCount::new(3).unwrap();
        let actors = ActorSystem::start::<File>(Vec::new(), count, Vec::new(), None).unwrap();
        let places = actors.places();
        let coordinator = |shards: &[usize]| {
            let writes = shards.iter().map(|shard| insert(*shard, 1, 1));
            places.coordinator(&all_of(Vec::from_iter(writes))).0
        };
        assert_eq!(coordinator(&[2, 0, 1]), 2);
        for shard in [0, 1] {
            let mut places = places.write();
            (places[shard].at, places[shard].is_running) = (At::Here(channel().0), true);
        }
        assert_eq!(coordinator(&[2, 1, 0]), 1);
        assert_eq!(coordinator(&[0, 1]), 0);
        assert_eq!(coordinator(&[2]), 2);
        // Others want the same rows.
        places.note_crowd(ShardId(1));
        assert_eq!(coordinator(&[2, 1, 0]), 2);
        assert_eq!(coordinator(&[2, 0, 1]), 0);
        assert_eq!(coordinator(&[1, 2]), 1);
        places.crowded[1].store(1, Ordering::Relaxed);
        thread::sleep(Duration::from_millis(2));
        assert_eq!(coordinator(&[2, 1, 0]), 1);
        // It could not answer.
        places.write()[1].is_running = false;
        assert_eq!(coordinator(&[2, 1, 0]), 0);
        assert_eq!(coordinator(&[2, 1]), 2);
        assert_eq!(coordinator(&[]), 0);
    }

    /// Otherwise its client would hear that a shard without problems has failed.
    #[test]
    fn a_transaction_that_was_passed_on_knows_which_shard_has_it() {
        let count = ShardCount::new(2).unwrap();
        let link = Arc::new(Link::new(2));
        let links = vec![link.clone()];
        let actors = ActorSystem::start::<File>(Vec::new(), count, links, None).unwrap();
        let places = actors.places();
        let (outgoing, mut frames) = tokio::sync::mpsc::unbounded_channel();
        places.connected(&link, outgoing.clone(), oneshot::channel().0);
        places.running_on(&link, &outgoing, &[(ShardId(0), Epoch::FIRST)]);
        while frames.try_recv().is_ok() {}
        let (channel, mut reply) = oneshot::channel();
        let coordinator = Arc::new(AtomicU16::new(1));
        let output = Output::Forward {
            to: ShardId(0),
            reply_to: ReplyTo::Client {
                channel,
                coordinator: coordinator.clone(),
            },
            transaction: all_of([insert(0, 1, 1), insert(1, 1, 1)]),
        };
        places.deliver(ShardId(1), vec![output]);
        assert!(frames.try_recv().is_ok());
        assert_eq!(reply.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        places.disconnected(&link, &outgoing);
        assert_eq!(reply.try_recv(), Err(oneshot::error::TryRecvError::Closed));
        let failed = ShardId(coordinator.load(Ordering::Acquire));
        assert_eq!(failed, ShardId(0));
        assert_eq!(places.failure(failed).unwrap(), "node 2 can't be reached");
    }

    /// The news that it has stopped on the old node may come later, or never.
    #[test]
    fn a_shard_that_appears_on_another_node_has_stopped_in_between() {
        let links = [2, 3].map(|node| Arc::new(Link::new(node)));
        let actors = ActorSystem::start::<File>(
            Vec::new(),
            ShardCount::new(2).unwrap(),
            links.to_vec(),
            None,
        )
        .unwrap();
        let places = actors.places();
        let (mailbox, inbox) = channel();
        places.write()[0].at = At::Here(mailbox);
        let news = || {
            let news = inbox.try_iter().map(|mail| match mail {
                Mail::Input(Input::PeerStarted(shard)) => (shard.0, true),
                Mail::Input(Input::PeerStopped(shard)) => (shard.0, false),
                _ => panic!("nobody sent anything else"),
            });
            news.collect::<Vec<_>>()
        };
        let connections = [(); 2].map(|()| tokio::sync::mpsc::unbounded_channel().0);
        for (link, connection) in links.iter().zip(&connections) {
            places.connected(link, connection.clone(), oneshot::channel().0);
        }
        let shard = ShardId(1);
        places.running_on(&links[0], &connections[0], &[(shard, Epoch::FIRST)]);
        assert_eq!(news(), [(1, true)]);
        places.running_on(&links[1], &connections[1], &[(shard, Epoch::new(2))]);
        assert_eq!(news(), [(1, false), (1, true)]);
        // The old node is late.
        places.stopped_on(&links[0], &connections[0], shard);
        places.running_on(&links[0], &connections[0], &[(shard, Epoch::FIRST)]);
        places.disconnected(&links[0], &connections[0]);
        assert_eq!(news(), []);
        places.disconnected(&links[1], &connections[1]);
        assert_eq!(news(), [(1, false)]);
    }

    #[test]
    fn a_failed_disk_stops_one_shard_and_hangs_nobody() {
        fail_a_disk(false);
    }

    #[test]
    fn a_disk_that_fails_for_a_client_stops_the_shard_too() {
        fail_a_disk(true);
    }

    /// The end of a stopped shard's log can be known to another node already, so nobody may add to it.
    #[test]
    fn nobody_takes_a_turn_after_the_actor_has_stopped() {
        let shared = Shared {
            inside: RwLock::new(Inside::<File> {
                shard: None,
                is_clear: true,
            }),
            is_awake: AtomicBool::new(true),
            has_timeout: AtomicBool::new(false),
            news: AtomicUsize::new(0),
            turn: Mutex::new(None),
            paused: Mutex::default(),
            wanted: AtomicUsize::new(0),
            has_stopped: AtomicBool::new(false),
            log_end: AtomicU64::default(),
            lookers: Lookers::default(),
        };
        let turn = shared.wake().unwrap();
        assert!(shared.try_turn().is_none());
        shared.sleep(turn, false);
        assert!(shared.try_turn().is_some());
        // Somebody has told it that another shard has started, but it hasn't woken up yet.
        shared.news.fetch_add(1, Ordering::SeqCst);
        assert!(shared.try_turn().is_none());
        shared.news.fetch_sub(1, Ordering::SeqCst);
        // It wakes up and stops just after somebody has seen it asleep.
        assert!(
            shared
                .try_turn_after(|| drop(shared.wake().unwrap()))
                .is_none()
        );
        assert!(shared.try_turn().is_none());
    }

    /// What it has in memory is ahead of the disk then. And if the thread that commits for others trips over that, all other
    /// shards whose turn it has would stop too.
    #[test]
    fn nobody_who_waits_gets_the_turn_of_a_shard_that_has_failed() {
        for _ in 0..50 {
            let switches = [(); 1].map(|_| std::sync::Arc::<AtomicBool>::default());
            let shard_count = ShardCount::new(1).unwrap();
            let shards = failing_shards(&switches);
            let system = ActorSystem::start(shards, shard_count, Vec::new(), None).unwrap();
            let (_, glass) = system.places().here(ShardId(0)).unwrap();
            let is_waiting = AtomicBool::new(false);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    while let Some(mut taken) = glass.take_part(true) {
                        taken.change(&mut |_| Ok(())).unwrap();
                        taken.unwritten().unwrap();
                        taken.lock();
                        taken.confirm();
                        taken.unlock();
                        is_waiting.store(true, Ordering::SeqCst);
                    }
                });
                while !is_waiting.load(Ordering::SeqCst) {
                    std::thread::yield_now();
                }
                switches[0].store(true, Ordering::SeqCst);
                let (channel, reply) = oneshot::channel();
                let change = all_of([insert(0, 1, 1)]);
                // Not on this thread, so the actor does it.
                (system.places()).commit(
                    ShardId(0),
                    change,
                    ReplyTo::client(channel, ShardId(0)),
                    false,
                );
                assert!(reply.blocking_recv().is_err());
            });
        }
    }

    /// Also whoever has a large change that others went before.
    #[test]
    fn clients_hear_why_a_shard_has_failed() {
        for _ in 0..50 {
            let switches = [(); 1].map(|_| std::sync::Arc::<AtomicBool>::default());
            let shard_count = ShardCount::new(1).unwrap();
            let shards = failing_shards(&switches);
            let system = ActorSystem::start(shards, shard_count, Vec::new(), None).unwrap();
            let places = system.places();
            let (_, glass) = places.here(ShardId(0)).unwrap();
            // Meanwhile the actor can't do anything, so it gets both at the same time.
            let taken = glass.take_part(true).unwrap();
            let replies = [1, 10].map(|count| {
                let (channel, reply) = oneshot::channel();
                let change = all_of(Vec::from_iter(
                    (0..count).map(|n| insert(0, 100 * count + n, 1)),
                ));
                places.commit(
                    ShardId(0),
                    change,
                    ReplyTo::client(channel, ShardId(0)),
                    false,
                );
                reply
            });
            switches[0].store(true, Ordering::SeqCst);
            drop(taken);
            for reply in replies.into_iter().rev() {
                assert!(reply.blocking_recv().is_err());
                assert_eq!(
                    places.failure(ShardId(0)).as_deref(),
                    Some("I/O error: disk failed")
                );
                assert!(!places.runs_here(ShardId(0)));
            }
        }
    }

    /// New shards, each with the switch of its disk.
    fn failing_shards(switches: &[std::sync::Arc<AtomicBool>]) -> Vec<(FailingShard, Epoch)> {
        let files = switches.iter().map(|_| tempfile::tempfile().unwrap());
        failing_shards_in(files.collect(), switches)
    }

    /// The same with these empty files as logs.
    fn failing_shards_in(
        files: Vec<File>,
        switches: &[std::sync::Arc<AtomicBool>],
    ) -> Vec<(FailingShard, Epoch)> {
        let shard_count = ShardCount::new(switches.len() as u16).unwrap();
        let shards = files
            .into_iter()
            .zip(switches)
            .enumerate()
            .map(|(i, (file, switch))| {
                let identity = LogIdentity {
                    database: 1,
                    shard: ShardId(i as u16),
                    shard_count,
                };
                let mut storage = FailingFile(file, std::sync::Arc::clone(switch));
                Log::create(&mut storage, &identity).unwrap();
                let directory = Box::new(MemDirectory::default());
                let shard = Shard::open(storage, directory, &identity, 1 << 20).unwrap();
                (shard, Epoch::FIRST)
            });
        shards.collect()
    }

    /// Many clients commit across shards at once, on their own threads or not. All get an answer, also when a disk fails
    /// while they are at it.
    #[test]
    fn clients_that_commit_across_shards_get_out_of_each_others_way() {
        const CLIENTS: u64 = 6;
        const COMMITS: u64 = 200;
        for (fails, has_journal) in [(false, false), (false, true), (true, false), (true, true)] {
            let switches = [(); 3].map(|_| std::sync::Arc::default());
            let files: Vec<_> = (0..3).map(|_| tempfile::tempfile().unwrap()).collect();
            let logs: Vec<_> = files.iter().map(|f| f.try_clone().unwrap()).collect();
            let journal_switch = std::sync::Arc::<AtomicBool>::default();
            let journal = has_journal.then(|| {
                let switch = std::sync::Arc::clone(&journal_switch);
                let file = FailingFile(tempfile::tempfile().unwrap(), switch);
                let open_log = move |shard: ShardId| {
                    Ok(Box::new(logs[usize::from(shard.0)].try_clone()?) as _)
                };
                Journal::open(Box::new(file), 1, open_log).unwrap()
            });
            let shard_count = ShardCount::new(3).unwrap();
            let shards = failing_shards_in(files, &switches);
            let system = ActorSystem::start(shards, shard_count, Vec::new(), journal).unwrap();
            let places = system.places();
            let client = |client: u64| {
                let mut made = 0;
                for n in 0..COMMITS {
                    if fails && client == 0 && n == COMMITS / 2 {
                        match has_journal {
                            true => &journal_switch,
                            false => &switches[2],
                        }
                        .store(true, Ordering::SeqCst);
                    }
                    let (from, to) = ((client + n) % 3, (client + n + 1 + n % 2) % 3);
                    // Others want to make the first row, too.
                    let own = 1_000 + (client * COMMITS + n) * MIN_LARGE as u64;
                    // Several threads work on some of them.
                    let rows = own..own + if n % 8 == 3 { MIN_LARGE as u64 } else { 1 };
                    let shared = [insert(from as usize, n / 4, 1)];
                    let rows =
                        rows.flat_map(|row| [from, to].map(|shard| insert(shard as usize, row, 1)));
                    let transaction = all_of(Vec::from_iter(shared.into_iter().chain(rows)));
                    let (channel, reply) = oneshot::channel();
                    places.commit(
                        transaction.coordinator(shard_count),
                        transaction,
                        ReplyTo::client(channel, ShardId(0)),
                        n % 5 > 0,
                    );
                    let Ok(result) = reply.blocking_recv() else {
                        assert!(fails, "the client can't know what happened");
                        continue;
                    };
                    match result {
                        Ok(_) => made += 1,
                        // All shards use the journal.
                        Err(Reject::ShardUnavailable(shard)) => {
                            assert!(fails && (shard.0 == 2 || has_journal));
                        }
                        Err(e) => panic!("{e:?}"),
                    }
                }
                made
            };
            let client = &client;
            let made: u64 = std::thread::scope(|scope| {
                let threads = (0..CLIENTS).map(|n| scope.spawn(move || client(n)));
                let threads: Vec<_> = threads.collect();
                threads.into_iter().map(|t| t.join().unwrap()).sum()
            });
            match fails {
                false => assert_eq!(made, CLIENTS * COMMITS),
                true => assert!(made < CLIENTS * COMMITS && made > COMMITS / 4),
            }
            if fails && has_journal {
                continue;
            }
            // Nothing is held any more, so another change of the same rows is made at once.
            for shard in 0..2 {
                let (channel, reply) = oneshot::channel();
                let again = all_of([insert(shard.into(), 0, 1)]);
                places.commit(
                    ShardId(shard),
                    again,
                    ReplyTo::client(channel, ShardId(0)),
                    true,
                );
                assert_eq!(reply.blocking_recv().unwrap().unwrap().duplicates.len(), 1);
            }
        }
    }

    /// Clients commit together while the shards stop, one after another. All get an answer, or hear that nobody can know it.
    #[test]
    fn nobody_waits_for_ever_when_the_shards_stop() {
        for round in 0..30 {
            let files: Vec<_> = (0..3).map(|_| tempfile::tempfile().unwrap()).collect();
            let logs: Vec<_> = files.iter().map(|f| f.try_clone().unwrap()).collect();
            let open_log =
                move |shard: ShardId| Ok(Box::new(logs[usize::from(shard.0)].try_clone()?) as _);
            let file = tempfile::tempfile().unwrap();
            let journal = Journal::open(Box::new(file), 1, open_log).unwrap();
            let switches = [(); 3].map(|_| std::sync::Arc::default());
            let shards = failing_shards_in(files, &switches);
            let shard_count = ShardCount::new(3).unwrap();
            let system =
                ActorSystem::start(shards, shard_count, Vec::new(), Some(journal)).unwrap();
            let places = system.places().clone();
            let client = |client: u64| {
                for n in 0.. {
                    let (from, to) = ((client + n) % 3, (client + n + 1) % 3);
                    let local = client * 1_000_000 + n;
                    let change = all_of([
                        insert(from as usize, local, 1),
                        insert(to as usize, local, 1),
                    ]);
                    let (channel, reply) = oneshot::channel();
                    let coordinator = change.coordinator(shard_count);
                    let reply_to = ReplyTo::client(channel, ShardId(0));
                    places.commit(coordinator, change, reply_to, n % 3 > 0);
                    match reply.blocking_recv() {
                        Ok(Ok(_)) => {}
                        Ok(Err(Reject::ShardUnavailable(_))) | Err(_) => return n,
                        Ok(Err(e)) => panic!("{e:?}"),
                    }
                }
                unreachable!("they stop some time")
            };
            let client = &client;
            std::thread::scope(|scope| {
                for n in 0..4 {
                    scope.spawn(move || client(n));
                }
                std::thread::sleep(Duration::from_millis(round % 10));
                match round % 2 {
                    0 => system.stop_all(),
                    _ => drop(system),
                }
            });
        }
    }

    /// Otherwise a crash much later would leave the row held, and nobody could change it if the other shard is lost.
    #[test]
    fn a_shard_with_nothing_else_to_do_writes_what_another_has_decided() {
        let start = || {
            let switches = [(); 2].map(|_| std::sync::Arc::default());
            let count = ShardCount::new(2).unwrap();
            let system =
                ActorSystem::start(failing_shards(&switches), count, Vec::new(), None).unwrap();
            let (channel, reply) = oneshot::channel();
            let transaction = all_of([insert(0, 1, 1), insert(1, 1, 1)]);
            let reply_to = ReplyTo::client(channel, ShardId(0));
            (system.places()).commit(ShardId(0), transaction, reply_to, true);
            assert!(reply.blocking_recv().unwrap().is_ok());
            system
        };
        // One that stops writes everything.
        let end = start().stop(ShardId(1)).unwrap().offset;
        let system = start();
        let deadline = Instant::now() + Duration::from_secs(30);
        while system.places().log_end(ShardId(1)) != Some(end) {
            assert!(Instant::now() < deadline, "it never wrote the decision");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The first to notice is a client who commits on its own thread, or the actor.
    fn fail_a_disk(can_wait: bool) {
        let switches = [(); 2].map(|_| std::sync::Arc::default());
        let shards = failing_shards(&switches);
        let link = Arc::new(Link::new(2));
        let system = ActorSystem::start(
            shards,
            ShardCount::new(2).unwrap(),
            vec![link.clone()],
            None,
        )
        .unwrap();
        let places = system.places();
        let (outgoing, mut frames) = tokio::sync::mpsc::unbounded_channel();
        places.connected(&link, outgoing.clone(), oneshot::channel().0);
        let commit = |transaction: Transaction| {
            let (channel, reply) = oneshot::channel();
            places.commit(
                transaction.coordinator(ShardCount::new(2).unwrap()),
                transaction,
                ReplyTo::client(channel, ShardId(0)),
                can_wait,
            );
            reply.blocking_recv().ok()
        };
        let read = |shard, question| {
            let (channel, replies) = channel();
            places.ask(ShardId(shard), question, move |answer| {
                let _ = channel.send(answer.ok());
            });
            replies.recv().ok().flatten()
        };
        // Shard 0 coordinates it.
        let transaction = |local, other| all_of([insert(0, local, 1), insert(other, local, 2)]);
        let all = || Arc::new(Scan::rows(ROWS, 3, None, ReadAt::Latest));
        assert!(commit(transaction(1, 1)).unwrap().is_ok());

        // As long as somebody looks at the shards, none of them changes.
        let scopes = [0, 1].map(|shard| (ShardId(shard), all().scope()));
        let look = |shards: &[(ShardId, Scope)]| {
            let has = |(state, _): &(&State, Option<Time>)| {
                let row = state.row_with_key(ROWS, &row_key(0, 5).key, Time::MAX);
                row.unwrap().is_some()
            };
            places.look(shards, |states| {
                let before: Vec<_> = states.iter().map(has).collect();
                let (channel, reply) = oneshot::channel();
                let change = all_of([insert(0, 5, 1), insert(1, 5, 2)]);
                places.commit(
                    ShardId(0),
                    change,
                    ReplyTo::client(channel, ShardId(0)),
                    false,
                );
                std::thread::sleep(Duration::from_millis(20));
                assert_eq!(states.iter().map(has).collect::<Vec<_>>(), before);
                (before, reply)
            })
        };
        let patiently = || {
            let mut looks = (0..1_000).map(|_| {
                std::thread::sleep(Duration::from_millis(1));
                look(&scopes)
            });
            looks.find_map(Result::ok).expect("they rest some time")
        };
        let (before, reply) = patiently();
        assert_eq!(before, [false, false]);
        assert!(reply.blocking_recv().unwrap().is_ok());
        let (after, reply) = patiently();
        assert!(after[0]);
        let again = reply.blocking_recv().unwrap().unwrap();
        assert_eq!(again.duplicates.len(), 2);

        // With this, it has nothing left to write, or its actor could fail before the client.
        assert!(commit(all_of([insert(1, 7, 1)])).unwrap().is_ok());
        switches[1].store(true, std::sync::atomic::Ordering::SeqCst);
        if can_wait {
            let (mailbox, glass) = match &places.read()[1] {
                Place {
                    at: At::Here(mailbox),
                    glass: Some(glass),
                    front: None,
                    ..
                } => (mailbox.clone(), glass.clone()),
                _ => panic!("it is here"),
            };
            let (channel, reply) = oneshot::channel();
            let mut inputs = Some(vec![Input::Commit {
                reply_to: ReplyTo::client(channel, ShardId(0)),
                transaction: all_of([insert(1, 6, 1)]),
            }]);
            while let Some(refused) = inputs {
                std::thread::sleep(Duration::from_millis(1)); // Until the actor sleeps.
                let mut send = |outputs| places.deliver(ShardId(1), outputs);
                inputs = glass.handle_here(refused, &mut send).err();
            }
            drop(Nudge { mailbox, glass });
            // Nobody can know whether it is on the disk.
            assert!(reply.blocking_recv().is_err());
        }
        for n in [2, 4] {
            let reject = Reject::ShardUnavailable(ShardId(1));
            assert_eq!(commit(transaction(n, 1)), Some(Err(reject)));
        }
        assert!(read(1, all()).is_none());
        for scopes in [&scopes[1..], &scopes] {
            assert_eq!(look(scopes).err(), Some(CantLook::Ever));
        }
        assert_eq!(
            places.failure(ShardId(1)).unwrap(),
            "I/O error: disk failed"
        );
        assert_eq!(places.failure(ShardId(0)), None);
        // Other nodes hear about it.
        let Ok(Frame::Running(running)) = frames.try_recv() else {
            panic!("that is the first thing to say");
        };
        assert_eq!(
            running,
            [(ShardId(0), Epoch::FIRST), (ShardId(1), Epoch::FIRST)]
        );
        let stopped = frames.try_recv();
        assert!(matches!(stopped, Ok(Frame::Stopped(ShardId(1)))));
        // Their clients get an answer too.
        let requests = [
            Request::Clock,
            Request::Read(all().into_question().ok().unwrap()),
            Request::Commit(all_of([insert(1, 5, 1)])),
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
        assert!(commit(all_of([insert(0, 6, 1)])).unwrap().is_ok());
        let Some(Ok(part)) = read(0, all()) else {
            panic!("shard 0 is healthy");
        };
        let rows = part.into_values();
        assert_eq!(
            rows,
            [[0, 1, 1], [0, 5, 1], [0, 6, 1]].map(|r| r.map(Value::Int))
        );

        // If another node is the real one, this one can't give away what it has.
        places.stop("this is an old copy");
        assert!(system.stop(ShardId(0)).is_none());
        let failure = places.failure(ShardId(0));
        assert_eq!(failure.as_deref(), Some("this is an old copy"));
    }
}
