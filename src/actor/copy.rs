//! Runs a copy of a shard that is also on other nodes. `src/replica/` has the rules.
//!
//! Each copy is an actor with a mailbox, whether or not it leads. Messages of the other copies always go
//! there. Everything else goes to the leader, and [`Places`] knows which node that is.

use std::collections::VecDeque;

use prost::Message as _;
use raft::prelude::Message;

use super::*;
use crate::cluster::wire::Changed;
use crate::ledger::{CopyFailure, TRUST_AGAIN};
use crate::replica::{Event, Front, HEARTBEAT, Replica, Seen, TICK, is_urgent, to_repeat};
use crate::types::RowKey;

/// How often a leader says that it is there.
pub(super) const SIGN_OF_LIFE: Duration = TICK.saturating_mul(HEARTBEAT as u32);

/// The copy of a shard on this node, for those who want to look at it while it leads.
pub(super) struct CopyWindow {
    front: Arc<Front<ReplyTo>>,
    /// Clients of this node may know of everything until then, although nobody has noted it: from before the node was started
    /// again, or from when it had no copy.
    not_before: Time,
    lookers: Lookers,
}

struct CopyView<'a> {
    front: &'a Front<ReplyTo>,
    shard: Seen<'a, ReplyTo>,
}

impl Window for CopyWindow {
    fn look(&self) -> Option<Box<dyn View + '_>> {
        let front = &self.front;
        let shard = front.look()?;
        Some(Box::new(CopyView { front, shard }))
    }

    fn lookers(&self) -> &Lookers {
        &self.lookers
    }
}

impl View for CopyView<'_> {
    fn settled(&self, scope: &Scope) -> Option<(&State, Option<Time>)> {
        self.front.is_sure().then(|| self.shard.settled(scope))?
    }

    fn seen(&self) -> Option<Time> {
        self.front.is_sure().then(|| self.shard.seen())?
    }
}

impl Places {
    /// Sends a message to another copy of a shard. It gets lost if the node is away.
    pub(super) fn send_to_copy(&self, shard: ShardId, message: &Message) {
        if let Some(link) = u16::try_from(message.to).ok().and_then(|n| self.link(n)) {
            link.send(Frame::Copy {
                shard,
                is_urgent: is_urgent(message),
                message: message.encode_to_vec(),
            });
        }
    }

    /// A message of another copy of a shard has arrived.
    pub fn message_from_copy(
        &self,
        link: &Arc<Link>,
        connection: &UnboundedSender<Frame>,
        shard: ShardId,
        message: &[u8],
    ) -> Result<(), prost::DecodeError> {
        let message = Message::decode(message)?;
        let places = self.read();
        let place = places.get(usize::from(shard.0));
        if link.uses(connection)
            && message.from == u64::from(link.node)
            && let Some(copy) = place.and_then(|p| p.copy.as_ref())
        {
            let _ = copy.send(Mail::Copy(Box::new(message)));
        }
        Ok(())
    }

    /// Whether some shard has a copy here that follows, or that can do so at any moment.
    pub fn has_copies(&self) -> bool {
        self.read().iter().any(|place| place.front.is_some())
    }

    /// Looks at the copy of a shard that another node leads. It can be behind, see [`Front::look_behind`].
    pub fn look_behind<R>(
        &self,
        shard: ShardId,
        key: &RowKey,
        latest: Time,
        read: impl FnOnce(&State) -> Option<R>,
    ) -> Option<R> {
        let places = self.read();
        let place = places.get(usize::from(shard.0))?;
        if !matches!(place.at, At::Node(_)) {
            return None;
        }
        let window = place.front.as_ref()?;
        let latest = latest.max(window.not_before);
        window.front.look_behind(key, latest, read)
    }

    /// Which nodes have the copies of which shards, as far as this node knows.
    pub fn all_members(&self) -> Vec<(ShardId, Members)> {
        known_members(&self.read())
    }

    /// Whether a copy of a shard runs on this node.
    pub fn has_copy(&self, shard: ShardId) -> bool {
        let places = self.read();
        let place = places.get(usize::from(shard.0));
        place.is_some_and(|p| p.copy.is_some())
    }

    pub fn members(&self, shard: ShardId) -> Option<Members> {
        self.read().get(usize::from(shard.0))?.members.clone()
    }

    /// Somebody has said which nodes have the copies of a shard. This may be old news.
    pub fn learn_members(&self, shard: ShardId, members: Members) {
        let mut places = self.write();
        let Some(place) = places.get_mut(usize::from(shard.0)) else {
            return;
        };
        let known = place.members.as_ref();
        if known.is_none_or(|known| known.since < members.since) {
            place.members = Some(members);
        }
    }

    /// The copy on this node knows which nodes have the copies.
    fn members_changed(&self, shard: ShardId, members: Members) {
        self.learn_members(shard, members.clone());
        for link in &self.links {
            link.send(Frame::Members(vec![(shard, members.clone())]));
        }
    }

    /// The copy on this node leads from now on, unless there is already a later leader.
    fn leads(&self, shard: ShardId, term: Epoch) {
        let mut places = self.write();
        let index = usize::from(shard.0);
        let Some(mailbox) = places[index].copy.clone() else {
            return;
        };
        if places[index].epoch >= term {
            return;
        }
        // It doesn't know about the others yet, or what it knows is from the last time that it led.
        for (other, place) in (0..).map(ShardId).zip(places.iter()) {
            if other != shard {
                let _ = mailbox.send(Mail::Input(match place.is_running {
                    true => Input::PeerStarted(other),
                    false => Input::PeerStopped(other),
                }));
            }
        }
        if places[index].is_running {
            tell(&places, shard, false);
        }
        tell(&places, shard, true);
        let place = &mut places[index];
        place.at = At::Here(mailbox);
        place.is_running = true;
        place.epoch = term;
        let members = place.members.clone();
        for link in &self.links {
            link.send(Frame::Running(vec![(shard, term)]));
            // The leader before this one may have been lost before it said so.
            if let Some(members) = members.clone() {
                link.send(Frame::Members(vec![(shard, members)]));
            }
        }
    }

    /// The copy on this node doesn't lead any more. Another one may already do.
    fn follows(&self, shard: ShardId, term: Epoch) {
        let mut places = self.write();
        let place = &mut places[usize::from(shard.0)];
        if !matches!(place.at, At::Here(_)) || place.epoch != term {
            return;
        }
        place.at = At::Unknown;
        place.is_running = false;
        tell(&places, shard, false);
        for link in &self.links {
            link.send(Frame::Stopped(shard));
        }
    }

    /// The copy on this node can't go on until it is repaired or the node is restarted. The others can.
    fn copy_failed(&self, shard: ShardId, failure: CopyFailure) {
        let CopyFailure { reason, remedy } = failure;
        eprintln!("the copy of shard {} on this node stops: {reason}", shard.0);
        let place = &mut self.write()[usize::from(shard.0)];
        place.copy = None;
        place.front = None;
        place.failure = Some(reason);
        place.remedy = remedy;
    }

    /// The copies on this node that have failed, but may work again.
    pub fn remedies(&self) -> Vec<(ShardId, Remedy)> {
        let places = self.read();
        let places = (0..).map(ShardId).zip(places.iter());
        let failed = places.filter(|(_, place)| place.copy.is_none());
        failed
            .filter_map(|(shard, place)| Some((shard, place.remedy?)))
            .collect()
    }
}

impl ActorSystem {
    /// Starts the actor for a copy of a shard that other nodes have too.
    ///
    /// If its files can't be used, it only counts as failed, because the other copies can do without it.
    pub fn add_copy<S: Storage + Send + 'static>(
        &self,
        shard: ShardId,
        replica: Result<Replica<S, ReplyTo>, CopyFailure>,
    ) -> io::Result<()> {
        let replica = match replica {
            Ok(replica) => replica,
            Err(failure) => {
                self.places.copy_failed(shard, failure);
                return Ok(());
            }
        };
        let (mailbox, inbox) = channel();
        let window = Arc::new(CopyWindow {
            front: replica.front().clone(),
            not_before: Time::new(now().get() + TRUST_AGAIN.as_nanos() as u64),
            lookers: Lookers::default(),
        });
        {
            let place = &mut self.places.write()[usize::from(shard.0)];
            place.copy = Some(mailbox);
            // It is that of the shard before it had copies, if that was here. Its log goes on now.
            place.glass = None;
            place.front = Some(window.clone());
            place.failure = None;
            place.remedy = None;
        }
        self.places
            .members_changed(shard, replica.members().clone());
        let copy = Copy {
            shard,
            leads: None,
            places: self.places.clone(),
            window,
        };
        let thread = std::thread::Builder::new()
            .name(format!("copy-{}", shard.0))
            .stack_size(STACK_SIZE)
            .spawn(move || {
                run(replica, inbox, copy);
                None
            })?;
        self.threads().insert(shard, thread);
        Ok(())
    }

    /// Stops the copy of a shard, if there is one, and waits until it has let go of its files.
    pub fn stop_copy(&self, shard: ShardId) {
        let thread = {
            let mut places = self.places.write();
            if let Some(mailbox) = places[usize::from(shard.0)].copy.take() {
                let _ = mailbox.send(Mail::Stop);
            }
            self.threads().remove(&shard)
        };
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }
}

/// What the actor of a copy knows about its place. When this is dropped, everybody hears that the copy
/// doesn't lead any more.
struct Copy {
    shard: ShardId,
    /// The term in which it leads.
    leads: Option<Epoch>,
    places: Arc<Places>,
    window: Arc<CopyWindow>,
}

impl Copy {
    fn follow(&mut self) {
        // Also if it was only just elected and nobody has heard of it here.
        self.places.signs.stop(self.shard);
        if let Some(term) = self.leads.take() {
            self.places.follows(self.shard, term);
        }
    }
}

impl Drop for Copy {
    fn drop(&mut self) {
        self.follow();
        if std::thread::panicking() {
            let bug = "it hit a bug, so its node has to be restarted";
            let failure = CopyFailure {
                reason: bug.into(),
                remedy: None,
            };
            self.places.copy_failed(self.shard, failure);
        }
    }
}

fn run<S: Storage>(mut replica: Replica<S, ReplyTo>, inbox: Receiver<Mail>, mut copy: Copy) {
    if let Err(e) = handle_mail(&mut replica, &inbox, &mut copy) {
        // Clients see the failure when `replica` and `inbox` are dropped, which is after this.
        copy.follow();
        let failure = CopyFailure {
            reason: e.to_string(),
            remedy: remedy(&e, replica.has_others()),
        };
        copy.places.copy_failed(copy.shard, failure);
    }
}

/// What can help a copy that has stopped because of this error.
fn remedy(e: &StorageError, has_others: bool) -> Option<Remedy> {
    let is_damaged = !matches!(e, StorageError::Io(_));
    // If it is alone, repairing it would throw away what nobody else has.
    (is_damaged && has_others).then_some(Remedy::Check)
}

/// A clock for [`Replica::time_is`]. That of the system may stand still while the machine sleeps, or while it is moved to
/// another one. The time of day goes on then, or is put right afterwards. So this one goes on with whichever goes further.
///
/// If both stand still while a virtual machine is stopped, nothing here can notice that. `docs/run/cluster.md` says so.
struct Watch {
    now: Duration,
    last: (Instant, SystemTime),
}

impl Watch {
    fn new() -> Self {
        Self {
            now: Duration::ZERO,
            last: (Instant::now(), SystemTime::now()),
        }
    }

    /// Tells those who look at a shard for how long they may, as of the last [`Self::now`].
    fn tell<S: Storage>(&self, replica: &Replica<S, ReplyTo>) {
        replica.front().is_sure_for(replica.sure_for(), self.last);
    }

    fn now(&mut self) -> Duration {
        let (instant, of_day) = (Instant::now(), SystemTime::now());
        let passed = instant.duration_since(self.last.0);
        // If somebody has put it back, it says nothing.
        let of_day_passed = of_day.duration_since(self.last.1).unwrap_or_default();
        self.last = (instant, of_day);
        self.now += passed.max(of_day_passed);
        self.now
    }
}

fn handle_mail<S: Storage>(
    replica: &mut Replica<S, ReplyTo>,
    inbox: &Receiver<Mail>,
    copy: &mut Copy,
) -> Result<(), StorageError> {
    // Everything that arrives while a batch isn't confirmed yet becomes the next batch.
    let mut waiting = VecDeque::new();
    let mut changes = VecDeque::<(Change, Responder)>::new();
    let mut watch = Watch::new();
    let mut last_tick = Instant::now();
    let mut last_reminder = Instant::now();
    let mut last_batch = Instant::now();
    loop {
        if last_tick.elapsed() >= TICK {
            // If this thread was busy for longer, that says nothing about the leader. Its messages may
            // still be in the mailbox.
            last_tick = Instant::now();
            replica.tick();
            replica.check_store()?;
        }
        replica.time_is(watch.now());
        if !waiting.is_empty() {
            replica.answer_reads(&mut waiting, now())?;
        }
        let has_time = replica.has_time();
        if has_time && let Some((change, responder)) = changes.pop_front() {
            let progress = replica.change(change, now())?;
            responder.respond(Response::Changed(Changed {
                progress,
                term: copy.leads.expect("it has a shard"),
                members: replica.members().clone(),
            }));
        } else if has_time {
            let is_waiting = || replica.shard().is_some_and(|shard| shard.is_waiting());
            if last_reminder.elapsed() >= REMIND && is_waiting() {
                last_reminder = Instant::now();
                last_batch = last_reminder;
                replica.remind(now())?;
            } else if !waiting.is_empty() {
                last_batch = Instant::now();
                let count = waiting.len().min(MAX_BATCH);
                replica.handle(waiting.drain(..count), now())?;
            }
        }
        let (shard, places) = (copy.shard, copy.places.clone());
        if !replica.is_elected() {
            // Before the rest, because the copy may have to read much of its log again before it follows.
            places.signs.stop(shard);
        }
        let send = |message| {
            places.send_to_copy(shard, &message);
            if let Some(message) = to_repeat(message) {
                places.signs.sent(shard, message, Instant::now());
            }
        };
        // First of all, because another copy may be about to hear that it should lead.
        watch.tell(replica);
        let events = replica.run(send)?;
        watch.tell(replica);
        // Whoever found the shard busy can try again.
        copy.window.lookers.let_look(false);
        for event in events {
            match event {
                Event::Leads(term) => {
                    eprintln!("this node leads shard {} now, in term {term}", shard.0);
                    copy.leads = Some(term);
                    places.leads(shard, term);
                }
                Event::Follows => {
                    copy.follow();
                    // Nothing of this has happened, but those who asked can't know that.
                    waiting.clear();
                    changes.clear();
                }
                Event::Copies(members) if copy.leads.is_some() => {
                    places.members_changed(shard, members);
                }
                Event::Copies(members) => places.learn_members(shard, members),
                Event::Says(outputs) => {
                    if !outputs.is_empty() {
                        places.deliver(shard, outputs);
                    }
                    // If there is always more to do, reads get half of the time.
                    let time = last_batch.elapsed().clamp(READING_TIME, MAX_READING_TIME);
                    if replica.shard().is_some_and(|shard| shard.is_reading()) {
                        replica.read_on(&Pace::time(time))?;
                    }
                }
            }
        }

        let is_reading = replica.shard().is_some_and(|shard| shard.is_reading());
        let is_busy = !waiting.is_empty() || !changes.is_empty();
        let first = if replica.has_time() && is_busy {
            inbox.try_recv().ok()
        } else if is_reading || replica.has_work() {
            let mail = inbox.try_recv().ok();
            // Use the time for work that would otherwise get in the way of later requests.
            if mail.is_none() {
                if is_reading {
                    replica.read_on(&Pace::time(READING_TIME))?;
                }
                replica.work()?;
            }
            mail
        } else {
            match inbox.recv_timeout(TICK.saturating_sub(last_tick.elapsed())) {
                Ok(mail) => Some(mail),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            }
        };
        for mail in first.into_iter().chain(inbox.try_iter()).take(MAX_BATCH) {
            match mail {
                Mail::Copy(message) => replica.receive(*message)?,
                Mail::Input(input) if copy.leads.is_some() => waiting.push_back(input),
                // It was sent before others heard that this copy doesn't lead any more.
                Mail::Input(_) => {}
                Mail::Change(change, responder) if copy.leads.is_some() => {
                    changes.push_back((change, responder));
                }
                Mail::Change(..) => {}
                Mail::Nudge => unreachable!("nobody else changes a shard with copies"),
                Mail::Stop => return Ok(()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;

    #[test]
    fn only_damaged_copies_with_others_get_repaired() {
        let damaged = [
            StorageError::Corrupt("a frame".into()),
            StorageError::CorruptStore {
                file: "a file".into(),
                detail: "a block".into(),
            },
        ];
        for e in damaged {
            assert_eq!(remedy(&e, true), Some(Remedy::Check));
            assert_eq!(remedy(&e, false), None);
        }
        // A check doesn't help against a full disk.
        let full = StorageError::Io(std::io::ErrorKind::StorageFull.into());
        assert_eq!(remedy(&full, true), None);
    }

    #[test]
    fn only_the_newest_leader_counts() {
        let links = [2, 3].map(|node| Arc::new(Link::new(node)));
        let actors = ActorSystem::start::<File>(
            Vec::new(),
            ShardCount::new(2).unwrap(),
            links.to_vec(),
            None,
        )
        .unwrap();
        let places = actors.places();
        // Both shards have a copy here, and shard 1 watches what is said about shard 0.
        let [(own, inbox), (watching, watched)] = [channel(), channel()];
        for (place, mailbox) in places.write().iter_mut().zip([own, watching]) {
            place.copy = Some(mailbox);
        }
        let news = |inbox: &Receiver<Mail>| {
            let news = inbox.try_iter().map(|mail| match mail {
                Mail::Input(Input::PeerStarted(shard)) => (shard.0, true),
                Mail::Input(Input::PeerStopped(shard)) => (shard.0, false),
                _ => panic!("nobody sent anything else"),
            });
            news.collect::<Vec<_>>()
        };
        let mut frames = Vec::new();
        let connections = [(); 2].map(|()| {
            let (outgoing, sent) = tokio::sync::mpsc::unbounded_channel();
            frames.push(sent);
            outgoing
        });
        for (link, connection) in links.iter().zip(&connections) {
            places.connected(link, connection.clone(), oneshot::channel().0);
        }
        let on = |shard: usize| {
            let place = &places.list(1)[shard];
            (place.node, place.is_running)
        };
        let (zero, one) = (ShardId(0), ShardId(1));
        places.leads(one, Epoch::FIRST);
        // It hears about the others only now.
        assert_eq!(news(&watched), [(0, false)]);

        places.running_on(&links[0], &connections[0], &[(zero, Epoch::new(3))]);
        assert_eq!(on(0), (Some(2), true));
        // It was elected before that, and doesn't know that it was replaced.
        places.leads(zero, Epoch::new(2));
        assert_eq!(on(0), (Some(2), true));
        assert_eq!(news(&watched), [(0, true)]);
        let members = Members {
            since: 7,
            copies: crate::record::Copies::only(&[1, 2, 4]),
        };
        places.learn_members(zero, members.clone());
        places.leads(zero, Epoch::new(4));
        assert_eq!(on(0), (Some(1), true));
        assert_eq!(news(&watched), [(0, false), (0, true)]);
        assert_eq!(news(&inbox), [(1, true)]);
        places.follows(zero, Epoch::new(2)); // Late news of the time before.
        places.stopped_on(&links[0], &connections[0], zero);
        assert_eq!(on(0), (Some(1), true));

        // It is replaced, and hears of the new leader before it stops leading itself.
        places.running_on(&links[1], &connections[1], &[(zero, Epoch::new(5))]);
        places.follows(zero, Epoch::new(4));
        assert_eq!(on(0), (Some(3), true));
        assert_eq!(news(&watched), [(0, false), (0, true)]);

        // A leader that only stops leaves nobody.
        places.leads(zero, Epoch::new(6));
        places.follows(zero, Epoch::new(6));
        assert_eq!(on(0), (None, false));
        assert_eq!(news(&watched), [(0, false), (0, true), (0, false)]);
        assert!(places.failure(zero).unwrap().contains("choosing a leader"));
        let failure = CopyFailure {
            reason: "the disk is broken".into(),
            remedy: None,
        };
        places.copy_failed(zero, failure);
        assert_eq!(places.failure(zero).unwrap(), "the disk is broken");
        assert!(!places.has_failed(zero), "the others may go on");

        let said = std::iter::from_fn(|| frames[0].try_recv().ok());
        let said: Vec<_> = said
            .filter_map(|frame| match frame {
                Frame::Running(shards) => shards.first().copied(),
                Frame::Stopped(shard) => Some((shard, Epoch::ZERO)),
                Frame::Members(shards) => {
                    assert_eq!(shards, [(zero, members.clone())]);
                    Some((zero, Epoch::new(7)))
                }
                frame => panic!("{frame:?}"),
            })
            .collect();
        let expected = [
            (one, Epoch::FIRST),
            (zero, Epoch::new(4)),
            (zero, Epoch::new(7)),
            (zero, Epoch::new(6)),
            (zero, Epoch::new(7)),
            (zero, Epoch::ZERO),
        ];
        assert_eq!(said, expected);
    }
}
