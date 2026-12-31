//! One of several copies of a shard, which agree through Raft on what is in the log.
//!
//! One copy leads. It has a [`Shard`], which does all the work and never notices that there are others.
//! What the shard would write to its log goes to all copies as entries of Raft, one for each frame. Once
//! a majority has an entry on disk, it is confirmed, which means that no later leader can be without
//! it. The other copies follow. They write the same frames to their logs, and once they hear that one is
//! confirmed, also to their [`State`], so that they can take over at any time.
//!
//! The rules for how to elect a leader and when something is confirmed are those of the library
//! [`raft`]. This is what we have to do around it:
//!
//! - **Nothing leaves a leader before its batch is confirmed.** If the batch wrote nothing, the others
//!   must still confirm that this copy leads. A leader that was replaced and doesn't know it yet would
//!   otherwise tell other shards that a payment was called off, although its successor made it. Only questions
//!   and what stays true in any case may go out at once, see [`Shard::take_early`].
//! - **One batch at a time.** So what the shard has in memory is at most that much ahead of what is
//!   confirmed.
//! - **Only what is confirmed goes into the state of a follower and into any store.** Neither can take
//!   something back. If a leader is replaced, its state may have a batch that nobody will ever
//!   confirm, and checks that have only begun. So it is thrown away and made again from the store and
//!   the log.
//! - **Votes and frames are on disk before the others hear of them.**
//! - **Copies come and go one at a time,** see [`Replica::change`]. A frame says who has them, and each copy
//!   counts by the last such frame in its log, confirmed or not. A new copy only gets a vote of its own after
//!   it has the frame with which it joined, and a node remembers its votes after its copy has gone.
//! - **A copy whose files are damaged goes on with what is left.** It remembers how far its log went (`end.rs`), and
//!   until it is there again, it neither elects somebody who may lack more nor wants to lead. Then nothing that it
//!   has confirmed gets lost. `repair.rs` makes the files usable again. If a vote may be forgotten, the copy has to
//!   start as a new one ([`Change::Rejoin`]).
//!
//! # Reads
//!
//! A leader needn't ask the others about reads for a while after they have confirmed a batch. From the moment when they heard
//! of it, they elect nobody else for [`PATIENCE`] ticks, and the leader counts [`LEASE`] from before it asked them. Until
//! then nobody can have confirmed anything that it doesn't know, so [`Replica::answer_reads`] answers from its state.
//! For this,
//!
//! - no machine may count ten ticks in less than about [`LEASE`] on the clock of another one. That is the only thing here that
//!   depends on clocks, and if it is wrong, a read may be too old. So this is only for reads: whatever clients or other
//!   shards hear about a transaction still waits for a majority.
//! - a copy that has just started elects nobody for as long, because it may have confirmed something right before.
//! - a copy that has heard a leader elects nobody else for as long either if it hears of a later term meanwhile. Raft alone
//!   would. See [`Replica::must_not_elect`].
//! - a leader that has asked another copy to take over does this no more, because then the others elect that one at once,
//!   even if the request arrives late.
//!
//! Other threads can look at the shard for the same time, see [`Front`].
//!
//! Taking over is the same as opening a shard after a crash: see [`Shard::recover`]. The term is the epoch
//! of the frames.
//!
//! There are no threads, clocks or connections here. Whoever has a copy must bring it the messages of
//! the others and call [`Replica::tick`] at regular intervals, and then [`Replica::run`].

mod end;
mod frames;
mod front;
mod repair;
mod vote;

use std::collections::VecDeque;
use std::io;
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use raft::prelude::{ConfChangeSingle, ConfChangeType, ConfChangeV2, Entry, Message, MessageType};
use raft::{Config, RawNode, StateRole};
use serde::{Deserialize, Serialize};

use self::end::End;
use self::frames::Frames;
pub(crate) use self::front::{Front, Seen};
pub(crate) use self::repair::{Files, Remedy, forget_log};
pub(crate) use self::vote::{Members, Vote, VoteFile};
use crate::log::{Chain, Log, LogIdentity, USUAL_PAYLOAD};
use crate::numbers::{Epoch, Time};
use crate::pace::Pace;
use crate::record::Copies;
use crate::shard::{self, Input, Output, Rest, Shard};
use crate::state::State;
use crate::storage::{Directory, Storage, StorageError};

/// The time between two calls of [`Replica::tick`]. It may be longer, but never shorter.
pub(crate) const TICK: Duration = Duration::from_millis(100);
/// Ticks between two signs of life of a leader.
pub(crate) const HEARTBEAT: usize = 2;
/// How many ticks without one a follower waits before it wants to lead. The exact number is random and
/// up to twice this, so that rarely two of them try at once.
const PATIENCE: usize = 10;
/// How long a leader is sure that it leads after it has asked the others, if they have confirmed it. Those that have just heard of
/// it have no patience left after nine ticks at the earliest. The rest is for clocks that don't go at the same speed.
const LEASE: Duration = TICK.saturating_mul(PATIENCE as u32 / 2);
/// How many messages with frames may be on their way to a copy. All of them are in memory, and each can
/// have 4 MiB. A copy that was away can miss a lot, and so can the others on its node.
const MAX_ON_THE_WAY: usize = 4;
/// A new copy counts once it misses at most this many frames. Until it has those too, the shard may have
/// to wait for it.
const MAX_MISSING: u64 = 64;

/// The context of a message with which a copy says that it doesn't have frames any more that it had
/// confirmed. Raft has no such message.
const LOST: &[u8] = b"lost";

/// The context of a sign of life that may overtake everything else, and of the answer to it. Otherwise nobody would hear from
/// a leader while a large transaction is on its way.
///
/// Raft also takes the answer to the usual ones as a sign that what was sent before them has arrived or is lost. So those
/// keep their place, and an early one only says that the other copy is there.
const EARLY: &[u8] = b"early";

/// Opens the directory of the store again and again.
pub(crate) type OpenDirectory = Arc<dyn Fn() -> io::Result<Box<dyn Directory>> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct Settings {
    pub identity: LogIdentity,
    /// The number of this copy, from 1.
    pub id: u64,
    /// How much new data is kept in memory before it goes to the store, in bytes.
    pub memory: usize,
    /// Instead of a random number of ticks, so that a simulation can be repeated.
    pub patience: Option<usize>,
}

/// What [`Replica::change`] can do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Change {
    /// This node gets a copy, which doesn't count yet. Nothing that an earlier copy on this node has said
    /// may arrive after this, because Raft would take it for something that the new one has.
    Join(u16),
    /// The copy of this node has everything, so it counts from now on.
    Vote(u16),
    /// This node doesn't have a copy any more. If it goes because another one has taken its place, that
    /// one must count, whatever whoever asks believes. At least `left` copies must be left, including those
    /// that don't count yet, and a majority of so many must count.
    Leave {
        node: u16,
        instead: Option<u16>,
        left: u16,
    },
    /// This node leads.
    Lead(u16),
    /// The copy of this node has lost what it needs to take part, so it starts again as if the node had just
    /// joined. The same condition holds as for `Join`. Whoever asks must know that a majority has agreed to
    /// this after the loss, so it only counts if a later frame than `after` says so. If that is `None`, there
    /// will be a new one.
    Rejoin { node: u16, after: Option<u64> },
}

/// How far a [`Change`] is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Progress {
    Done,
    /// The next step is under way.
    Started,
    /// The copy still misses this many frames.
    Behind(u64),
    /// This may work later.
    Waits(String),
    Impossible(String),
}

/// What has happened.
pub(crate) enum Event<T> {
    /// This copy leads now, in this term. All leaders of earlier terms have nothing to say any more.
    Leads(Epoch),
    /// It doesn't any more. Whoever waits for an answer from it won't get one, and the outcome is
    /// unknown.
    Follows,
    /// These nodes have the copies for certain, and nobody needs any other copy any more.
    Copies(Members),
    /// What the shard says.
    Says(Vec<Output<T>>),
}

pub(crate) struct Replica<S: Storage, T> {
    settings: Settings,
    open_directory: OpenDirectory,
    raft: RawNode<Frames<S>>,
    role: Role,
    /// Has the shard while this copy leads, and the state while it follows.
    front: Arc<Front<T>>,
    /// How many frames are certainly confirmed. The state has exactly these, except for the batch of a
    /// leader.
    confirmed: u64,
    batches: u64,
    /// Those that Raft counts.
    copies: Copies,
    /// What the shard may already say before its batch is confirmed.
    questions: Vec<Output<T>>,
    /// Messages about lost frames that have to be sent.
    lost: Vec<Message>,
    ticks: usize,
    /// The number of ticks when a leader was last heard.
    heard_leader_at: Option<usize>,
    /// Whether there was a tick since the last [`Self::run`].
    has_ticked: bool,
    /// The time by the clock of this machine, from [`Self::time_is`].
    now: Duration,
    /// Until when nobody else can lead, by the same clock.
    leads_until: Duration,
    /// The last term in which this copy has asked another one to take over.
    handed_over: Option<Epoch>,
}

enum Role {
    Follows {
        /// Follows the log up to what is confirmed. The [front](Front) has the state.
        chain: Chain,
    },
    Leads {
        term: Epoch,
        batch: Option<Batch>,
    },
    /// The state is being made again, or that has failed.
    Between,
}

/// What the shard has done and nobody may hear of yet.
struct Batch {
    number: u64,
    /// Its last frame, if it wrote any.
    last: Option<u64>,
    /// When the others were asked to confirm it, or a bit earlier.
    asked_at: Duration,
}

/// Collects the frames that the shard of a leader writes.
#[derive(Default)]
pub(crate) struct Proposals(Vec<Vec<u8>>);

impl Storage for Proposals {
    fn len(&self) -> io::Result<u64> {
        Err(io::ErrorKind::Unsupported.into())
    }

    fn read_exact_at(&self, _: u64, _: &mut [u8]) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }

    fn append(&mut self, frame: &[u8]) -> io::Result<()> {
        self.0.push(frame.into());
        Ok(())
    }

    fn reserve(&mut self, _: u64) -> io::Result<()> {
        unreachable!("nobody asks for it")
    }

    fn rewrite(&mut self, _: u64, _: &[u8]) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// The others don't get them any faster.
    fn sync(&mut self) -> io::Result<()> {
        Ok(())
    }

    fn truncate(&mut self, _: u64) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Whether a message to another copy should overtake those with frames. All of them may, but if others did, Raft would
/// often think that something is lost and send it again.
pub(crate) fn is_urgent(message: &Message) -> bool {
    let kinds = [
        MessageType::MsgRequestVote,
        MessageType::MsgRequestVoteResponse,
        MessageType::MsgRequestPreVote,
        MessageType::MsgRequestPreVoteResponse,
        MessageType::MsgAppendResponse,
    ];
    message.context == EARLY || kinds.contains(&message.get_msg_type())
}

/// What to send again if `message` is an early sign of life and the leader is too busy for the next one.
pub(crate) fn to_repeat(mut message: Message) -> Option<Message> {
    let is_sign = message.context == EARLY && message.get_msg_type() == MessageType::MsgHeartbeat;
    // Meanwhile there may be a new copy on the other node, which must not believe that it has lost what is confirmed.
    message.commit = 0;
    is_sign.then_some(message)
}

fn list(nodes: &[u16]) -> String {
    let nodes: Vec<_> = nodes.iter().map(u16::to_string).collect();
    nodes.join(", ")
}

fn corrupt(e: raft::Error) -> StorageError {
    StorageError::Corrupt(e.to_string())
}

impl<S: Storage, T> Replica<S, T> {
    /// Opens the files of a copy. It follows until it hears of the others. Use [`Files::open`], which can
    /// also repair them.
    fn open(
        settings: Settings,
        storage: S,
        vote: VoteFile,
        open_directory: OpenDirectory,
    ) -> Result<Self, StorageError> {
        let identity = &settings.identity;
        let (state, position) = State::open(open_directory()?, identity, settings.memory)?;
        let frames = Frames::open(storage, identity, position, vote)?;
        let copies = frames.copies().clone();
        let confirmed = frames.confirmed();
        let voters = copies.voters.iter().map(|n| u64::from(*n));
        let is_alone = voters.eq([settings.id]);
        if is_alone && frames.lost().is_some() {
            // Nobody can send them again, or another copy has them that this one doesn't know of any more. Either
            // way, it must not go on as if they had never been there.
            let detail = "the end of the log is missing, and no other copy is known that has it";
            return Err(StorageError::Corrupt(detail.into()));
        }
        let (min, max) = match settings.patience {
            Some(ticks) => (ticks, ticks + 1),
            None => (PATIENCE, 2 * PATIENCE),
        };
        let config = Config {
            id: settings.id,
            election_tick: PATIENCE,
            min_election_tick: min,
            max_election_tick: max,
            heartbeat_tick: HEARTBEAT,
            // A copy that was cut off doesn't disturb the others when it comes back, and a leader that
            // is cut off stops by itself.
            pre_vote: true,
            check_quorum: true,
            applied: confirmed,
            max_size_per_msg: 4 * USUAL_PAYLOAD as u64,
            max_inflight_msgs: MAX_ON_THE_WAY,
            disable_proposal_forwarding: true,
            ..Config::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let mut raft = RawNode::new(&config, frames, &logger).map_err(corrupt)?;
        if is_alone {
            // There is nobody to wait for.
            raft.campaign().map_err(corrupt)?;
        }
        let front = Front::new();
        front.follow(Box::new(state), position.map_or(Time::ZERO, |p| p.last_at));
        Ok(Self {
            raft,
            role: Role::Follows {
                chain: Chain::new(identity, position),
            },
            front: Arc::new(front),
            settings,
            open_directory,
            confirmed,
            batches: 0,
            copies,
            questions: Vec::new(),
            lost: Vec::new(),
            ticks: 0,
            heard_leader_at: None,
            has_ticked: false,
            now: Duration::ZERO,
            leads_until: Duration::ZERO,
            handed_over: None,
        })
    }

    /// Tells the copy the time by a clock that never goes back, and doesn't stand still while the machine sleeps. Must be
    /// called before anything else that takes time.
    pub fn time_is(&mut self, now: Duration) {
        self.now = self.now.max(now);
    }

    /// Time goes on.
    pub fn tick(&mut self) {
        if self.is_behind() {
            return;
        }
        self.raft.tick();
        self.ticks += 1;
        self.has_ticked = true;
        if self.ticks.is_multiple_of(HEARTBEAT) && self.raft.raft.leader_id == raft::INVALID_ID {
            self.ask_for_lost();
        }
    }

    /// Without a leader, this asks the other copies for frames that this one has lost. The others may be unable to
    /// elect anybody without them, if only a copy has them that doesn't count yet.
    fn ask_for_lost(&mut self) {
        let Some(lost) = self.raft.store().lost() else {
            return;
        };
        let others = self.copies.all().map(u64::from);
        for other in others.filter(|other| *other != self.settings.id) {
            let mut message = self.lost_message(other);
            (message.log_term, message.index) = (lost.term.get(), lost.frames);
            self.lost.push(message);
        }
    }

    /// Says that frames are missing after the last one.
    fn lost_message(&self, to: u64) -> Message {
        let raft = &self.raft.raft;
        let mut message = Message {
            from: raft.id,
            to,
            term: raft.term,
            reject: true,
            reject_hint: raft.raft_log.last_index(),
            context: LOST.into(),
            ..Message::default()
        };
        message.set_msg_type(MessageType::MsgAppendResponse);
        message
    }

    /// Whether [`Self::run`] has yet to write frames that Raft has. They may change who has the copies, so
    /// this copy must not try to win an election yet.
    pub(crate) fn is_behind(&self) -> bool {
        !self.raft.raft.raft_log.unstable_entries().is_empty()
    }

    /// Takes a message of another copy. They can get lost, arrive twice or overtake each other.
    ///
    /// After an error the copy must be dropped.
    pub fn receive(&mut self, mut message: Message) -> Result<(), StorageError> {
        if message.context == LOST {
            return match message.get_msg_type() {
                MessageType::MsgAppend => {
                    self.take_back(&message);
                    Ok(())
                }
                _ if self.raft.raft.state == StateRole::Leader => {
                    self.send_again(&message);
                    Ok(())
                }
                _ => self.give_back(&message),
            };
        }
        let is_early = message.context == EARLY;
        if is_early && message.get_msg_type() == MessageType::MsgHeartbeatResponse {
            let raft = &mut self.raft.raft;
            if raft.state == StateRole::Leader
                && raft.term == message.term
                && let Some(progress) = raft.mut_prs().get_mut(message.from)
            {
                progress.recent_active = true;
                return Ok(());
            }
            // Raft looks at the term.
            if raft.term >= message.term {
                return Ok(());
            }
        }
        let last = self.raft.raft.raft_log.last_index();
        let is_from_leader = message.get_msg_type() == MessageType::MsgHeartbeat
            && message.term >= self.raft.raft.term;
        // A leader only calls frames confirmed that this copy has told it are on disk. If one is missing,
        // the log was damaged since. Raft would panic, because it doesn't expect that.
        if is_from_leader && message.commit > last {
            self.raft.mut_store().set_lost(End {
                term: Epoch::new(message.term),
                frames: message.commit,
            })?;
            message.commit = last;
        }
        // One that has lost frames goes on as if it had them, and only elects those who do.
        let lost = self.raft.store().lost();
        let end = End {
            term: Epoch::new(message.log_term),
            frames: message.index,
        };
        // A new copy doesn't have what an earlier one on this node may have confirmed. A candidate that
        // lacks that too must not win because of it. The frame with which the node joined is later than
        // that. Whoever has it can't have missed the end of the earlier copy.
        let elects = [
            MessageType::MsgRequestVote,
            MessageType::MsgRequestPreVote,
            MessageType::MsgTimeoutNow,
        ];
        let once_had = lost.map_or(last, |lost| lost.frames.max(last));
        let is_new = once_had < self.raft.store().confirmed_members().since;
        if elects.contains(&message.get_msg_type())
            && (is_new || lost.is_some_and(|lost| end < lost))
        {
            return Ok(());
        }
        if asks_for_votes(&message) && self.must_not_elect(&message) {
            return Ok(());
        }
        if message.get_msg_type() == MessageType::MsgTimeoutNow && self.is_behind() {
            return Ok(()); // The leader gives up soon, and may ask again.
        }
        // It may be too old, or from somebody who isn't a copy. Then there is nothing to do.
        let leader = message.from;
        let hears_leader = [MessageType::MsgHeartbeat, MessageType::MsgAppend]
            .contains(&message.get_msg_type())
            && message.term >= self.raft.raft.term;
        if hears_leader {
            self.heard_leader_at = Some(self.ticks);
        }
        let _ = self.raft.step(message);
        if is_from_leader && !is_early && self.raft.store().lost().is_some() {
            let message = self.lost_message(leader);
            self.lost.push(message);
        }
        Ok(())
    }

    /// Whether a leader may still count on this copy not to elect anybody else.
    ///
    /// Raft looks at that too, but it forgets the leader as soon as it hears of a later term, also if nobody leads in that
    /// one. A candidate that has lost can still say so much later.
    fn must_not_elect(&self, request: &Message) -> bool {
        // Before this copy was started again, it may have confirmed something, and it doesn't remember.
        if self.ticks < PATIENCE {
            return true;
        }
        // The leader itself has asked this one to take over, and counts on nothing since.
        let is_handed_over = request.context == raft::CAMPAIGN_TRANSFER;
        let has_just_heard = |at| self.ticks - at < PATIENCE;
        !is_handed_over && self.heard_leader_at.is_some_and(has_just_heard)
    }

    /// Takes frames that aren't confirmed out of a message to a node that is still joining.
    ///
    /// If this leader was then lost for good, that node could be the only one that has these frames. It can't
    /// lead, and wouldn't vote for anybody else. A shard whose next leader needs its vote would wait forever,
    /// because a voter may already have the frame that makes it count. What is confirmed doesn't do
    /// this harm, because enough of the others have it too.
    fn hold_back(&mut self, mut message: Message) -> Option<Message> {
        let is_joining = |node: &u16| u64::from(*node) == message.to;
        if message.get_msg_type() != MessageType::MsgAppend
            || !self.copies.joining.iter().any(is_joining)
        {
            return Some(message);
        }
        let confirmed = message.commit;
        let last = message.index + message.entries.len() as u64;
        if last <= confirmed {
            return Some(message);
        }
        // They go out once they are confirmed.
        if let Some(progress) = self.raft.raft.mut_prs().get_mut(message.to) {
            let next = progress.next_idx.min(confirmed + 1);
            progress.next_idx = next.max(progress.matched + 1);
            progress.ins.reset();
            // Raft has counted this message as on its way, and doesn't say which others are. So if there may be
            // any, the node has to answer the last one first. Otherwise they could pile up without limit.
            let last_sent = progress.next_idx - 1;
            while last_sent > progress.matched && !progress.ins.full() {
                progress.ins.add(last_sent);
            }
        }
        let keep = confirmed.checked_sub(message.index)?;
        message.entries.truncate(keep as usize);
        Some(message)
    }

    /// Another copy says that it has lost frames that this leader may count on. Raft would take that for an
    /// old message, and never send them again. What is confirmed stays confirmed, because the other
    /// copy only elects somebody who has it.
    fn send_again(&mut self, message: &Message) {
        let raft = &mut self.raft.raft;
        if raft.term != message.term {
            return;
        }
        let Some(progress) = raft.mut_prs().get_mut(message.from) else {
            return;
        };
        // Otherwise the leader knows it already.
        if progress.matched > message.reject_hint {
            progress.matched = 0;
            progress.become_probe();
            progress.next_idx = message.reject_hint + 1;
            raft.send_append(message.from);
        }
    }

    /// Sends another copy what it has lost, although nobody leads. This must have the last lost frame. Then
    /// everything before it is also the same as the other copy once had.
    fn give_back(&mut self, message: &Message) -> Result<(), StorageError> {
        let (frames, last, from) = (self.raft.store(), message.index, message.reject_hint);
        let is_known = last <= frames.count() && frames.term_of(last).get() == message.log_term;
        if self.is_behind() || !is_known || from >= last {
            return Ok(());
        }
        let size = Some(4 * USUAL_PAYLOAD as u64);
        let mut answer = Message {
            from: self.settings.id,
            to: message.from,
            index: from,
            log_term: frames.term_of(from).get(),
            entries: frames.entries_to_send(from + 1, last + 1, size)?,
            context: LOST.into(),
            ..Message::default()
        };
        answer.set_msg_type(MessageType::MsgAppend);
        self.lost.push(answer);
        Ok(())
    }

    /// Takes frames from [`Self::give_back`]. This copy had them before, so it promises nothing new to anybody,
    /// and doesn't need a leader for it.
    fn take_back(&mut self, message: &Message) {
        let frames = self.raft.store();
        let follows = message.index == frames.count()
            && message.log_term == frames.last_term().get()
            && message.entries.last().is_some_and(|entry| {
                let end = End {
                    term: Epoch::new(entry.term),
                    frames: entry.index,
                };
                frames.lost().is_some_and(|lost| end <= lost)
            });
        if follows && !self.is_behind() {
            self.raft.raft.raft_log.append(&message.entries);
        }
    }

    /// The latest term that this copy knows.
    fn term(&self) -> Epoch {
        Epoch::new(self.raft.raft.term)
    }

    /// Whether Raft takes this copy for the leader. It may not know yet what was confirmed before.
    pub fn is_elected(&self) -> bool {
        self.raft.raft.state == StateRole::Leader
    }

    /// Whether this copy leads and nothing waits to be confirmed, so that the shard can do something.
    pub fn has_time(&self) -> bool {
        // Raft takes nothing new then. It goes on if the other copy doesn't take over soon.
        let is_leaving = self.raft.raft.lead_transferee.is_some();
        let is_free = matches!(self.role, Role::Leads { term, batch: None } if term == self.term());
        is_free && self.is_elected() && !is_leaving
    }

    /// The shard, if it [has time](Self::has_time).
    pub fn shard(&self) -> Option<Seen<'_, T>> {
        if !self.has_time() {
            return None;
        }
        self.front.get()
    }

    /// For looking at the shard from other threads.
    pub fn front(&self) -> &Arc<Front<T>> {
        &self.front
    }

    /// Lets the shard handle a batch. Must only be called if there is a [`Self::shard`]. The answers
    /// come from [`Self::run`].
    ///
    /// After an error, here or there, the copy must be dropped.
    pub fn handle(
        &mut self,
        inputs: impl IntoIterator<Item = Input<T>>,
        now: Time,
    ) -> Result<(), StorageError> {
        self.batch(|shard| shard.handle(inputs, now))?;
        self.propose()
    }

    /// Makes a batch. Until it is confirmed, others see what was there before.
    fn batch(
        &mut self,
        work: impl FnOnce(&mut Shard<Proposals, T>) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        assert!(self.has_time(), "it leads and has time");
        self.front.change(|shard| {
            shard.keep_before();
            work(shard)
        })
    }

    /// Whether no other copy can lead at the time from [`Self::time_is`].
    pub fn is_sure_to_lead(&self) -> bool {
        !self.sure_for().is_zero()
    }

    /// For how long that will stay so.
    pub fn sure_for(&self) -> Duration {
        match self.role {
            Role::Leads { .. } => self.leads_until.saturating_sub(self.now),
            _ => Duration::ZERO,
        }
    }

    /// Answers the reads in `inputs` that have to wait for nothing, and takes them out, if it is certain that this copy leads.
    /// [`Self::time_is`] must have been called after they arrived.
    pub fn answer_reads(
        &mut self,
        inputs: &mut VecDeque<Input<T>>,
        now: Time,
    ) -> Result<(), StorageError> {
        if !self.is_sure_to_lead() {
            return Ok(());
        }
        let Some(rest) = self.shard().map(|shard| shard.answer_reads(inputs, now)) else {
            return Ok(());
        };
        self.pause(rest)
    }

    fn pause(&self, reads: Vec<Rest>) -> Result<(), StorageError> {
        if reads.is_empty() {
            return Ok(());
        }
        self.front.change(|shard| {
            shard.pause(reads);
            Ok(())
        })
    }

    /// Like [`Shard::remind`], under the same conditions as [`Self::handle`].
    pub fn remind(&mut self, now: Time) -> Result<(), StorageError> {
        self.batch(|shard| shard.remind(now))?;
        self.propose()
    }

    /// Who has the copies for certain.
    pub fn members(&self) -> &Members {
        self.raft.store().confirmed_members()
    }

    /// Changes who has the copies or who leads, one step at a time, under the same conditions as
    /// [`Self::handle`]. Whoever wants this has to call it again until there is nothing left to do.
    ///
    /// Only one copy comes or goes at a time. So any majority before a change has a copy in common with
    /// any majority after it, and no two leaders can both find one.
    pub fn change(&mut self, change: Change, now: Time) -> Result<Progress, StorageError> {
        let own = self.settings.id as u16;
        let mut copies = self.copies.clone();
        match change {
            Change::Join(node) => {
                if copies.joining.contains(&node) {
                    return Ok(Progress::Done);
                }
                if copies.voters.contains(&node) {
                    let detail = format!("node {node} should have a copy already");
                    return Ok(Progress::Impossible(detail));
                }
                copies.joining.push(node);
            }
            Change::Rejoin { node, after } => {
                if !copies.has(node) || node == own {
                    let detail = format!("node {node} has no copy that could start again");
                    return Ok(Progress::Impossible(detail));
                }
                if copies.joining.contains(&node)
                    && after.is_some_and(|after| self.members().since > after)
                {
                    // Raft may still count on what the copy had before.
                    if let Some(progress) = self.raft.raft.mut_prs().get_mut(node.into()) {
                        progress.matched = 0;
                        progress.become_probe();
                    }
                    return Ok(Progress::Done);
                }
                copies.voters.retain(|n| *n != node);
                copies.joining.retain(|n| *n != node);
                copies.joining.push(node);
            }
            Change::Vote(node) => {
                if copies.voters.contains(&node) {
                    return Ok(Progress::Done);
                }
                let Some(place) = copies.joining.iter().position(|n| *n == node) else {
                    let detail = format!("node {node} has no copy");
                    return Ok(Progress::Impossible(detail));
                };
                let progress = self.raft.raft.prs().get(node.into());
                let matched = progress.map_or(0, |p| p.matched);
                let missing = self.raft.raft.raft_log.last_index() - matched;
                // Without the first condition, the node may not even have begun with its copy.
                if matched < self.members().since || missing > MAX_MISSING {
                    return Ok(Progress::Behind(missing));
                }
                copies.joining.remove(place);
                copies.voters.push(node);
            }
            Change::Leave {
                node,
                instead,
                left,
            } => {
                if !copies.has(node) {
                    return Ok(Progress::Done);
                }
                if let Some(other) = instead.filter(|n| !copies.voters.contains(n)) {
                    let detail = format!("node {other} has no complete copy");
                    return Ok(Progress::Impossible(detail));
                }
                // One that is being repaired is still there, although it doesn't count. Whoever asks can't rely
                // on what it was told, because another change may have come first.
                let left = usize::from(left);
                if copies.all().count() <= left {
                    let detail =
                        format!("there would be fewer than {left} copies without node {node}");
                    return Ok(Progress::Impossible(detail));
                }
                let counting = copies.voters.iter().filter(|n| **n != node).count();
                if 2 * counting <= left {
                    let joining = list(&copies.joining);
                    let detail =
                        format!("the copies on these nodes aren't complete yet: {joining}");
                    return Ok(Progress::Waits(detail));
                }
                if node == own {
                    let others = copies.voters.iter().filter(|n| **n != own);
                    let matched = |node: &u16| {
                        let progress = self.raft.raft.prs().get((*node).into());
                        progress.filter(|p| p.recent_active).map(|p| p.matched)
                    };
                    let best = others
                        .filter(|n| matched(n).is_some())
                        .max_by_key(|n| matched(n));
                    return Ok(match best.copied() {
                        Some(node) => self.hand_over(node),
                        None => Progress::Waits("no other copy can take over".into()),
                    });
                }
                copies.voters.retain(|n| *n != node);
                copies.joining.retain(|n| *n != node);
            }
            Change::Lead(node) => {
                return Ok(match node {
                    _ if node == own => Progress::Done,
                    _ if copies.voters.contains(&node) => self.hand_over(node),
                    _ => Progress::Impossible(format!("node {node} has no complete copy")),
                });
            }
        }
        // Otherwise nothing could be confirmed any more, not even that the change is taken back.
        let is_there = |node: &&u16| {
            let progress = self.raft.raft.prs().get(u64::from(**node));
            **node == own || progress.is_some_and(|p| p.recent_active)
        };
        let there = copies.voters.iter().filter(is_there).count();
        if 2 * there <= copies.voters.len() {
            let detail = "too few of the nodes that would have the copies can be reached";
            return Ok(Progress::Waits(detail.into()));
        }
        copies.voters.sort_unstable();
        self.batch(|shard| shard.change_copies(copies.clone(), now))?;
        // Raft must count them before it sends the frame, because these have to confirm it. A copy that
        // goes must not get it. It could then have more than the others and wouldn't try to lead, so if
        // the leader fails, nobody might.
        self.count(copies)?;
        self.propose()?;
        Ok(Progress::Started)
    }

    /// The other copy takes over once it has everything. The shard does nothing until then, or for about a
    /// second if that fails. So this only tries it if it should work at once.
    fn hand_over(&mut self, node: u16) -> Progress {
        let progress = self.raft.raft.prs().get(node.into());
        let Some(progress) = progress.filter(|p| p.recent_active) else {
            return Progress::Waits(format!("node {node} can't be reached"));
        };
        let missing = self.raft.raft.raft_log.last_index() - progress.matched;
        if missing > MAX_MISSING {
            return Progress::Behind(missing);
        }
        // The others elect it at once then, however late it hears of this.
        self.handed_over = Some(self.term());
        self.leads_until = Duration::ZERO;
        self.raft.transfer_leader(node.into());
        // Nobody here sees whether it does.
        Progress::Waits(format!("node {node} hasn't taken over yet"))
    }

    /// Asks the others to confirm what the shard has just done.
    fn propose(&mut self) -> Result<(), StorageError> {
        let Role::Leads { batch, .. } = &mut self.role else {
            unreachable!("only a leader does something");
        };
        self.batches += 1;
        let (questions, frames) = self.front.change(|shard| {
            let frames = mem::take(&mut shard.storage_mut().0);
            Ok((shard.take_early(), frames))
        })?;
        self.questions.extend(questions);
        let is_empty = frames.is_empty();
        for frame in frames {
            let proposed = self.raft.propose(Vec::new(), frame);
            proposed.expect("a leader takes everything from itself");
        }
        *batch = Some(Batch {
            number: self.batches,
            last: (!is_empty).then(|| self.raft.raft.raft_log.last_index()),
            asked_at: self.now,
        });
        if is_empty {
            // If the answers get lost, Raft asks again with the next sign of life.
            self.raft.read_index(self.batches.to_le_bytes().to_vec());
        }
        Ok(())
    }

    /// Does what follows from everything since the last call. Gives `send` the messages for other
    /// copies.
    pub fn run(&mut self, mut send: impl FnMut(Message)) -> Result<Vec<Event<T>>, StorageError> {
        let mut events = Vec::new();
        if !self.questions.is_empty() {
            events.push(Event::Says(mem::take(&mut self.questions)));
        }
        // Each read sends some too, but these don't have to be early as well.
        let has_ticked = mem::take(&mut self.has_ticked);
        let mut send = |message: Message| {
            if has_ticked && message.get_msg_type() == MessageType::MsgHeartbeat {
                let mut early = message.clone();
                early.context = EARLY.into();
                send(early);
            }
            send(message);
        };
        self.lost.drain(..).for_each(&mut send);
        loop {
            if let Some(failure) = self.raft.store().take_failure() {
                return Err(failure);
            }
            self.check_role(&mut events)?;
            if !self.raft.has_ready() {
                return Ok(events);
            }
            let mut ready = self.raft.ready();
            // A leader sends new entries before it writes them, so that all copies do that at the same
            // time. These messages promise nothing about its own disk.
            // One that has lost frames can't have the vote of everybody, because its own would not count.
            let has_lost = self.raft.store().lost().is_some();
            let messages = ready.take_messages().into_iter();
            let messages = messages.filter(|message| !(has_lost && asks_for_votes(message)));
            for message in messages {
                self.hold_back(message).into_iter().for_each(&mut send);
            }
            let confirmations = ready.take_read_states();
            if let Some(state) = ready.hs() {
                let vote = Vote {
                    term: Epoch::new(state.term),
                    to: state.vote,
                };
                // What is confirmed is not written down, because the others will say it again.
                if vote != self.raft.store().vote() {
                    self.raft.mut_store().set_vote(vote)?;
                }
            }
            self.raft.mut_store().append(ready.entries())?;
            for copies in self.raft.mut_store().take_steps() {
                self.count(copies)?;
            }
            let promises = ready.take_persisted_messages();
            let promises = promises.into_iter();
            let promises = promises.filter(|message| !(has_lost && asks_for_votes(message)));
            for message in promises {
                self.hold_back(message).into_iter().for_each(&mut send);
            }
            let mut confirmed = ready.take_committed_entries();
            let mut rest = self.raft.advance_append(ready);
            for message in rest.take_messages() {
                self.hold_back(message).into_iter().for_each(&mut send);
            }
            confirmed.extend(rest.take_committed_entries());

            // If somebody else leads now, the new frames may not be those that this shard has.
            self.check_role(&mut events)?;
            for entry in confirmed {
                self.confirm(&entry, &mut events)?;
            }
            self.raft.advance_apply();
            for confirmation in confirmations {
                let asked =
                    |batch: &Batch| batch.number.to_le_bytes()[..] == confirmation.request_ctx[..];
                if matches!(&self.role, Role::Leads { batch: Some(batch), .. } if asked(batch)) {
                    self.finish_batch(&mut events)?;
                }
            }
        }
    }

    /// Makes a follower of a leader that was replaced.
    fn check_role(&mut self, events: &mut Vec<Event<T>>) -> Result<(), StorageError> {
        let Role::Leads { term, .. } = self.role else {
            return Ok(());
        };
        if self.raft.raft.state == StateRole::Leader && self.term() == term {
            return Ok(());
        }
        // This drops the old state first, because two can't use one directory.
        self.role = Role::Between;
        self.front.set(None);
        self.leads_until = Duration::ZERO;
        events.push(Event::Follows);
        let identity = &self.settings.identity;
        let directory = (self.open_directory)()?;
        let (mut state, position) = State::open(directory, identity, self.settings.memory)?;
        let mut chain = Chain::new(identity, position);
        let frames = self.raft.store();
        for index in frames.count_before(chain.position())? + 1..=self.confirmed {
            apply(&mut chain, &frames.frame(index)?, &mut state)?;
        }
        self.front.follow(Box::new(state), chain.position().last_at);
        self.role = Role::Follows { chain };
        Ok(())
    }

    /// Takes in the next frame that is confirmed.
    fn confirm(&mut self, entry: &Entry, events: &mut Vec<Event<T>>) -> Result<(), StorageError> {
        assert_eq!(entry.index, self.confirmed + 1, "frames have no gaps");
        // First, because the store never says again who has the copies.
        if let Some(members) = self.raft.mut_store().confirm(entry.index)? {
            events.push(Event::Copies(members));
        }
        let is_last = match &mut self.role {
            Role::Follows { chain } => {
                let frame = self.raft.store().frame(entry.index)?;
                self.front.change_state(|state| {
                    apply(chain, &frame, state)?;
                    Ok(Some(chain.position().last_at))
                })?;
                false
            }
            // The shard has done this already.
            Role::Leads { batch, .. } => {
                let batch = batch.as_ref().and_then(|batch| batch.last);
                batch == Some(entry.index)
            }
            Role::Between => unreachable!("it was dropped"),
        };
        self.confirmed = entry.index;
        if is_last {
            self.finish_batch(events)?;
        }
        let is_leader = self.raft.raft.state == StateRole::Leader;
        if is_leader && entry.term == self.raft.raft.term && !self.leads() {
            // This is the frame with which this copy began its term, so the state has everything that
            // anybody has ever confirmed.
            let term = Epoch::new(entry.term);
            self.lead(term)?;
            events.push(Event::Leads(term));
        }
        Ok(())
    }

    /// Lets Raft count the votes of these copies from now on. Usually one of them comes or goes. A leader
    /// has already done this when it writes the frame.
    fn count(&mut self, new: Copies) -> Result<(), StorageError> {
        let old = &self.copies;
        let mut changes = Vec::new();
        let mut add = |kind, node: u16| {
            let mut change = ConfChangeSingle {
                node_id: node.into(),
                ..ConfChangeSingle::default()
            };
            change.set_change_type(kind);
            changes.push(change);
        };
        for node in new.voters.iter().filter(|n| !old.voters.contains(n)) {
            add(ConfChangeType::AddNode, *node);
        }
        for node in new.joining.iter().filter(|n| !old.joining.contains(n)) {
            add(ConfChangeType::AddLearnerNode, *node);
        }
        for node in old.all().filter(|n| !new.has(*n)) {
            add(ConfChangeType::RemoveNode, node);
        }
        if !changes.is_empty() {
            let change = ConfChangeV2 {
                changes,
                ..ConfChangeV2::default()
            };
            self.raft.apply_conf_change(&change).map_err(corrupt)?;
        }
        self.copies = new;
        Ok(())
    }

    fn leads(&self) -> bool {
        matches!(self.role, Role::Leads { .. })
    }

    fn lead(&mut self, term: Epoch) -> Result<(), StorageError> {
        let Role::Follows { chain } = mem::replace(&mut self.role, Role::Between) else {
            unreachable!("only a follower can become the leader");
        };
        let state = self.front.take_state().expect("it followed");
        let identity = &self.settings.identity;
        let log = Log::continue_at(Proposals::default(), identity, chain.position(), term);
        let mut shard = Shard::new(log, *state, identity);
        #[cfg(test)]
        shard.set_first_pace(|| Pace::rows(1));
        shard.keep_before();
        shard.recover()?;
        self.front.set(Some(shard));
        self.role = Role::Leads { term, batch: None };
        self.propose()
    }

    /// The batch is confirmed, so everybody may hear of it.
    fn finish_batch(&mut self, events: &mut Vec<Event<T>>) -> Result<(), StorageError> {
        let Role::Leads { term, batch } = &mut self.role else {
            unreachable!("only a leader has one");
        };
        if let Some(batch) = batch.take()
            && self.handed_over != Some(*term)
        {
            self.leads_until = batch.asked_at + LEASE;
        }
        let says = self.front.change(|shard| Ok(shard.confirm()))?;
        events.push(Event::Says(says));
        self.front.change(Shard::maintain)
    }

    /// Fails if a read has found that the store is damaged, and other copies can do the work until this one
    /// is repaired. Without them, it goes on with what can still be read.
    pub fn check_store(&self) -> Result<(), StorageError> {
        let is_damaged = match &self.role {
            Role::Follows { .. } => self.front.with_state(State::is_damaged) == Some(true),
            _ => (self.front.get()).is_some_and(|shard| shard.state().is_damaged()),
        };
        if is_damaged && self.has_others() {
            return Err(StorageError::Corrupt("its store is damaged".into()));
        }
        Ok(())
    }

    /// Whether other copies count, too.
    pub fn has_others(&self) -> bool {
        let voters = &self.copies.voters;
        voters.iter().any(|n| u64::from(*n) != self.settings.id)
    }

    /// Whether there is work that can be done while nothing else is waiting.
    pub fn has_work(&self) -> bool {
        match &self.role {
            Role::Follows { .. } => self.front.with_state(State::has_work) == Some(true),
            _ => self.front.get().is_some_and(|shard| shard.has_work()),
        }
    }

    /// Does a small piece of that work.
    pub fn work(&mut self) -> Result<(), StorageError> {
        match &mut self.role {
            Role::Follows { .. } => self.front.change_state(|state| {
                state.work()?;
                Ok(None)
            }),
            Role::Leads { .. } => self.front.change(Shard::work),
            Role::Between => Ok(()),
        }
    }

    /// Goes on with a read that has paused, under the same conditions as [`Self::handle`].
    pub fn read_on(&mut self, pace: &Pace) -> Result<(), StorageError> {
        assert!(self.has_time(), "it leads and has time");
        // Others can look at the shard meanwhile.
        let next = self.front.change(|shard| Ok(shard.next_paused()))?;
        let shard = self.front.get().expect("it leads");
        let rest = next.and_then(|Rest(read)| shard::read(shard.state(), read, pace));
        drop(shard);
        self.pause(rest.into_iter().collect())
    }

    /// Whether frames are missing that this copy once had.
    #[cfg(test)]
    pub fn has_lost(&self) -> bool {
        self.raft.store().lost().is_some()
    }

    #[cfg(test)]
    pub fn confirmed(&self) -> u64 {
        self.confirmed
    }

    /// The log, with what is not confirmed.
    #[cfg(test)]
    pub fn frame_count(&self) -> u64 {
        self.raft.store().count()
    }

    #[cfg(test)]
    pub fn frame(&self, index: u64) -> Result<Vec<u8>, StorageError> {
        self.raft.store().frame(index)
    }

    #[cfg(test)]
    pub fn term_and_vote(&self) -> (Epoch, u64) {
        let vote = self.raft.store().vote();
        (vote.term, vote.to)
    }
}

impl<S: Storage, T> Drop for Replica<S, T> {
    /// Others can still have the front, but the files of the store must be free.
    fn drop(&mut self) {
        self.front.set(None);
    }
}

fn asks_for_votes(message: &Message) -> bool {
    let kind = message.get_msg_type();
    [MessageType::MsgRequestVote, MessageType::MsgRequestPreVote].contains(&kind)
}

/// Adds a frame to the state. The store writes some of it to disk now and then.
fn apply(chain: &mut Chain, frame: &[u8], state: &mut State) -> Result<(), StorageError> {
    use crate::log::Replay;
    if chain.read(frame, state)? != Some(frame.len()) {
        return Err(StorageError::Corrupt("a frame isn't whole".into()));
    }
    state.end_frame(chain.position())
}
