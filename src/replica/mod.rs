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
//!   otherwise tell other shards that a payment was called off, although its successor made it.
//! - **One batch at a time.** So what the shard has in memory is at most that much ahead of what is
//!   confirmed.
//! - **Only what is confirmed goes into the state of a follower and into any store.** Neither can take
//!   something back. If a leader is replaced, its state may have a batch that nobody will ever
//!   confirm, and holds that were never logged. So it is thrown away and made again from the store and
//!   the log.
//! - **Votes and frames are on disk before the others hear of them.**
//!
//! Taking over is the same as opening a shard after a crash: see [`Shard::recover`]. The term is the epoch
//! of the frames.
//!
//! There are no threads, clocks or connections here. Whoever has a copy must bring it the messages of
//! the others and call [`Replica::tick`] at regular intervals, and then [`Replica::run`].

mod frames;
mod vote;

use std::io;
use std::mem;

use raft::prelude::{Entry, Message, MessageType};
use raft::{Config, RawNode, StateRole};

use self::frames::Frames;
use self::vote::Vote;
pub(crate) use self::vote::VoteFile;
use crate::log::{Chain, Log, LogIdentity, MAX_PAYLOAD};
use crate::numbers::Time;
use crate::pace::Pace;
use crate::shard::{Input, Output, Shard};
use crate::state::State;
use crate::storage::{Directory, Storage, StorageError};

/// Ticks between two signs of life of a leader.
const HEARTBEAT: usize = 2;
/// How many ticks without one a follower waits before it wants to lead. The exact number is random and
/// up to twice this, so that rarely two of them try at once.
const PATIENCE: usize = 10;
/// How many messages with frames may be on their way to a copy. All of them are in memory, and each can
/// have 4 MiB. A copy that was away can miss a lot, and so can the others on its node.
const MAX_ON_THE_WAY: usize = 4;

/// Opens the directory of the store again and again.
pub(crate) type OpenDirectory = Box<dyn Fn() -> io::Result<Box<dyn Directory>> + Send>;

pub(crate) struct Settings {
    pub identity: LogIdentity,
    /// The number of this copy, from 1.
    pub id: u64,
    /// The numbers of all copies.
    pub copies: Vec<u64>,
    /// How much new data is kept in memory before it goes to the store, in bytes.
    pub memory: usize,
    /// Instead of a random number of ticks, so that a simulation can be repeated.
    pub patience: Option<usize>,
}

/// What has happened.
pub(crate) enum Event<T> {
    /// This copy leads now, in this term. All leaders of earlier terms have nothing to say any more.
    Leads(u64),
    /// It doesn't any more. Whoever waits for an answer from it won't get one, and the outcome is
    /// unknown.
    Follows,
    /// What the shard says.
    Says(Vec<Output<T>>),
}

pub(crate) struct Replica<S: Storage, T> {
    settings: Settings,
    open_directory: OpenDirectory,
    raft: RawNode<Frames<S>>,
    role: Role<T>,
    /// How many frames are certainly confirmed. The state has exactly these, except for the batch of a
    /// leader.
    confirmed: u64,
    batches: u64,
}

enum Role<T> {
    Follows {
        state: Box<State>,
        /// Follows the log up to what is confirmed.
        chain: Chain,
    },
    Leads {
        term: u64,
        shard: Box<Shard<Proposals, T>>,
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

fn corrupt(e: raft::Error) -> StorageError {
    StorageError::Corrupt(e.to_string())
}

impl<S: Storage, T> Replica<S, T> {
    /// Opens the files of a copy. It follows until it hears of the others.
    pub fn open(
        settings: Settings,
        storage: S,
        vote: VoteFile,
        open_directory: OpenDirectory,
    ) -> Result<Self, StorageError> {
        let identity = &settings.identity;
        let (state, position) = State::open(open_directory()?, identity, settings.memory)?;
        let copies = settings.copies.clone();
        let frames = Frames::open(storage, identity, position, vote, copies)?;
        let confirmed = frames.confirmed();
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
            max_size_per_msg: 4 * MAX_PAYLOAD as u64,
            max_inflight_msgs: MAX_ON_THE_WAY,
            disable_proposal_forwarding: true,
            ..Config::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        Ok(Self {
            raft: RawNode::new(&config, frames, &logger).map_err(corrupt)?,
            role: Role::Follows {
                state: Box::new(state),
                chain: Chain::new(identity, position),
            },
            settings,
            open_directory,
            confirmed,
            batches: 0,
        })
    }

    /// Time goes on.
    pub fn tick(&mut self) {
        self.raft.tick();
    }

    /// Takes a message of another copy. They can get lost, arrive twice or overtake each other.
    ///
    /// After an error the copy must be dropped.
    pub fn receive(&mut self, message: Message) -> Result<(), StorageError> {
        // A leader only calls frames confirmed that this copy has told it are on disk. If one is
        // missing, the log was damaged since, and Raft would panic.
        let last = self.raft.raft.raft_log.last_index();
        if message.get_msg_type() == MessageType::MsgHeartbeat
            && message.term >= self.raft.raft.term
            && message.commit > last
        {
            return Err(StorageError::Corrupt(format!(
                "the log ends with frame {last}, but this copy has confirmed frame {}",
                message.commit
            )));
        }
        // It may be too old, or from somebody who isn't a copy. Then there is nothing to do.
        let _ = self.raft.step(message);
        Ok(())
    }

    /// The shard, if this copy leads and nothing waits to be confirmed. It may only be used to read and
    /// for work on the store.
    pub fn shard(&mut self) -> Option<&mut Shard<Proposals, T>> {
        let is_leader = self.raft.raft.state == StateRole::Leader;
        match &mut self.role {
            Role::Leads {
                term,
                shard,
                batch: None,
            } if is_leader && *term == self.raft.raft.term => Some(shard),
            _ => None,
        }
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
        let shard = self.shard().expect("it leads and has time");
        shard.handle(inputs, now)?;
        self.propose();
        Ok(())
    }

    /// Like [`Shard::remind`], under the same conditions as [`Self::handle`].
    pub fn remind(&mut self, now: Time) -> Result<(), StorageError> {
        let shard = self.shard().expect("it leads and has time");
        shard.remind(now)?;
        self.propose();
        Ok(())
    }

    /// Asks the others to confirm what the shard has just done.
    fn propose(&mut self) {
        let Role::Leads { shard, batch, .. } = &mut self.role else {
            unreachable!("only a leader does something");
        };
        self.batches += 1;
        let frames = mem::take(&mut shard.storage_mut().0);
        let is_empty = frames.is_empty();
        for frame in frames {
            let proposed = self.raft.propose(Vec::new(), frame);
            proposed.expect("a leader takes everything from itself");
        }
        *batch = Some(Batch {
            number: self.batches,
            last: (!is_empty).then(|| self.raft.raft.raft_log.last_index()),
        });
        if is_empty {
            // If the answers get lost, Raft asks again with the next sign of life.
            self.raft.read_index(self.batches.to_le_bytes().to_vec());
        }
    }

    /// Does what follows from everything since the last call. Gives `send` the messages for other
    /// copies.
    pub fn run(&mut self, mut send: impl FnMut(Message)) -> Result<Vec<Event<T>>, StorageError> {
        let mut events = Vec::new();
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
            ready.take_messages().into_iter().for_each(&mut send);
            let confirmations = ready.take_read_states();
            if let Some(state) = ready.hs() {
                let vote = Vote {
                    term: state.term,
                    to: state.vote,
                };
                // What is confirmed is not written down, because the others will say it again.
                if vote != self.raft.store().vote() {
                    self.raft.mut_store().set_vote(vote)?;
                }
            }
            self.raft.mut_store().append(ready.entries())?;
            let promises = ready.take_persisted_messages();
            promises.into_iter().for_each(&mut send);
            let mut confirmed = ready.take_committed_entries();
            let mut rest = self.raft.advance_append(ready);
            rest.take_messages().into_iter().for_each(&mut send);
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
        if self.raft.raft.state == StateRole::Leader && self.raft.raft.term == term {
            return Ok(());
        }
        // This drops the old state first, because two can't use one directory.
        self.role = Role::Between;
        events.push(Event::Follows);
        let identity = &self.settings.identity;
        let directory = (self.open_directory)()?;
        let (mut state, position) = State::open(directory, identity, self.settings.memory)?;
        let mut chain = Chain::new(identity, position);
        let frames = self.raft.store();
        for index in frames.count_before(chain.position())? + 1..=self.confirmed {
            apply(&mut chain, &frames.frame(index)?, &mut state)?;
        }
        self.role = Role::Follows {
            state: Box::new(state),
            chain,
        };
        Ok(())
    }

    /// Takes in the next frame that is confirmed.
    fn confirm(&mut self, entry: &Entry, events: &mut Vec<Event<T>>) -> Result<(), StorageError> {
        assert_eq!(entry.index, self.confirmed + 1, "frames have no gaps");
        let is_last = match &mut self.role {
            Role::Follows { state, chain } => {
                let frame = self.raft.store().frame(entry.index)?;
                apply(chain, &frame, state)?;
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
            self.lead(entry.term)?;
            events.push(Event::Leads(entry.term));
        }
        Ok(())
    }

    fn leads(&self) -> bool {
        matches!(self.role, Role::Leads { .. })
    }

    fn lead(&mut self, term: u64) -> Result<(), StorageError> {
        let Role::Follows { state, chain } = mem::replace(&mut self.role, Role::Between) else {
            unreachable!("only a follower can become the leader");
        };
        let identity = &self.settings.identity;
        let log = Log::continue_at(Proposals::default(), identity, chain.position(), term);
        let mut shard = Shard::new(log, *state, identity);
        #[cfg(test)]
        shard.set_first_pace(|| Pace::rows(1));
        shard.recover()?;
        self.role = Role::Leads {
            term,
            shard: Box::new(shard),
            batch: None,
        };
        self.propose();
        Ok(())
    }

    /// The batch is confirmed, so everybody may hear of it.
    fn finish_batch(&mut self, events: &mut Vec<Event<T>>) -> Result<(), StorageError> {
        let Role::Leads { shard, batch, .. } = &mut self.role else {
            unreachable!("only a leader has one");
        };
        *batch = None;
        events.push(Event::Says(shard.confirm()));
        shard.maintain()
    }

    /// Whether there is work that can be done while nothing else is waiting.
    pub fn has_work(&self) -> bool {
        match &self.role {
            Role::Follows { state, .. } => state.has_work(),
            Role::Leads { shard, .. } => shard.has_work(),
            Role::Between => false,
        }
    }

    /// Does a small piece of that work.
    pub fn work(&mut self) -> Result<(), StorageError> {
        match &mut self.role {
            Role::Follows { state, .. } => state.work(),
            Role::Leads { shard, .. } => shard.work(),
            Role::Between => Ok(()),
        }
    }

    /// Goes on with a read that has paused, under the same conditions as [`Self::handle`].
    pub fn read_on(&mut self, pace: &Pace) {
        self.shard().expect("it leads and has time").read_on(pace);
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
    pub fn frame(&self, index: u64) -> Vec<u8> {
        self.raft.store().frame(index).unwrap()
    }

    #[cfg(test)]
    pub fn term_and_vote(&self) -> (u64, u64) {
        let vote = self.raft.store().vote();
        (vote.term, vote.to)
    }
}

/// Adds a frame to the state. The store writes some of it to disk now and then.
fn apply(chain: &mut Chain, frame: &[u8], state: &mut State) -> Result<(), StorageError> {
    use crate::log::Replay;
    if chain.read(frame, state)? != Some(frame.len()) {
        return Err(StorageError::Corrupt("a frame isn't whole".into()));
    }
    state.end_frame(chain.position())
}
