//! One shard's logic: a single writer that takes requests in order, with no locks and no threads.
//!
//! [`Shard::handle`] handles a batch of inputs and writes their records with one sync. Only then does
//! [`Shard::confirm`] return the replies and messages. Nothing leaves a shard before the records behind
//! it are on disk, which is the rule that the protocol below depends on.
//!
//! There are two steps because a shard can have copies one day. Then its records also have to be on
//! other machines before anything leaves it. Until that is certain, they can still be taken back: the
//! shard is dropped, the log is cut, and all is as if the batch had never arrived. [`Shard::recover`]
//! and [`Shard::remind`] have to be confirmed in the same way.
//!
//! # Transactions across shards
//!
//! Each row is on the shard that its key belongs to, which knows whether the key is taken. One of
//! these shards coordinates, best one on the client's node.
//!
//! 1. The coordinator checks its part, logs a hold and sends every other shard its part, at the same time.
//! 2. Each participant checks its part, logs a hold and votes yes, or logs nothing and votes no.
//! 3. Once all shards have logged their holds, the transaction is final, and the client gets its answer. No record says so: it
//!    follows from the holds, and so does the posting time, which is just after the last of them. The coordinator logs that
//!    it made its part. If there was a no, it logs that it has released its part, and the client hears of that afterwards.
//! 4. Each participant receives `Resolve` and logs that it made or released its part.
//!
//! So a client waits for one disk sync, or two that go on at about the same time. If one thread has all of these shards to
//! itself, it does all steps with one sync, see `src/together.rs`. If nothing is in the way then, it needs no holds or votes:
//! each shard logs `Applied` for its part, all with the same time.
//!
//! What step 4 logs isn't synced on its own, but with the next batch that has something else to write, or at the next
//! [`Shard::remind`], so that a shard that is good doesn't depend on another one's disk for long. `Resolve` only leaves once
//! the outcome is in the coordinator's log, which never forgets it. So if a crash comes first, the participant still has its hold
//! and asks again. Others can see the part before it is in this log, because the outcome is on disk already.
//!
//! If a shard finds that a write was already made, the coordinator starts again without that write.
//!
//! A shard does step 1, 2, 3 or 4 for a part with many rows bit by bit, with other transactions in between, see
//! `src/shard/job.rs`.
//!
//! Two undecided transactions can want the same key, for example when a client sends one twice. A
//! coordinator waits for the other transaction before it holds anything. A participant makes a
//! later attempt wait for an earlier one. It refuses the opposite, and that coordinator then lets
//! go of its holds and starts again as the later one. So nobody waits in a circle. When a hold ends,
//! the parts of other shards that wait for it go before new transactions, so that starting again
//! comes to an end too.
//!
//! That needs one place where they wait. Clients of different nodes prefer different coordinators for the same rows, and those of
//! one node could wait or be sent back for as long as others keep coming. So a coordinator that isn't on the shard of the first
//! write hands the transaction over to that one as soon as another transaction is in the way, see [`Output::Forward`].
//!
//! Across several shards it may not. Transactions with the same keys and different coordinators can
//! send each other back again and again, if their messages keep arriving in the same order. So one
//! rests after every [`MAX_TRIES`] times that it was sent back. It holds nothing meanwhile, so
//! the others can finish. Each rest has another length, and they get longer.
//!
//! After a crash, a coordinator doesn't know the votes of the attempts that it still holds, but a client can have its answer
//! already. So it asks the participants whether they hold their parts. If all do, the transaction is made. If one doesn't, nobody
//! can have an answer, and it is called off. That participant first logs that it has [refused](Record::Refused) the attempt,
//! because its part can still be on its way. Otherwise a leader that was replaced and doesn't know it could get its vote later, and tell
//! the client that all is well. While a participant can't be reached, the coordinator has to wait, and refuses whatever needs the same rows.
//! It tells the others that ask about the attempt, so that they do the same.
//!
//! The attempts that the coordinator has no hold for and hasn't made were called off, or it crashed before the hold was in the log. A
//! participant asks about each hold it still has, and hears "aborted" then.
//!
//! That is only right if the coordinator never gives a new attempt the number of a forgotten one. A
//! participant that still holds a part of the old attempt would hear about the new one. So the
//! coordinator logs [`Record::Attempts`] before any message can leave with a number that the last such
//! record doesn't cover. After a restart it starts behind all numbers that this covers.
//!
//! # Lost messages
//!
//! Messages can get lost, arrive twice or overtake each other, and shards can restart one by one.
//! [`Shard::remind`] is called now and then. It sends `Prepare` again to shards that have not voted,
//! and asks again about holds of other shards. Repeats do no harm:
//!
//! - A participant that already holds its part votes yes again.
//! - A `Prepare` that arrives after its attempt has ended makes a new hold only if the attempt was
//!   aborted. The participant then asks about it like about any other. If the attempt was posted, the
//!   participant remembers that and does nothing. It must not go by its rows, because the one that the
//!   attempt made can be gone again, and an amount could be added to a row twice. For attempts from
//!   so long ago that it doesn't remember, it votes "start again", which does nothing if they have ended.
//! - The outcome follows from the holds in all logs, or from a release in the coordinator's, and it never changes. The
//!   participants only hear of it from the coordinator, once that has logged it.
//!
//! # Refusals
//!
//! A client can see a row before the row's shard has heard that it was committed. So a write of a row
//! that a transaction holds waits for the end of the hold, and only then can it be refused because the
//! row isn't what it expects.
//!
//! # Updates
//!
//! A [`Write::Update`] says how to change a row instead of what comes out. The shard works that out
//! when it holds or makes the change, from the row that is there then. So many transactions can
//! change the same row one after another, and none of them has to start again because of the others. The
//! hold and the log have only the result. If an attempt starts again, so does this. An update can also bring
//! a row to insert if there is none, for `ON CONFLICT DO UPDATE`.
//!
//! Updates that only add to numbers don't even take turns. The hold and the log have the amounts, as a
//! [`LoggedWrite::Add`], and the shard makes them to whatever is there when it hears that they are
//! posted. So many undecided transactions can hold the same row for that. Each also has limits, such as
//! a balance that must be enough, and `src/adders.rs` makes sure that all of them hold whatever becomes
//! of the others. Everything else that wants the row waits until all of these have ended. If something
//! does wait, no others may join, or it could wait forever.
//!
//! A [`Write::Unchanged`] is for a row that a transaction has read and relies on. Any number of undecided
//! transactions can hold a row for that, and whoever wants to change it waits for them.
//!
//! A [`Write::Exists`] is for a row that another one refers to. Such a hold only keeps the row from being
//! deleted. Whoever deletes a row has looked for others that refer to it, as of some time. The shard remembers when a
//! row was last needed, and refuses the deletion if that was later, see `src/references.rs`.
//!
//! The additions can be posted in another order than that of their posting times. If one comes that is earlier
//! than what the row has already, the state also changes what the row was in between. No read has seen
//! that yet, see [`State::latest_time`].
//!
//! # Dropped and altered tables
//!
//! A drop is one transaction with a [`Write::ChangeTables`] for every shard, so a table is gone everywhere or nowhere.
//! While it is undecided, whatever comes for the table waits, and afterwards it is refused for ever, because each shard
//! keeps the numbers of all that was dropped. The drop itself doesn't wait for holds that were there before. If their
//! transactions are posted later, they do nothing to the table. Shard 0 knows all tables, and refuses the drop if others
//! were changed since the client looked for what depends on them.
//!
//! A table gets a new definition in the same way. Only shard 0 has the definition, and all count how often a table got a
//! new one. A transaction says which count its client knows, and is refused if there has been another since, and so is a
//! read. Rows never change with the definition: those that are there, or are posted later by a transaction that was
//! held before, can have fewer columns than the table. The session and the indexes know what these have instead.
//!
//! A new constraint has to hold for those rows too. So before the session looks at all rows, it waits until everything
//! has ended that the shards held when the new definition was there, see `HoldsHaveEnded`. Then nobody is left who
//! could still write a row without knowing the constraint.
//!
//! # Reads
//!
//! A client can have its answer before a participant has heard the decision. So a read first waits
//! for the holds of other shards that were there when it arrived. That way it sees every transaction
//! that was confirmed before it was sent. If others add to a row meanwhile, it can have to wait for some
//! of those too, see [`Shard::go_on`].
//!
//! If a read has to wait for nothing, the thread that wants to know can look at the state itself, see [`Shard::settled`].
//! It can do so even while the disk works on a batch, and then it sees what was there before.
//!
//! A read of several shards has to see the same transactions on all of them. It first asks each one
//! for its clock and takes the highest, so everything that was confirmed before has an earlier time.
//! Then each shard answers as of that time. It moves its own clock there, so that it posts nothing
//! before it any more, and waits for the holds that it had already. [`Record::Ceiling`] keeps that
//! promise over a restart.
//!
//! A read of many rows would hold up everything else, so it pauses after a while and goes on later.
//! What it has not seen yet can change in between, but not what was there at its time, because the state
//! remembers what the last changes of rows replaced.
//!
//! # Backups
//!
//! Every message has the sender's clock, and the receiver moves past it before it writes anything. So
//! if one record is the reason for another, on any shard, it has an earlier timestamp. If all logs are
//! cut at the same time, each of them has the reasons for everything that is in the others. That is
//! what the shards could also have found on their disks after a crash, with all messages lost, and
//! [`Shard::recover`] finishes it. `src/backup.rs` makes use of that, and [`Input::End`] is for it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use hashbrown::{HashMap, HashSet};
use serde::{Deserialize, Serialize};

use crate::keyed::{KeyMap, KeySet};
use crate::log::{Log, LogIdentity, LogPosition, MAX_PAYLOAD};
use crate::numbers::{AttemptNumber, Epoch, Lsn, ShardCount, StepNumber, Time};
use crate::pace::Pace;
use crate::record::{Attempt, Copies, Entry, Key, LoggedWrite, Record};
use crate::state::{Checked, HasPosted, Hold, Part, Problem, State};
use crate::storage::{Directory, Storage, StorageError};
use crate::types::{
    CommitReceipt, Duplicate, Reject, RowKey, ShardId, Steps, Transaction, Unreferenced, Versions,
    Write,
};

mod attempts;
mod job;
mod message;
mod pending;
mod reads;

use job::Job;
pub(crate) use job::Ready;
pub(crate) use message::{CommitResult, Input, Output, PeerMessage, ReadFn, Rest, Scope};
use message::{No, Prepared, TellEnd, TellTime, Vote};
pub(crate) use pending::Pending;
use pending::Votes;
pub(crate) use pending::is_too_large;
pub(crate) use reads::read;
use reads::{Before, WaitingRead};

/// The most bytes that the writes of one transaction can take. A shard's part must fit in one
/// record, next to a list of up to 65,534 participants.
pub(crate) const MAX_TRANSACTION: usize = MAX_PAYLOAD / 4 * 3;

/// How far ahead of a read a [`Record::Ceiling`] is. So a shard with many reads and no writes
/// makes only one per second. After a restart its clock can be ahead by this much.
const CEILING_MARGIN: Duration = Duration::from_secs(1);

/// How many attempts one [`Record::Attempts`] covers. A restart skips the rest of them, and there are
/// enough numbers for that.
const ATTEMPTS_AT_ONCE: u64 = if cfg!(test) { 8 } else { 1 << 20 };

/// How many decisions of other shards can wait to be written.
const MAX_UNWRITTEN: usize = if cfg!(test) { 8 } else { 1_000 };

/// How often a transaction can be sent back before it rests until a later [`Shard::remind`].
const MAX_TRIES: u32 = 8;

/// How long a read runs before others get their turn. So this is about how long a large query can
/// hold up a transaction on each shard that this touches.
pub(crate) const READING_TIME: Duration = Duration::from_micros(250);

/// The time of a shard. It only goes forward. While nobody changes the shard, others can move it too.
struct Clock(AtomicU64);

impl Clock {
    fn new(at: Time) -> Self {
        Self(AtomicU64::new(at.get()))
    }

    fn get(&self) -> Time {
        Time::new(self.0.load(Ordering::SeqCst))
    }

    fn raise(&self, at: Time) {
        self.0.fetch_max(at.get(), Ordering::SeqCst);
    }

    /// Goes to a time that nobody has seen yet.
    fn next(&mut self) -> Time {
        self.raise(self.get().next());
        self.get()
    }
}

pub(crate) struct Shard<S, T> {
    id: ShardId,
    shard_count: ShardCount,
    /// Not here while [`Unwritten`] has it.
    log: Option<Log<S>>,
    state: State,
    /// What the shard was before the batch that [`Unwritten`] has.
    before: Option<Before>,
    /// Records that are already applied to `state` but not on disk yet: those of the current batch, and before them
    /// decisions of other shards from earlier ones, see [`Self::handle_unwritten`].
    unwritten: Vec<Entry>,
    /// What stays true even if the batch is lost.
    certain: Vec<Output<T>>,
    outputs: Vec<Output<T>>,
    /// Whether it has reserved numbers for attempts since the last [`Self::take_early`].
    has_reserved: bool,
    /// The message that it handles in steps, see `src/shard/job.rs`.
    job: Option<Job<T>>,
    /// Transactions that this shard coordinates and has not decided, by the number of their attempt.
    pending: HashMap<AttemptNumber, Pending<T>>,
    /// Attempts of this shard that were undecided at a crash, with the answers of the others. Nobody waits for their outcome.
    recovering: BTreeMap<AttemptNumber, Votes>,
    /// Transactions that were sent back too often, with the calls of [`Shard::remind`] until they
    /// start again.
    resting: Vec<(u64, Pending<T>)>,
    /// The number of the next attempt that this shard coordinates.
    next_attempt: AttemptNumber,
    /// Whether the last batch still waits for [`Shard::confirm`].
    is_unconfirmed: bool,
    /// Reads that run once the batch is confirmed, because they may see its records.
    ready: Vec<ReadFn>,
    /// Reads that fail once the batch is confirmed, because they need a shard that has stopped.
    failed: Vec<(ReadFn, ShardId)>,
    /// Reads that have paused. They take turns.
    paused: VecDeque<Rest>,
    /// How long a read may take before it has to pause for the first time.
    first_pace: fn() -> Pace,
    /// Who wants to know the time, or where the log ends, once the batch is confirmed.
    times: Vec<(TellTime, Time)>,
    ends: Vec<TellEnd>,
    /// What waits for each hold to end.
    waiting: BTreeMap<Attempt, Vec<Waiter<T>>>,
    waiting_reads: HashMap<u64, WaitingRead>,
    next_read: u64,
    /// Parts of other shards' attempts that wait.
    waiting_parts: BTreeMap<Attempt, Prepared>,
    /// Attempts that were waiting for a message at the last [`Shard::remind`].
    overdue: BTreeSet<Attempt>,
    stopped_peers: HashSet<ShardId>,
    /// The highest timestamp this shard has used or received.
    clock: Clock,
}

/// The records of a batch that is in the state already, with the log that they belong to.
pub(crate) struct Unwritten<S> {
    log: Log<S>,
    entries: Vec<Entry>,
}

impl<S: Storage> Unwritten<S> {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns once they are on disk. After an error the shard must be dropped, as after one of [`Shard::handle`].
    pub fn write(&mut self) -> Result<(), StorageError> {
        Ok(self.log.append(&self.entries)?)
    }

    /// See [`Log::new_frames`].
    pub fn new_frames(&mut self) -> (u64, Vec<u8>) {
        self.log.new_frames(&self.entries)
    }

    /// See [`Log::write_frames`].
    pub fn write_frames(&mut self, offset: u64, frames: &[u8]) -> Result<(), StorageError> {
        Ok(self.log.write_frames(offset, frames)?)
    }
}

/// What can be done with a shard while the same thread has all others of the transaction too.
pub(crate) trait Direct<T> {
    /// The latest time that it has seen.
    fn clock(&self) -> Time;

    /// Checks its part of a transaction. Returns nothing if the part can't be made now, for example because a row is held or
    /// was already made. `now` is the wall clock.
    fn check(
        &mut self,
        now: Time,
        part: &[(usize, Write)],
        pending: &Pending<T>,
    ) -> Result<Option<Vec<LoggedWrite>>, StorageError>;

    /// Makes what [`Self::check`] has returned, without a hold. The time must be the same for all shards of the transaction,
    /// and later than what any of them has seen.
    fn make(&mut self, at: Time, writes: Vec<LoggedWrite>) -> Result<(), StorageError>;

    /// Coordinates a transaction in the usual way.
    fn start(&mut self, pending: Pending<T>) -> Result<(), StorageError>;

    /// Answers a client.
    fn answer(&mut self, to: T, result: CommitResult);
}

enum Waiter<T> {
    /// A key of `waiting_reads`.
    Read(u64),
    /// A key of `waiting_parts`.
    Part(Attempt),
    Commit(Box<Pending<T>>),
}

impl<S: Storage, T> Shard<S, T> {
    /// Opens the shard's store in `directory`, and replays the part of the log that it doesn't have.
    /// Call [`Self::recover`] before anything else.
    ///
    /// About `memory` bytes of new data are kept in memory before they go to the store.
    pub fn open(
        storage: S,
        directory: Box<dyn Directory>,
        identity: &LogIdentity,
        memory: usize,
    ) -> Result<Self, StorageError> {
        let (mut state, position) = State::open(directory, identity, memory)?;
        let log = Log::open(storage, identity, position, &mut state)?;
        Ok(Self::new(log, state, identity))
    }

    /// See [`Log::reserve_ahead`].
    pub fn reserve_ahead(&mut self, step: u64) {
        self.log_mut().reserve_ahead(step);
    }

    /// Writes what is left, and gives back the space that was reserved. See [`Log::release`].
    pub fn close_log(&mut self) -> Result<(), StorageError> {
        self.write_rest()?;
        // It can have frames that only the journal has synced.
        self.log_mut().sync()?;
        self.log_mut().release();
        Ok(())
    }

    /// Writes what [`Self::handle_unwritten`] has left for later.
    pub fn write_rest(&mut self) -> Result<(), StorageError> {
        assert!(!self.is_unconfirmed, "it may be taken back");
        assert!(!self.has_job(), "nobody goes on with it");
        self.flush()?;
        self.is_unconfirmed = false;
        Ok(())
    }

    /// `state` must be exactly what the log has. Call [`Self::recover`] before anything else.
    pub fn new(log: Log<S>, state: State, identity: &LogIdentity) -> Self {
        Self {
            // The last record can be a hold, see `Self::write`.
            clock: Clock::new(log.position().last_at.next().max(state.ceiling())),
            next_attempt: AttemptNumber::of_record(log.position().next_lsn).max(state.attempts()),
            id: identity.shard,
            shard_count: identity.shard_count,
            log: Some(log),
            state,
            before: None,
            unwritten: Vec::new(),
            outputs: Vec::new(),
            certain: Vec::new(),
            has_reserved: false,
            job: None,
            pending: HashMap::new(),
            recovering: BTreeMap::new(),
            resting: Vec::new(),
            is_unconfirmed: false,
            ready: Vec::new(),
            failed: Vec::new(),
            paused: VecDeque::new(),
            first_pace: || Pace::time(READING_TIME),
            times: Vec::new(),
            ends: Vec::new(),
            waiting: BTreeMap::new(),
            waiting_reads: HashMap::new(),
            next_read: 0,
            waiting_parts: BTreeMap::new(),
            overdue: BTreeSet::new(),
            stopped_peers: HashSet::new(),
        }
    }

    /// Where the log writes to.
    pub fn storage_mut(&mut self) -> &mut S {
        self.log_mut().storage_mut()
    }

    /// Sets the epoch with which this node has the shard. See [`Log::set_epoch`].
    pub fn set_epoch(&mut self, epoch: Epoch) -> Result<(), StorageError> {
        self.log_mut().set_epoch(epoch)
    }

    /// Starts to finish what a crash interrupted. [`Self::confirm`] then returns messages that tell
    /// other shards about aborts, and ask them for decisions.
    pub fn recover(&mut self) -> Result<(), StorageError> {
        let holds: Vec<Attempt> = self.state.holds().into_keys().collect();
        for attempt in holds {
            if attempt.coordinator == self.id {
                self.recover_own(attempt.number)?;
            } else {
                let hold = attempt.number;
                self.send(attempt.coordinator, PeerMessage::Query { hold });
            }
        }
        self.flush()
    }

    /// Handles a batch, and confirms it at once.
    pub fn step(
        &mut self,
        inputs: impl IntoIterator<Item = Input<T>>,
        now: Time,
    ) -> Result<Vec<Output<T>>, StorageError> {
        self.handle(inputs, now)?;
        Ok(self.confirm())
    }

    /// Handles a batch in order, and writes its records. `now` is the wall clock. Must
    /// be followed by [`Self::confirm`] before anything else.
    ///
    /// After an error the shard must be dropped, because `state` is ahead of the disk.
    pub fn handle(
        &mut self,
        inputs: impl IntoIterator<Item = Input<T>>,
        now: Time,
    ) -> Result<(), StorageError> {
        self.take_in(inputs, now)?;
        self.flush()
    }

    /// Does the same as [`Self::handle`], but leaves the writing to the caller. Until [`Self::written`] is called,
    /// nothing else can be done with the shard, except that [`Self::settled`] still gives what was there before.
    ///
    /// If all that the batch writes is what other shards have decided, that stays here until something else has to be
    /// written, or until [`Self::remind`]. Should a crash come first, the shard still has the holds, and asks for the decisions again.
    pub fn handle_unwritten(
        &mut self,
        inputs: impl IntoIterator<Item = Input<T>>,
        now: Time,
    ) -> Result<Unwritten<S>, StorageError> {
        self.batch_unwritten(|shard| shard.take_in(inputs, now))
    }

    /// The next batch takes long to be confirmed. Until [`Self::confirm`], [`Self::settled`] gives what is there now.
    pub fn keep_before(&mut self) {
        assert!(!self.is_unconfirmed, "one batch at a time");
        self.before = Some(Before::new(self));
    }

    fn batch_unwritten(
        &mut self,
        work: impl FnOnce(&mut Self) -> Result<(), StorageError>,
    ) -> Result<Unwritten<S>, StorageError> {
        assert!(!self.is_unconfirmed, "one batch at a time");
        self.before = Some(Before::new(self));
        work(self)?;
        self.is_unconfirmed = true;
        let id = self.id;
        let can_wait = |e: &Entry| match e.record {
            Record::Posted { attempt, .. } | Record::Released { attempt } => {
                attempt.coordinator != id
            }
            _ => false,
        };
        let entries = match self.ends.is_empty()
            && self.unwritten.len() < MAX_UNWRITTEN
            && self.unwritten.iter().all(can_wait)
        {
            true => Vec::new(),
            false => std::mem::take(&mut self.unwritten),
        };
        Ok(Unwritten {
            log: self.log.take().expect("nobody else writes it"),
            entries,
        })
    }

    /// Handles a part of a batch that goes on with messages from other shards, see `src/together.rs`. Returns the messages
    /// for the shards that `is_member` is about, and keeps everything else. [`Self::end_batch`] must follow at last.
    pub fn handle_part(
        &mut self,
        inputs: impl IntoIterator<Item = Input<T>>,
        now: Time,
        is_member: &dyn Fn(ShardId) -> bool,
    ) -> Result<Vec<Output<T>>, StorageError> {
        if self.before.is_none() {
            self.before = Some(Before::new(self));
        }
        self.take_in(inputs, now)?;
        let is_for_member = |output: &mut Output<T>| match output {
            Output::Send { to, .. } => is_member(*to),
            Output::Reply { .. } | Output::Forward { .. } => false,
        };
        Ok(self.outputs.extract_if(.., is_for_member).collect())
    }

    /// Makes changes in a batch that [`Self::end_batch`] ends.
    pub fn change(&mut self) -> &mut dyn Direct<T> {
        if self.before.is_none() {
            self.before = Some(Before::new(self));
        }
        self
    }

    /// Ends such a batch. As after [`Self::handle_unwritten`], everything has to be written now.
    pub fn end_batch(&mut self) -> Unwritten<S> {
        if self.before.is_none() {
            self.before = Some(Before::new(self)); // It got no message.
        }
        self.is_unconfirmed = true;
        Unwritten {
            log: self.log.take().expect("nobody else writes it"),
            entries: std::mem::take(&mut self.unwritten),
        }
    }

    /// Takes the log back, after everything is on disk. Must be followed by [`Self::confirm`]. Gives back the records, because
    /// it can take long to free them, and that can wait.
    pub fn written(&mut self, unwritten: Unwritten<S>) -> Vec<Entry> {
        self.log = Some(unwritten.log);
        self.before = None;
        unwritten.entries
    }

    fn take_in(
        &mut self,
        inputs: impl IntoIterator<Item = Input<T>>,
        now: Time,
    ) -> Result<(), StorageError> {
        assert!(!self.is_unconfirmed, "one batch at a time");
        self.clock.raise(now);
        for input in inputs {
            self.end_job_before(&input)?;
            match input {
                Input::Commit {
                    reply_to,
                    transaction,
                } => {
                    self.clock.raise(transaction.after);
                    match Pending::new(reply_to, transaction) {
                        Ok(pending) => self.start(pending)?,
                        Err((to, reject)) => self.reply(to, Err(reject)),
                    }
                }
                Input::Read { scope, run } => self.on_read(scope, run)?,
                Input::Clock(tell) => self.times.push((tell, self.clock.get())),
                Input::End { at, tell } => {
                    self.close(at)?;
                    self.ends.push(tell);
                }
                Input::Peer { from, at, message } => {
                    self.clock.raise(at);
                    self.on_message(from, message)?;
                }
                Input::PeerStopped(peer) => self.on_peer_stopped(peer)?,
                Input::PeerStarted(peer) => {
                    self.stopped_peers.remove(&peer);
                    let holds: Vec<Attempt> = self.state.holds().into_keys().collect();
                    for attempt in holds {
                        let hold = attempt.number;
                        if attempt.coordinator == peer {
                            self.send(peer, PeerMessage::Query { hold });
                        } else if attempt.coordinator == self.id
                            && self.recovering.contains_key(&hold)
                        {
                            self.ask_again(hold, Some(peer));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// About how many rows the shard has to check or change for this.
    pub fn size_of(&self, input: &Input<T>) -> usize {
        let of_hold = |attempt| self.state.hold(attempt).map_or(0, |hold| hold.writes.len());
        match input {
            Input::Commit { transaction, .. } => transaction.len(),
            Input::Peer { from, message, .. } => match message {
                PeerMessage::Prepare { prepared, .. } => prepared.part.len(),
                PeerMessage::Vote { hold, .. } => of_hold(self.own(*hold)),
                PeerMessage::Resolve { hold, .. } => of_hold(Attempt {
                    coordinator: *from,
                    number: *hold,
                }),
                PeerMessage::Query { .. }
                | PeerMessage::Blocked { .. }
                | PeerMessage::Ask { .. } => 0,
                PeerMessage::Answer { hold, .. } => of_hold(self.own(*hold)),
            },
            _ => 0,
        }
    }

    /// Lets the store write what has come in. Call this after each [`Self::confirm`], when the outputs
    /// are on their way. The store can't take anything back.
    pub fn maintain(&mut self) -> Result<(), StorageError> {
        assert!(!self.is_unconfirmed, "it may be taken back");
        if !self.unwritten.is_empty() {
            return Ok(()); // The state is ahead of the log.
        }
        self.state.maintain(self.position())
    }

    /// Does the first step of [`Self::maintain`]. Returns whether there is more, which is up to [`Self::maintain_on`]. Others can
    /// look at the shard between the steps.
    pub fn start_maintaining(&mut self) -> Result<bool, StorageError> {
        assert!(!self.is_unconfirmed, "it may be taken back");
        if !self.unwritten.is_empty() {
            return Ok(false); // The state is ahead of the log.
        }
        self.state.start_maintaining(self.position())?;
        // Usually there is nothing more, and then nobody has to lock the shard again.
        self.state.keep_up_a_bit()
    }

    /// Does the next step of that. Returns whether there is more.
    pub fn maintain_on(&mut self) -> Result<bool, StorageError> {
        self.state.keep_up_a_bit()
    }

    /// Whether there is work that can be done while no requests are waiting.
    pub fn has_work(&self) -> bool {
        self.state.has_work()
    }

    /// Does a small piece of that work.
    pub fn work(&mut self) -> Result<(), StorageError> {
        self.state.work()
    }

    fn flush(&mut self) -> Result<(), StorageError> {
        let log = self.log.as_mut().expect("nobody else writes it");
        log.append(&self.unwritten)?;
        self.unwritten.clear();
        self.is_unconfirmed = true;
        Ok(())
    }

    fn log_mut(&mut self) -> &mut Log<S> {
        self.log.as_mut().expect("nobody else writes it")
    }

    /// Must be called when nothing can take back the last batch any more. Answers the reads in it, and
    /// returns what the shard has to say.
    pub fn confirm(&mut self) -> Vec<Output<T>> {
        let (outputs, ready) = self.confirm_changes();
        for read in ready {
            self.read(read, &(self.first_pace)());
        }
        outputs
    }

    /// The same without answering the reads. The caller must do so with [`read`] before the next batch, and keep what is
    /// left of them for later.
    pub fn confirm_changes(&mut self) -> (Vec<Output<T>>, Vec<ReadFn>) {
        self.is_unconfirmed = false;
        self.before = None;
        for (tell, time) in std::mem::take(&mut self.times) {
            tell(time);
        }
        for tell in std::mem::take(&mut self.ends) {
            tell(self.position());
        }
        for (read, stopped) in std::mem::take(&mut self.failed) {
            read(Err(stopped), &Pace::to_the_end());
        }
        let mut outputs = std::mem::take(&mut self.certain);
        outputs.append(&mut self.outputs);
        (outputs, std::mem::take(&mut self.ready))
    }

    /// Takes out what the shard has to say that doesn't have to wait for the batch.
    ///
    /// That is the answer to a client once all shards have logged their holds, because that alone makes the transaction final. And
    /// it is the question whether others can hold their parts of new attempts. A shard that has forgotten such an attempt says
    /// that it was called off, and never uses its number again, if that was reserved before the batch.
    pub fn take_early(&mut self) -> Vec<Output<T>> {
        let mut early = std::mem::take(&mut self.certain);
        if std::mem::take(&mut self.has_reserved) {
            return early;
        }
        let is_question = |output: &mut Output<T>| {
            let Output::Send { message, .. } = output else {
                return false;
            };
            matches!(message, PeerMessage::Prepare { .. })
        };
        early.extend(self.outputs.extract_if(.., is_question));
        early
    }

    /// Whether a transaction rests until a later [`Self::remind`].
    #[cfg(test)]
    pub fn is_resting(&self) -> bool {
        !self.resting.is_empty()
    }

    /// Applies a record and queues it for the next flush. Returns its position and timestamp.
    ///
    /// Timestamps never repeat or go back, even if the wall clock does.
    fn write(&mut self, record: Record) -> Result<(Lsn, Time), StorageError> {
        let at = self.clock.next();
        let entry = Entry { at, record };
        let lsn = self.position().next_lsn.after(self.unwritten.len());
        if let Some(before) = &mut self.before {
            before.note(&entry.record, &self.state);
        }
        self.state.apply(lsn, &entry)?;
        if let Record::Held { .. } | Record::Staged { .. } = entry.record {
            // If this is the last hold, the transaction is final once it is written, with the next time. Whoever asks all shards
            // for theirs from then on must not get an earlier one, even if the coordinator doesn't know yet.
            self.clock.raise(at.next());
        }
        self.unwritten.push(entry);
        Ok((lsn, at))
    }

    /// The same for the record of a [`Job`] that makes its writes later.
    fn write_only(&mut self, record: Record) -> Result<(Lsn, Time), StorageError> {
        let at = self.clock.next();
        let entry = Entry { at, record };
        let lsn = self.position().next_lsn.after(self.unwritten.len());
        self.state.apply_without_writes(&entry)?;
        self.unwritten.push(entry);
        Ok((lsn, at))
    }

    fn reply(&mut self, to: T, result: CommitResult) {
        self.outputs.push(Output::Reply { to, result });
    }

    fn send(&mut self, to: ShardId, message: PeerMessage) {
        let at = self.clock.get();
        self.outputs.push(Output::Send { to, at, message });
    }

    fn own(&self, number: AttemptNumber) -> Attempt {
        Attempt {
            coordinator: self.id,
            number,
        }
    }

    /// Sends messages again that may have been lost. Call this now and then while
    /// [`Self::is_waiting`]. It only does something about what was already waiting at the last call.
    /// It also starts transactions again that have rested for long enough, and writes what
    /// [`Self::handle_unwritten`] has left. `now` is the wall clock.
    ///
    /// That can write records, so this must be followed by [`Self::confirm`], which returns the messages.
    /// After an error the shard must be dropped, as after one of [`Self::handle`].
    pub fn remind(&mut self, now: Time) -> Result<(), StorageError> {
        assert!(!self.is_unconfirmed, "one batch at a time");
        // Without this, what starts again would get the time of the last request before its rest.
        self.clock.raise(now);
        let undecided = self.pending.keys().chain(self.recovering.keys());
        let undecided = undecided.map(|hold| self.own(*hold));
        let holds = self.state.holds();
        let foreign = holds.into_keys().filter(|a| a.coordinator != self.id);
        let waiting: BTreeSet<Attempt> = undecided.chain(foreign).collect();
        let overdue = std::mem::replace(&mut self.overdue, waiting);
        for attempt in &overdue & &self.overdue {
            let hold = attempt.number;
            if attempt.coordinator != self.id {
                self.send(attempt.coordinator, PeerMessage::Query { hold });
                continue;
            }
            if self.recovering.contains_key(&hold) {
                self.ask_again(hold, None);
                continue;
            }
            let prepared_at = self.own_hold(hold).prepared_at;
            let pending = &self.pending[&hold];
            let mut parts = pending.parts(self.shard_count);
            parts.retain(|shard, _| pending.votes.missing.contains(shard));
            let prepared = parts.into_iter().map(|(shard, part)| {
                let prepared = Prepared::new(
                    prepared_at,
                    part,
                    &pending.steps,
                    &pending.unreferenced,
                    &pending.versions,
                );
                (shard, prepared)
            });
            for (shard, prepared) in prepared.collect::<Vec<_>>() {
                self.send(shard, PeerMessage::Prepare { hold, prepared });
            }
        }
        for (left, pending) in std::mem::take(&mut self.resting) {
            if left > 1 {
                self.resting.push((left - 1, pending));
            } else {
                self.start(pending)?;
            }
        }
        self.flush()
    }

    /// Writes down that other nodes have the copies from now on. This is a batch of its own, like
    /// [`Self::handle`].
    pub fn change_copies(&mut self, copies: Copies, now: Time) -> Result<(), StorageError> {
        assert!(!self.is_unconfirmed, "one batch at a time");
        self.clock.raise(now);
        self.write(Record::Copies(copies))?;
        self.flush()
    }

    /// Whether this shard waits for a message from another one, or for [`Self::remind`].
    pub fn is_waiting(&self) -> bool {
        self.state.has_holds() || !self.resting.is_empty() || !self.unwritten.is_empty()
    }

    pub fn id(&self) -> ShardId {
        self.id
    }

    /// The same, or `None` while something is being written there.
    pub fn synced(&self) -> Option<LogPosition> {
        self.log.as_ref().map(Log::position)
    }

    /// The end of the log.
    pub fn position(&self) -> LogPosition {
        let log = self.log.as_ref();
        log.expect("nobody else writes it").position()
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    /// Whatever it decides from now on gets a later time.
    #[cfg(test)]
    pub fn clock(&self) -> Time {
        self.clock.get()
    }
}

/// Finishes everything a crash interrupted between these shards. Messages to others are lost, and
/// have to be sent again later. On failure, also returns the shard that failed.
pub(crate) fn recover_all<S: Storage, T>(
    shards: &mut [Shard<S, T>],
) -> Result<(), (ShardId, StorageError)> {
    let mut inboxes: BTreeMap<ShardId, Vec<Input<T>>> =
        shards.iter().map(|s| (s.id, Vec::new())).collect();
    for shard in shards.iter_mut() {
        shard.recover().map_err(|e| (shard.id, e))?;
        post_messages(shard.id, shard.confirm(), &mut inboxes);
    }
    // Each shard handles all its messages with one sync per round.
    while inboxes.values().any(|inbox| !inbox.is_empty()) {
        for shard in shards.iter_mut() {
            let id = shard.id;
            let inputs = inboxes.insert(id, Vec::new()).unwrap_or_default();
            let outputs = shard.step(inputs, Time::ZERO).map_err(|e| (id, e))?;
            shard.maintain().map_err(|e| (id, e))?;
            post_messages(id, outputs, &mut inboxes);
        }
    }
    Ok(())
}

fn post_messages<T>(
    from: ShardId,
    outputs: Vec<Output<T>>,
    inboxes: &mut BTreeMap<ShardId, Vec<Input<T>>>,
) {
    for output in outputs {
        // No client has asked for anything during recovery, so there are no replies.
        if let Output::Send { to, at, message } = output
            && let Some(inbox) = inboxes.get_mut(&to)
        {
            inbox.push(Input::Peer { from, at, message });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::numbers::{RowPlace, TableNumber};
    use crate::sim::{MemDirectory, MemDisk};

    /// The number and the time of the attempt that the outputs ask the other shard to hold.
    fn attempt(outputs: &[Output<()>]) -> Option<(AttemptNumber, Time)> {
        outputs.iter().find_map(|output| match output {
            Output::Send {
                message: PeerMessage::Prepare { hold, prepared },
                ..
            } => Some((*hold, prepared.prepared_at)),
            _ => None,
        })
    }

    #[test]
    fn a_transaction_that_has_rested_starts_again_at_the_present_time() {
        let identity = LogIdentity {
            database: 1,
            shard: ShardId(0),
            shard_count: ShardCount::new(2).unwrap(),
        };
        let mut disk = MemDisk::default();
        Log::create(&mut disk, &identity).unwrap();
        let directory = Box::new(MemDirectory::default());
        let mut shard = Shard::<_, ()>::open(disk, directory, &identity, 1 << 20).unwrap();
        let insert = |place| Write::InsertRow {
            key: RowKey {
                table: TableNumber::new(0),
                place,
                key: [1].into(),
            },
            value: [1].into(),
        };
        let transaction = Transaction {
            writes: vec![insert(RowPlace::new(0)), insert(RowPlace::new(1))],
            ..Transaction::new()
        };
        let commit = Input::Commit {
            reply_to: (),
            transaction,
        };
        let mut outputs = shard.step([commit], Time::new(1_000)).unwrap();
        for _ in 0..MAX_TRIES {
            assert!(!shard.is_resting());
            let (hold, _) = attempt(&outputs).expect("it starts again at once");
            let vote = Input::Peer {
                from: ShardId(1),
                at: Time::new(1_000),
                message: PeerMessage::Vote {
                    hold,
                    vote: Err(No::StartAgain),
                },
            };
            outputs = shard.step([vote], Time::new(1_000)).unwrap();
        }
        assert!(shard.is_resting() && shard.is_waiting());
        assert_eq!(attempt(&outputs), None);
        // Nothing else happens during the rest, but the time goes on.
        let now = 1_000_000;
        let started = (0..2).find_map(|_| {
            shard.remind(Time::new(now)).unwrap();
            attempt(&shard.confirm())
        });
        let (_, prepared_at) = started.expect("the first rest is two calls at most");
        assert!(prepared_at >= Time::new(now));
        assert!(!shard.is_resting());
    }
}
