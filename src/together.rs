//! Commits transactions across shards that one thread has to itself for a moment.
//!
//! Nobody else can change these shards meanwhile. So if nothing is in the way of a transaction, each shard makes its part at
//! once, and logs it as if it were alone. Otherwise the shards go through the same steps as always (see `src/shard.rs`), but
//! their messages to each other don't wait for the disk. In the end, everything that all of them have to write goes to the
//! [`Journal`] as one bundle, with one sync. So after a crash either all of that has happened or nothing. Nobody else hears
//! or sees anything before it is on disk.

use std::collections::{BTreeMap, VecDeque};
use std::io;

use crate::journal::{Journal, Piece};
use crate::numbers::{ShardCount, Time};
use crate::shard::{CommitResult, Direct, Input, Output, Pending};
use crate::storage::StorageError;
use crate::types::{ShardId, Transaction};

/// The most batches that the shards handle for one transaction. It takes about two for each of them. If others wait for the
/// same rows, it can take more, and then the rest goes the usual way.
const MAX_BATCHES: usize = 32;

/// A shard that this thread has to itself. The methods are called in this order, for all members of a transaction at a time.
pub(crate) trait Member<T> {
    /// Handles some messages, and returns those for shards that `is_member` is about. Everything else has to wait for
    /// [`Self::confirm`]. Others still see what was there before.
    fn handle(
        &mut self,
        inputs: Vec<Input<T>>,
        is_member: &dyn Fn(ShardId) -> bool,
    ) -> Result<Vec<Output<T>>, StorageError>;

    /// Lets `f` change the shard. Others still see what was there before.
    fn change(
        &mut self,
        f: &mut dyn FnMut(&mut dyn Direct<T>) -> Result<(), StorageError>,
    ) -> Result<(), StorageError>;

    /// What has to be added to the log, and where.
    fn unwritten(&mut self) -> Result<(u64, Vec<u8>), StorageError>;

    /// Adds these bytes to the log. They are on disk already, but not there.
    fn write(&mut self, offset: u64, bytes: &[u8]) -> Result<(), StorageError>;

    /// Keeps everybody from looking at the shard. Otherwise they could see the transaction in some shards only.
    fn lock(&mut self);

    /// Returns what the shard has to say.
    fn confirm(&mut self) -> Vec<Output<T>>;

    /// Lets others look at the shard again.
    fn unlock(&mut self);
}

/// What each shard has to say.
type Said<T> = Vec<(ShardId, Vec<Output<T>>)>;

/// Gives this transaction to its coordinator. Returns what each shard has to say to everybody else.
///
/// After an error none of the members can be used any more, because what they have in memory can be ahead of the disk.
pub(crate) fn commit<T, M: Member<T>>(
    journal: &Journal,
    members: &mut BTreeMap<ShardId, M>,
    shard_count: ShardCount,
    transactions: Vec<(ShardId, T, Transaction)>,
    now: Time,
) -> Result<Said<T>, StorageError> {
    let ids: Vec<_> = members.keys().copied().collect();
    let mut inboxes = VecDeque::<(ShardId, Vec<Input<T>>)>::new();
    for (coordinator, reply_to, transaction) in transactions {
        let pending = match Pending::new(reply_to, transaction) {
            Ok(pending) => pending,
            Err((to, reject)) => {
                answer(members, coordinator, to, Err(reject))?;
                continue;
            }
        };
        if let Some(pending) = make_at_once(members, shard_count, coordinator, pending, now)? {
            let mut pending = Some(pending);
            on(members, coordinator, &mut |shard| {
                shard.start(pending.take().expect("it is called once"))
            })?;
            // Handling nothing finds out what it has to say.
            if inboxes.iter().all(|(shard, _)| *shard != coordinator) {
                inboxes.push_back((coordinator, Vec::new()));
            }
        }
    }
    let mut batches = 0;
    let mut late = Vec::new();
    while let Some((shard, inputs)) = inboxes.pop_front() {
        batches += 1;
        // From here on, the shards keep their messages for later.
        let is_last = batches >= MAX_BATCHES;
        let is_member = |to| !is_last && ids.contains(&to);
        let member = members.get_mut(&shard).expect("it is one of them");
        for output in member.handle(inputs, &is_member)? {
            let Output::Send { to, at, message } = output else {
                unreachable!("only messages to members");
            };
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
        if is_last {
            late = std::mem::take(&mut inboxes).into();
        }
    }

    let mut pieces = Vec::new();
    for (shard, member) in members.iter_mut() {
        let (offset, bytes) = member.unwritten()?;
        if !bytes.is_empty() {
            pieces.push(Piece {
                shard: *shard,
                offset,
                bytes,
            });
        }
    }
    if !pieces.is_empty() {
        let kept = journal.write(&pieces)?;
        for piece in &pieces {
            let member = members.get_mut(&piece.shard).expect("it is one of them");
            member.write(piece.offset, &piece.bytes)?;
        }
        kept.done();
    }

    members.values_mut().for_each(Member::lock);
    let confirmed = members.iter_mut().map(|(shard, m)| (*shard, m.confirm()));
    let mut outputs: Vec<_> = confirmed.collect();
    members.values_mut().for_each(Member::unlock);
    // What was on its way between members when there was too much of it.
    for (to, inputs) in late {
        for input in inputs {
            let Input::Peer { from, at, message } = input else {
                unreachable!("only the first one isn't a message");
            };
            outputs.push((from, vec![Output::Send { to, at, message }]));
        }
    }
    Ok(outputs)
}

fn on<T, M: Member<T>>(
    members: &mut BTreeMap<ShardId, M>,
    shard: ShardId,
    f: &mut dyn FnMut(&mut dyn Direct<T>) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    members
        .get_mut(&shard)
        .expect("it is one of them")
        .change(f)
}

fn answer<T, M: Member<T>>(
    members: &mut BTreeMap<ShardId, M>,
    coordinator: ShardId,
    to: T,
    result: CommitResult,
) -> Result<(), StorageError> {
    let mut answer = Some((to, result));
    on(members, coordinator, &mut |shard| {
        let (to, result) = answer.take().expect("it is called once");
        shard.answer(to, result);
        Ok(())
    })
}

/// Makes a transaction without holds and votes, because nobody else can change these shards meanwhile. Each shard logs its part
/// as if it were alone, with the same time. Gives the transaction back if something is in the way, or has to be refused.
fn make_at_once<T, M: Member<T>>(
    members: &mut BTreeMap<ShardId, M>,
    shard_count: ShardCount,
    coordinator: ShardId,
    pending: Pending<T>,
    now: Time,
) -> Result<Option<Pending<T>>, StorageError> {
    let mut latest = Time::ZERO;
    let mut checked = Vec::new();
    for (shard, part) in pending.parts(shard_count) {
        let mut writes = None;
        on(members, shard, &mut |shard| {
            writes = shard.check(now, &part, &pending)?;
            latest = latest.max(shard.clock());
            Ok(())
        })?;
        match writes {
            Some(writes) => checked.push((shard, writes)),
            None => return Ok(Some(pending)),
        }
    }
    if checked.is_empty() {
        return Ok(Some(pending));
    }
    let at = latest.next();
    for (shard, writes) in checked {
        let mut writes = Some(writes);
        on(members, shard, &mut |shard| {
            shard.make(at, writes.take().expect("it is called once"))
        })?;
    }
    let receipt = pending.receipt(Some(at));
    answer(members, coordinator, pending.reply_to, Ok(receipt))?;
    Ok(None)
}

/// The same error for another shard.
pub(crate) fn copy_of(e: &StorageError) -> StorageError {
    StorageError::Io(io::Error::other(e.to_string()))
}
