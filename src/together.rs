//! Commits transactions across shards that one thread has to itself for a moment.
//!
//! Nobody else can change these shards meanwhile. So if nothing is in the way of a transaction, each shard makes its part at
//! once, and logs it as if it were alone. Otherwise the shards go through the same steps as always (see `src/shard.rs`), but
//! their messages to each other don't wait for the disk. In the end, everything that all of them have to write goes to the
//! [`Journal`] as one bundle, with one sync. So after a crash either all of that has happened or nothing. Nobody else hears
//! or sees anything before it is on disk.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::{Mutex, PoisonError};
use std::thread;

use crate::actor::STACK_SIZE;
use crate::journal::{Journal, Piece};
use crate::numbers::{ShardCount, Time};
use crate::shard::{CommitResult, Direct, Input, Output, Pending};
use crate::storage::StorageError;
use crate::types::{ShardId, Transaction};

/// The most batches that the shards handle for one transaction. It takes about two for each of them. If others wait for the
/// same rows, it can take more, and then the rest goes the usual way.
const MAX_BATCHES: usize = 32;

/// How many writes a transaction must have to be worth more than one thread. Starting one takes about as long as 100 writes.
pub(crate) const MIN_LARGE: usize = if cfg!(test) { 40 } else { 1_000 };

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

    /// The same for other threads, as long as this one waits for them. `None` if only this one can do it.
    fn hand(&self) -> Option<&dyn Hand<T>> {
        None
    }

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

/// See [`Member::hand`].
pub(crate) trait Hand<T>: Sync {
    /// See [`Member::change`].
    fn change(
        &self,
        f: &mut dyn FnMut(&mut dyn Direct<T>) -> Result<(), StorageError>,
    ) -> Result<(), StorageError>;

    /// See [`Member::unwritten`].
    fn unwritten(&self) -> Result<(u64, Vec<u8>), StorageError>;
}

type Change<'a, T> = dyn FnMut(&mut dyn Direct<T>) -> Result<(), StorageError> + 'a;

/// What each shard has to say.
type Said<T> = Vec<(ShardId, Vec<Output<T>>)>;

/// Gives this transaction to its coordinator. Returns what each shard has to say to everybody else.
///
/// After an error none of the members can be used any more, because what they have in memory can be ahead of the disk.
pub(crate) fn commit<T: Send + Sync, M: Member<T>>(
    journal: &Journal,
    members: &mut BTreeMap<ShardId, M>,
    shard_count: ShardCount,
    transactions: Vec<(ShardId, T, Transaction)>,
    now: Time,
) -> Result<Said<T>, StorageError> {
    let ids: Vec<_> = members.keys().copied().collect();
    let is_large = transactions.iter().any(|(_, _, t)| t.len() >= MIN_LARGE);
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
    let unwritten: Vec<_> = match all_hands(members) {
        Some(hands) if is_large => side_by_side(hands.into_iter().collect(), |(shard, hand)| {
            (shard, hand.unwritten())
        }),
        _ => {
            let members = members.iter_mut();
            members.map(|(shard, m)| (*shard, m.unwritten())).collect()
        }
    };
    for (shard, unwritten) in unwritten {
        let (offset, bytes) = unwritten?;
        if !bytes.is_empty() {
            pieces.push(Piece {
                shard,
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
fn make_at_once<T: Send + Sync, M: Member<T>>(
    members: &mut BTreeMap<ShardId, M>,
    shard_count: ShardCount,
    coordinator: ShardId,
    mut pending: Pending<T>,
    now: Time,
) -> Result<Option<Pending<T>>, StorageError> {
    let is_large = pending.len() >= MIN_LARGE;
    let parts = pending.take_parts(shard_count);
    let checks = on_each(members, is_large, parts, |shard, part| {
        let writes = shard.check(now, &part, &pending)?;
        Ok((part, writes, shard.clock()))
    })?;
    if checks.is_empty() || checks.iter().any(|(_, (_, writes, _))| writes.is_none()) {
        pending.put_back(checks.into_iter().map(|(_, (part, ..))| part));
        return Ok(Some(pending));
    }
    let clocks = checks.iter().map(|(_, (_, _, clock))| *clock);
    let at = clocks.fold(Time::ZERO, Time::max).next();
    let checked = checks
        .into_iter()
        .map(|(shard, (part, writes, _))| (shard, (part, writes.expect("all have some"))));
    // Each part is only dropped there, because that takes a while too.
    on_each(members, is_large, checked, |shard, (_part, writes)| {
        shard.make(at, writes)
    })?;
    let receipt = pending.receipt(Some(at));
    answer(members, coordinator, pending.reply_to, Ok(receipt))?;
    Ok(None)
}

fn all_hands<T, M: Member<T>>(
    members: &BTreeMap<ShardId, M>,
) -> Option<BTreeMap<ShardId, &dyn Hand<T>>> {
    let hands = members
        .iter()
        .map(|(shard, member)| Some((*shard, member.hand()?)));
    hands.collect()
}

/// Does something on each of these shards, on several threads if it `is_large`.
fn on_each<T, M: Member<T>, I: Send, R: Send>(
    members: &mut BTreeMap<ShardId, M>,
    is_large: bool,
    parts: impl IntoIterator<Item = (ShardId, I)>,
    f: impl Fn(&mut dyn Direct<T>, I) -> Result<R, StorageError> + Sync,
) -> Result<Vec<(ShardId, R)>, StorageError> {
    // The way from a shard to `f` can't pass a value on or back.
    let within =
        |part: I, change: &mut dyn FnMut(&mut Change<'_, T>) -> Result<(), StorageError>| {
            let (mut part, mut result) = (Some(part), None);
            change(&mut |shard| {
                result = Some(f(shard, part.take().expect("it is called once"))?);
                Ok(())
            })?;
            Ok::<_, StorageError>(result.expect("it was called"))
        };
    if is_large && let Some(hands) = all_hands(members) {
        let parts = parts.into_iter().collect();
        let results = side_by_side(parts, |(shard, part)| {
            Ok((shard, within(part, &mut |f| hands[&shard].change(f))?))
        });
        return results.into_iter().collect();
    }
    let parts = parts.into_iter().map(|(shard, part)| {
        let member = members.get_mut(&shard).expect("it is one of them");
        Ok((shard, within(part, &mut |f| member.change(f))?))
    });
    parts.collect()
}

/// The same error for another shard.
pub(crate) fn copy_of(e: &StorageError) -> StorageError {
    StorageError::Io(io::Error::other(e.to_string()))
}

/// Does this for all of them on several threads, and returns the results in any order.
fn side_by_side<I: Send, R: Send>(items: Vec<I>, f: impl Fn(I) -> R + Sync) -> Vec<R> {
    let threads = thread::available_parallelism().map_or(1, usize::from);
    let helpers = threads.min(items.len()).saturating_sub(1);
    let results = Mutex::new(Vec::with_capacity(items.len()));
    let items = Mutex::new(items);
    // Without a lock while it works on one.
    let next = || items.lock().unwrap_or_else(PoisonError::into_inner).pop();
    let work = || {
        while let Some(item) = next() {
            let result = f(item);
            let mut results = results.lock().unwrap_or_else(PoisonError::into_inner);
            results.push(result);
        }
    };
    thread::scope(|scope| {
        for _ in 0..helpers {
            // If the system has no more threads, this one does it all.
            // They compute what an `UPDATE` sets, and that can be nested as deep as on any other thread.
            let helper = thread::Builder::new().stack_size(STACK_SIZE);
            if helper.spawn_scoped(scope, work).is_err() {
                break;
            }
        }
        work();
    });
    results.into_inner().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_item_is_worked_on_once() {
        for count in [0, 1, 2, 40] {
            let mut results = side_by_side((0..count).collect(), |n| n * n);
            results.sort();
            assert_eq!(results, Vec::from_iter((0..count).map(|n| n * n)));
        }
    }
}
