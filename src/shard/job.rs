//! Handles a message about many rows as a job in steps, each in another batch. Others can look at the shard in between, and also
//! change it, so a small change doesn't have to wait until a large one is on disk.
//!
//! There are two kinds of steps, and a shard has only one job at a time:
//!
//! 1. It checks some rows, and holds each of them at once. So nobody can get in the way of what was checked. The log only hears of
//!    the hold when it is complete, and then all goes on as if the shard had checked and held everything in one go. If
//!    there is a problem with a row, the shard lets go of all others.
//! 2. Once the transaction is decided, the log gets the record for that, and then the shard makes some rows after another. They are no
//!    longer held one by one, so others can change them again. But the hold is still there until the end, so
//!    whoever reads several rows waits for it. That also goes for transactions of this shard.
//!
//! While the second kind goes on, the state is not what the log says. So the store must not be saved, see [`State::is_posting`].
//!
//! Whatever could be about the transaction of the job, or needs the end of the log, first ends the job.

use super::*;
use crate::state::Check;

/// How many rows a message must be about to become a job, if it goes alone. The actor lets several with up to 4,000 rows in all go
/// together in one go, because they also share a sync, see `src/actor/later.rs`.
pub(super) const LARGE: usize = if cfg!(test) { 2 } else { 2_000 };
/// How many rows a step is about.
const STEP: usize = if cfg!(test) { 1 } else { 500 };

/// What a shard is about to handle, with everything that can be done without the shard.
pub(crate) enum Ready<T> {
    Input(Input<T>),
    /// A large transaction, and the part of each shard.
    Commit(Box<Pending<T>>, BTreeMap<ShardId, Part>),
    Refused(T, Reject),
}

impl<T> Ready<T> {
    pub fn new(input: Input<T>, shard_count: ShardCount) -> Self {
        match input {
            Input::Commit {
                reply_to,
                transaction,
            } if transaction.len() >= LARGE => match Pending::new(reply_to, transaction) {
                Ok(pending) => {
                    let parts = pending.parts(shard_count);
                    Self::Commit(Box::new(pending), parts)
                }
                Err((to, reject)) => Self::Refused(to, reject),
            },
            input => Self::Input(input),
        }
    }
}

pub(super) enum Job<T> {
    Check(Box<Checking<T>>),
    Post {
        attempt: Attempt,
        at: Time,
        /// If this shard coordinates.
        pending: Option<Box<Pending<T>>>,
    },
}

pub(super) struct Checking<T> {
    attempt: Attempt,
    prepared_at: Time,
    check: Check,
    /// How many rows are checked and held.
    done: usize,
    of: Of<T>,
}

/// Whose part a job checks.
pub(super) enum Of<T> {
    Own {
        pending: Box<Pending<T>>,
        own: Part,
        others: BTreeMap<ShardId, Part>,
    },
    Other(Prepared),
}

impl<T> Job<T> {
    fn attempt(&self) -> Attempt {
        match self {
            Self::Check(checking) => checking.attempt,
            Self::Post { attempt, .. } => *attempt,
        }
    }
}

/// Whether all are about rows, and none needs a row to stay as it is.
fn are_changes(part: &[(usize, Write)]) -> bool {
    let is_change = |w: &Write| w.row_key().is_some() && !matches!(w, Write::Unchanged { .. });
    part.iter().all(|(_, write)| is_change(write))
}

impl<S: Storage, T> Shard<S, T> {
    pub fn shard_count(&self) -> ShardCount {
        self.shard_count
    }

    pub fn has_job(&self) -> bool {
        self.job.is_some()
    }

    /// Begins to handle a message in a batch of its own. If that takes several steps, [`Self::has_job`] says so afterwards, and
    /// [`Self::go_on_unwritten`] does the others. There must be no job yet. In all else this is the same as
    /// [`Self::handle_unwritten`].
    pub fn begin_unwritten(
        &mut self,
        ready: Ready<T>,
        now: Time,
    ) -> Result<Unwritten<S>, StorageError> {
        assert!(self.job.is_none(), "one at a time");
        self.batch_unwritten(|shard| shard.begin(ready, now))
    }

    /// Does the next step of the job, as a batch like [`Self::handle_unwritten`].
    pub fn go_on_unwritten(&mut self, now: Time) -> Result<Unwritten<S>, StorageError> {
        self.batch_unwritten(|shard| {
            shard.clock.raise(now);
            shard.do_step()
        })
    }

    fn begin(&mut self, ready: Ready<T>, now: Time) -> Result<(), StorageError> {
        let input = match ready {
            Ready::Input(input) => input,
            Ready::Commit(pending, mut parts) => {
                self.clock.raise(now.max(pending.after));
                let own = parts.remove(&self.id).unwrap_or_default();
                if own.len() < LARGE || !are_changes(&own) {
                    return self.start_with(*pending, own, parts);
                }
                let (number, prepared_at) = self.next_attempt()?;
                let of = Of::Own {
                    pending,
                    own,
                    others: parts,
                };
                self.begin_check(self.own(number), prepared_at, of);
                return Ok(());
            }
            Ready::Refused(to, reject) => {
                self.reply(to, Err(reject));
                return Ok(());
            }
        };
        if self.size_of(&input) < LARGE {
            return self.take_in([input], now);
        }
        let Input::Peer { from, at, message } = input else {
            return self.take_in([input], now);
        };
        self.clock.raise(now.max(at));
        let attempt = Attempt {
            coordinator: from,
            number: message.hold(),
        };
        match message {
            PeerMessage::Prepare { prepared, .. } if self.is_new_part(attempt, &prepared) => {
                self.begin_check(attempt, prepared.prepared_at, Of::Other(prepared));
                Ok(())
            }
            PeerMessage::Resolve {
                posted_at: Some(posted_at),
                ..
            } if self.has_rows(attempt) => {
                self.waiting_parts.remove(&attempt);
                self.write_only(Record::Posted { attempt, posted_at })?;
                self.job = Some(Job::Post {
                    attempt,
                    at: posted_at,
                    pending: None,
                });
                Ok(())
            }
            PeerMessage::Vote {
                hold,
                vote: Ok(held_at),
            } if self.is_last_yes(from, hold) && self.has_rows(self.own(hold)) => {
                self.begin_own(hold, held_at)
            }
            message => self.on_message(from, message),
        }
    }

    /// Whether another shard's part has to be checked, and can be in steps.
    fn is_new_part(&self, attempt: Attempt, prepared: &Prepared) -> bool {
        !self.waiting_parts.contains_key(&attempt)
            && self.state.hold(attempt).is_none()
            && self.state.has_posted(attempt, prepared.prepared_at) == HasPosted::No
            && are_changes(&prepared.part)
    }

    /// Whether this holds something that isn't posted yet, and only rows.
    fn has_rows(&self, attempt: Attempt) -> bool {
        let hold = self.state.hold(attempt);
        hold.is_some_and(|hold| {
            hold.posting.is_none() && hold.writes.iter().all(LoggedWrite::is_of_row)
        })
    }

    /// Whether a transaction is final once this shard has voted yes.
    fn is_last_yes(&self, from: ShardId, hold: AttemptNumber) -> bool {
        self.pending.get(&hold).is_some_and(|pending| {
            let votes = &pending.votes;
            votes.are_good() && votes.missing.iter().eq([&from])
        })
    }

    fn begin_check(&mut self, attempt: Attempt, prepared_at: Time, of: Of<T>) {
        let rows = match &of {
            Of::Own { own, .. } => own.len(),
            Of::Other(prepared) => prepared.part.len(),
        };
        self.state
            .begin_hold(attempt, prepared_at, self.clock.get());
        self.job = Some(Job::Check(Box::new(Checking {
            attempt,
            prepared_at,
            check: Check::of(attempt, rows),
            done: 0,
            of,
        })));
    }

    /// Makes the own part of a transaction, which is large, with the last vote.
    fn begin_own(&mut self, hold: AttemptNumber, held_at: Time) -> Result<(), StorageError> {
        let mut pending = self.pending.remove(&hold).expect("it was not decided yet");
        pending.votes.add(Ok(held_at));
        let posted_at = pending.votes.held_at.next();
        self.clock.raise(posted_at);
        let (attempt, participants) = (self.own(hold), self.participants(hold));
        self.write_only(Record::Posted { attempt, posted_at })?;
        self.resolve(hold, participants, Some(posted_at));
        self.job = Some(Job::Post {
            attempt,
            at: posted_at,
            pending: Some(Box::new(pending)),
        });
        Ok(())
    }

    /// The same if no other shard has a part.
    fn begin_alone(
        &mut self,
        pending: Box<Pending<T>>,
        writes: Vec<LoggedWrite>,
        (attempt, prepared_at): (AttemptNumber, Time),
    ) -> Result<(), StorageError> {
        let own = Hold {
            participants: Vec::new(),
            prepared_at,
            held_at: prepared_at,
            writes: writes.clone(),
            is_logged: false,
            posting: None,
        };
        self.state.hold_own(attempt, own)?;
        let (_, at) = self.write_only(Record::Decided { attempt, writes })?;
        self.job = Some(Job::Post {
            attempt: self.own(attempt),
            at,
            pending: Some(pending),
        });
        Ok(())
    }

    fn do_step(&mut self) -> Result<(), StorageError> {
        match self.job.take() {
            None => Ok(()),
            Some(Job::Check(mut checking)) => {
                let (part, steps, unreferenced, versions) = match &checking.of {
                    Of::Own {
                        pending: p, own, ..
                    } => (own, &p.steps, &p.unreferenced, &p.versions),
                    Of::Other(p) => (&p.part, &p.steps, &p.unreferenced, &p.versions),
                };
                let some = &part[checking.done..part.len().min(checking.done + STEP)];
                checking.done += some.len();
                let check = &mut checking.check;
                let found = (self.state).hold_some(check, some, steps, unreferenced, versions);
                let found = match found {
                    Ok(found) => found,
                    Err(e) => {
                        // Its client may only hear of the failure once the actor has noted it.
                        self.job = Some(Job::Check(checking));
                        return Err(e);
                    }
                };
                if found.is_ok() && checking.done < part.len() {
                    self.job = Some(Job::Check(checking));
                    return Ok(());
                }
                self.end_check(*checking, found)
            }
            Some(Job::Post {
                attempt,
                at,
                pending,
            }) => {
                if let Some(before) = &mut self.before {
                    before.note_end(attempt, &self.state, STEP);
                }
                let posted = self.state.post_some(attempt, STEP);
                if !matches!(posted, Ok(false)) {
                    self.job = Some(Job::Post {
                        attempt,
                        at,
                        pending,
                    });
                    return posted.map(|_| ());
                }
                // First of all, so that its client also hears of a failure only after the actor.
                if let Some(pending) = pending {
                    self.finish(*pending, Ok(Some(at)));
                }
                self.wake(attempt, Some(at))
            }
        }
    }

    /// Goes on when all rows are checked, or at the first one with a problem.
    fn end_check(
        &mut self,
        checking: Checking<T>,
        found: Result<(), Problem>,
    ) -> Result<(), StorageError> {
        let Checking {
            attempt,
            prepared_at,
            check,
            of,
            ..
        } = checking;
        let result = found.and_then(|()| {
            let (part, versions) = match &of {
                Of::Own { own, pending, .. } => (own, &pending.versions),
                Of::Other(prepared) => (&prepared.part, &prepared.versions),
            };
            // The tables of the first rows can have changed since these were checked.
            self.state.check_all_tables(part, versions)?;
            check.is_small_enough(part)
        });
        let is_stopped = |shard: &ShardId| self.stopped_peers.contains(shard);
        let is_good = result.is_ok()
            && check.has_no_duplicates()
            && match &of {
                Of::Own { others, .. } => !others.keys().any(is_stopped),
                Of::Other(_) => true,
            };
        if let (Some(before), false) = (&mut self.before, is_good) {
            before.note_writes(check.held());
        }
        // Either way, what follows makes a hold of its own, or none.
        self.state.end_beginning(attempt, &check, is_good);
        if !is_good {
            // Before it can start again as a later attempt, as in `Self::decide`.
            self.wake(attempt, None)?;
        }
        let result = result.map(|()| check.end());
        match of {
            Of::Other(prepared) => self.hold_checked(attempt, prepared, result)?,
            Of::Own {
                pending, others, ..
            } => match result {
                Ok((_, writes)) if is_good => {
                    let hold = (attempt.number, prepared_at);
                    match others.is_empty() {
                        true => self.begin_alone(pending, writes, hold)?,
                        false => self.hold_and_ask(*pending, others, writes, hold)?,
                    }
                }
                result => self.own_checked(*pending, others, result)?,
            },
        }
        Ok(())
    }

    /// Ends the job if this input can be about the same transaction, or needs the end of the log.
    pub(super) fn end_job_before(&mut self, input: &Input<T>) -> Result<(), StorageError> {
        let Some(job) = &self.job else {
            return Ok(());
        };
        let attempt = job.attempt();
        let is_in_the_way = match input {
            Input::Peer { from, message, .. } => {
                let coordinator = match message {
                    PeerMessage::Prepare { .. }
                    | PeerMessage::Resolve { .. }
                    | PeerMessage::Blocked { .. }
                    | PeerMessage::Ask { .. } => *from,
                    PeerMessage::Vote { .. }
                    | PeerMessage::Query { .. }
                    | PeerMessage::Answer { .. } => self.id,
                };
                attempt
                    == Attempt {
                        coordinator,
                        number: message.hold(),
                    }
            }
            Input::PeerStopped(_) | Input::PeerStarted(_) | Input::End { .. } => true,
            Input::Commit { .. } | Input::Read { .. } | Input::Clock(_) => false,
        };
        if is_in_the_way {
            self.end_job()?;
        }
        Ok(())
    }

    /// Does all steps that are left.
    pub(super) fn end_job(&mut self) -> Result<(), StorageError> {
        while self.job.is_some() {
            self.do_step()?;
        }
        Ok(())
    }
}
