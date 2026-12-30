//! The attempts of transactions, on the shard that coordinates them and on the others. `src/shard.rs` describes
//! the protocol.

use super::*;

impl<S: Storage, T> Shard<S, T> {
    /// Holds this shard's part of a new attempt. Returns its number and the time when it started.
    fn hold_own(
        &mut self,
        participants: Vec<ShardId>,
        writes: Vec<LoggedWrite>,
    ) -> Result<(AttemptNumber, Time), StorageError> {
        let number = self.next_attempt;
        self.next_attempt = number.after(1);
        if number >= self.state.attempts() {
            // Messages about the attempt wait for the next flush, and so for this.
            let until = number.after(ATTEMPTS_AT_ONCE);
            self.write(Record::Attempts { until })?;
        }
        let now = self.clock.next();
        let hold = Hold {
            participants,
            prepared_at: now,
            held_at: now,
            writes,
            is_logged: false,
        };
        self.state.hold_own(number, hold)?;
        Ok((number, now))
    }

    /// Checks this shard's part and asks the others to check theirs.
    pub(super) fn start(&mut self, mut pending: Pending<T>) -> Result<(), StorageError> {
        let (writes, others, checked) = loop {
            let mut parts = pending.parts(self.shard_count);
            let own_part = parts.remove(&self.id).unwrap_or_default();
            let wait_for = match self.state.check(
                &own_part,
                &pending.steps,
                &pending.unreferenced,
                &pending.versions,
            )? {
                Ok((checked, writes)) if checked.duplicates.is_empty() => {
                    break (writes, parts, checked);
                }
                Ok((checked, _)) => {
                    if let Err(reject) = pending.leave_out(checked.duplicates) {
                        self.finish(pending, Err(reject));
                        return Ok(());
                    }
                    continue;
                }
                Err(Problem::Rejected(_, reject)) => {
                    self.finish(pending, Err(reject));
                    return Ok(());
                }
                Err(Problem::HeldBy(other)) => other,
            };
            let coordinator = wait_for.coordinator;
            if self.stopped_peers.contains(&coordinator) {
                let reject = Reject::ShardUnavailable(coordinator);
                self.finish(pending, Err(reject));
                return Ok(());
            }
            let waiters = self.waiting.entry(wait_for).or_default();
            waiters.push(Waiter::Commit(Box::new(pending)));
            return Ok(());
        };
        if pending.writes.is_empty() {
            self.finish(pending, Ok(None));
            return Ok(());
        }
        if others.is_empty() {
            let (_, posted_at) = self.write(Record::Applied { writes })?;
            self.finish(pending, Ok(Some(posted_at)));
            return Ok(());
        }
        if let Some(stopped) = others.keys().find(|s| self.stopped_peers.contains(*s)) {
            let reject = Reject::ShardUnavailable(*stopped);
            self.finish(pending, Err(reject));
            return Ok(());
        }
        pending.votes = Votes {
            missing: others.keys().copied().collect(),
            ..Votes::default()
        };
        pending.votes.add(Ok(checked));
        let participants = others.keys().copied().collect();
        let (hold, prepared_at) = self.hold_own(participants, writes)?;
        for (shard, part) in others {
            let prepared = Prepared::new(
                prepared_at,
                part,
                &pending.steps,
                &pending.unreferenced,
                &pending.versions,
            );
            self.send(shard, PeerMessage::Prepare { hold, prepared });
        }
        self.pending.insert(hold, pending);
        Ok(())
    }

    /// Answers the client. `Ok` holds the time of the commit, or `None` if nothing was left to do.
    fn finish(&mut self, pending: Pending<T>, result: Result<Option<Time>, Reject>) {
        let result = result.map(|at| pending.receipt(at));
        self.reply(pending.reply_to, result);
    }

    pub(super) fn on_message(
        &mut self,
        from: ShardId,
        message: PeerMessage,
    ) -> Result<(), StorageError> {
        match message {
            PeerMessage::Prepare { hold, prepared } => {
                let attempt = Attempt {
                    coordinator: from,
                    number: hold,
                };
                self.hold_part(attempt, prepared)?;
            }
            PeerMessage::Vote { hold, vote } => {
                let Some(pending) = self.pending.get_mut(&hold) else {
                    return Ok(()); // Already decided. If the shard missed that, it will ask.
                };
                if pending.votes.missing.remove(&from) {
                    pending.votes.add(vote);
                    if pending.votes.missing.is_empty() {
                        self.decide(hold)?;
                    }
                }
            }
            PeerMessage::Resolve { hold, posted_at } => {
                let attempt = Attempt {
                    coordinator: from,
                    number: hold,
                };
                self.waiting_parts.remove(&attempt);
                if self.state.hold(attempt).is_some() {
                    self.write(match posted_at {
                        Some(posted_at) => Record::Posted { attempt, posted_at },
                        None => Record::Released { attempt },
                    })?;
                    self.wake(attempt, posted_at)?;
                }
            }
            PeerMessage::Query { hold } => {
                if self.state.hold(self.own(hold)).is_some() {
                    return Ok(()); // Not decided yet. `decide` sends the outcome when it is known.
                }
                let posted_at = self.state.committed(hold)?;
                self.send(from, PeerMessage::Resolve { hold, posted_at });
            }
        }
        Ok(())
    }

    /// Holds this shard's part and votes, now or after an earlier attempt has ended.
    fn hold_part(&mut self, attempt: Attempt, prepared: Prepared) -> Result<(), StorageError> {
        if self.waiting_parts.contains_key(&attempt) {
            return Ok(()); // This is a repeat.
        }
        let vote = if self.state.hold(attempt).is_some() {
            Ok(Checked::default())
        } else {
            match self.state.has_posted(attempt, prepared.prepared_at) {
                HasPosted::Yes => return Ok(()), // Its coordinator has decided long ago.
                HasPosted::No => {}
                // The next attempt will be later than what this shard remembers.
                HasPosted::Unknown => {
                    let (hold, vote) = (attempt.number, Err(No::StartAgain));
                    self.send(attempt.coordinator, PeerMessage::Vote { hold, vote });
                    return Ok(());
                }
            }
            let Prepared {
                part,
                steps,
                unreferenced,
                versions,
                ..
            } = &prepared;
            match self.state.check(part, steps, unreferenced, versions)? {
                Ok((checked, writes)) => {
                    if checked.duplicates.is_empty() {
                        self.write(Record::Held {
                            attempt,
                            prepared_at: prepared.prepared_at,
                            writes,
                        })?;
                    }
                    Ok(checked)
                }
                Err(problem) => match self.wait_or_refuse(attempt, &prepared, problem) {
                    Ok(other) => {
                        let waiters = self.waiting.entry(other).or_default();
                        waiters.push(Waiter::Part(attempt));
                        self.waiting_parts.insert(attempt, prepared);
                        return Ok(());
                    }
                    Err(no) => Err(no),
                },
            }
        };
        let hold = attempt.number;
        self.send(attempt.coordinator, PeerMessage::Vote { hold, vote });
        Ok(())
    }

    /// What to do about a part that can't be held now: the attempt to wait for, or the vote.
    fn wait_or_refuse(
        &self,
        attempt: Attempt,
        prepared: &Prepared,
        problem: Problem,
    ) -> Result<Attempt, No> {
        let other = match problem {
            Problem::HeldBy(other) => other,
            Problem::Rejected(index, reject) => return Err(No::Rejected(index, reject)),
        };
        if self.stopped_peers.contains(&other.coordinator) {
            return Err(No::Rejected(0, Reject::ShardUnavailable(other.coordinator)));
        }
        // If it is later, this shard's clock is past it, so the next attempt will be too.
        let held = self.state.hold(other).expect("it is open");
        let is_earlier =
            (held.prepared_at, other.coordinator) < (prepared.prepared_at, attempt.coordinator);
        if is_earlier {
            Ok(other)
        } else {
            Err(No::StartAgain)
        }
    }

    /// Ends an attempt once every vote is in, or once a missing vote can't come any more.
    fn decide(&mut self, hold: AttemptNumber) -> Result<(), StorageError> {
        let mut pending = self.pending.remove(&hold).expect("it was not decided yet");
        let votes = std::mem::take(&mut pending.votes);
        if votes.start_again || !votes.duplicates.is_empty() {
            // Other problems may go away with the duplicates, so they don't count yet.
            self.abort(hold)?;
            pending.sent_back += u32::from(votes.start_again);
            match pending.leave_out(votes.duplicates) {
                Ok(()) if votes.start_again && pending.sent_back.is_multiple_of(MAX_TRIES) => {
                    let time = self.resting_time(hold, pending.sent_back / MAX_TRIES);
                    self.resting.push((time, pending));
                }
                Ok(()) => self.start(pending)?,
                Err(reject) => self.finish(pending, Err(reject)),
            }
        } else if let Some((_, reject)) = votes.refused {
            self.abort(hold)?;
            self.finish(pending, Err(reject));
        } else {
            let own = self.own_hold(hold);
            let (participants, writes) = (own.participants.clone(), own.writes.clone());
            let (_, at) = self.write(Record::Decided {
                attempt: hold,
                writes,
            })?;
            self.resolve(hold, participants, Some(at));
            self.wake(self.own(hold), Some(at))?;
            self.finish(pending, Ok(Some(at)));
        }
        Ok(())
    }

    /// How many calls of [`Self::remind`] a transaction waits for after its last attempt. The number
    /// looks random, but a simulation can be repeated. Its limit doubles with every rest, up to 32.
    fn resting_time(&self, attempt: AttemptNumber, rests: u32) -> u64 {
        let mut hasher = DefaultHasher::new();
        (self.id, attempt).hash(&mut hasher);
        1 + hasher.finish() % (1 << rests.min(5))
    }

    /// Calls off an attempt. That needs no record, because after a restart it is called off anyway.
    fn abort(&mut self, hold: AttemptNumber) -> Result<(), StorageError> {
        let participants = self.participants(hold);
        self.state.release_own(hold)?;
        self.resolve(hold, participants, None);
        self.wake(self.own(hold), None)
    }

    fn own_hold(&self, number: AttemptNumber) -> &Hold {
        let hold = self.state.hold(self.own(number));
        hold.expect("it was not decided yet")
    }

    pub(super) fn participants(&self, number: AttemptNumber) -> Vec<ShardId> {
        self.own_hold(number).participants.clone()
    }

    pub(super) fn resolve(
        &mut self,
        hold: AttemptNumber,
        participants: Vec<ShardId>,
        posted_at: Option<Time>,
    ) {
        for shard in participants {
            self.send(shard, PeerMessage::Resolve { hold, posted_at });
        }
    }

    /// Calls off undecided transactions with a shard that can't vote any more, and whatever waits
    /// for its decisions. If that shard had already logged a hold, it asks about it after a restart.
    pub(super) fn on_peer_stopped(&mut self, peer: ShardId) -> Result<(), StorageError> {
        self.stopped_peers.insert(peer);
        self.waiting_parts.retain(|a, _| a.coordinator != peer);
        let mut undecided: Vec<AttemptNumber> = self
            .pending
            .iter()
            .filter(|(_, p)| p.votes.missing.contains(&peer))
            .map(|(hold, _)| *hold)
            .collect();
        undecided.sort();
        for hold in undecided {
            if let Some(pending) = self.pending.get_mut(&hold) {
                pending.votes = Votes::default();
                pending.votes.refuse(0, Reject::ShardUnavailable(peer));
                self.decide(hold)?;
            }
        }
        let blocked: Vec<Attempt> = self
            .waiting
            .keys()
            .filter(|a| a.coordinator == peer)
            .copied()
            .collect();
        let unavailable = Reject::ShardUnavailable(peer);
        let waiters: Vec<_> = blocked
            .iter()
            .flat_map(|a| self.waiting.remove(a))
            .flatten()
            .collect();
        for waiter in waiters {
            match waiter {
                Waiter::Read(id) => {
                    if let Some(read) = self.waiting_reads.remove(&id) {
                        self.failed.push((read.run, peer));
                    }
                }
                Waiter::Part(attempt) => {
                    if self.waiting_parts.remove(&attempt).is_some() {
                        let vote = Err(No::Rejected(0, unavailable));
                        let hold = attempt.number;
                        self.send(attempt.coordinator, PeerMessage::Vote { hold, vote });
                    }
                }
                Waiter::Commit(pending) => self.finish(*pending, Err(unavailable)),
            }
        }
        Ok(())
    }

    /// Carries on with whatever waited for a hold that has just ended. `posted_at` is `None` if it was
    /// called off.
    ///
    /// Parts go first, in the order of their attempts, because those already hold something on other
    /// shards. If a waiting commit took the key instead, it would be the later attempt and send the
    /// part back to start again. Two shards could do that to each other forever.
    fn wake(&mut self, ended: Attempt, posted_at: Option<Time>) -> Result<(), StorageError> {
        let mut waiters = self.waiting.remove(&ended).unwrap_or_default();
        waiters.sort_by_key(|waiter| match waiter {
            Waiter::Read(_) => (0, None),
            Waiter::Part(attempt) => {
                let prepared_at = self.waiting_parts.get(attempt).map(|p| p.prepared_at);
                (1, Some((prepared_at, attempt.coordinator)))
            }
            Waiter::Commit(_) => (2, None),
        });
        for waiter in waiters {
            match waiter {
                Waiter::Read(id) => {
                    // It is gone if it failed because of another hold.
                    if let Some(read) = self.waiting_reads.get_mut(&id) {
                        read.left -= 1;
                        if let (Some((_, latest)), Some(at)) = (&mut read.first, posted_at) {
                            *latest = at.max(*latest);
                        }
                        if read.left == 0 {
                            let read = self.waiting_reads.remove(&id).expect("just seen");
                            self.go_on(read);
                        }
                    }
                }
                Waiter::Part(attempt) => {
                    // It is gone if its coordinator has called it off.
                    if let Some(prepared) = self.waiting_parts.remove(&attempt) {
                        self.hold_part(attempt, prepared)?;
                    }
                }
                Waiter::Commit(pending) => self.start(*pending)?,
            }
        }
        Ok(())
    }
}

impl<S: Storage, T> Direct<T> for Shard<S, T> {
    fn clock(&self) -> Time {
        self.clock.get()
    }

    fn check(
        &mut self,
        now: Time,
        part: &[(usize, Write)],
        pending: &Pending<T>,
    ) -> Result<Option<Vec<LoggedWrite>>, StorageError> {
        self.clock.raise(now.max(pending.after));
        let (steps, versions) = (&pending.steps, &pending.versions);
        let checked = (self.state).check(part, steps, &pending.unreferenced, versions)?;
        Ok(match checked {
            Ok((checked, writes)) if checked.duplicates.is_empty() => Some(writes),
            _ => None,
        })
    }

    fn make(&mut self, at: Time, writes: Vec<LoggedWrite>) -> Result<(), StorageError> {
        self.clock.raise(Time::new(at.get() - 1));
        let (_, made_at) = self.write(Record::Applied { writes })?;
        assert_eq!(made_at, at, "the shard has seen that time already");
        Ok(())
    }

    fn start(&mut self, pending: Pending<T>) -> Result<(), StorageError> {
        Shard::start(self, pending)
    }

    fn answer(&mut self, to: T, result: CommitResult) {
        self.reply(to, result);
    }
}
