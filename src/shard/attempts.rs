//! The attempts of transactions, on the shard that coordinates them and on the others. `src/shard.rs` describes
//! the protocol.

use super::*;

impl<S: Storage, T> Shard<S, T> {
    /// The number of a new attempt, and the time when it starts.
    pub(super) fn next_attempt(&mut self) -> Result<(AttemptNumber, Time), StorageError> {
        let number = self.next_attempt;
        self.next_attempt = number.after(1);
        if number >= self.state.attempts() {
            // Messages about the attempt wait for the next flush, and so for this.
            let until = number.after(ATTEMPTS_AT_ONCE);
            self.has_reserved = true;
            self.write(Record::Attempts { until })?;
        }
        Ok((number, self.clock.next()))
    }

    /// Checks this shard's part and asks the others to check theirs.
    pub(super) fn start(&mut self, pending: Pending<T>) -> Result<(), StorageError> {
        let mut parts = pending.parts(self.shard_count);
        let own = parts.remove(&self.id).unwrap_or_default();
        self.start_with(pending, own, parts)
    }

    /// The same with the parts of the shards.
    pub(super) fn start_with(
        &mut self,
        pending: Pending<T>,
        own: Part,
        others: BTreeMap<ShardId, Part>,
    ) -> Result<(), StorageError> {
        let (steps, versions) = (&pending.steps, &pending.versions);
        let result = (self.state).check(&own, steps, &pending.unreferenced, versions)?;
        self.own_checked(pending, others, result)
    }

    /// Goes on with what the check of its own part has found.
    pub(super) fn own_checked(
        &mut self,
        mut pending: Pending<T>,
        others: BTreeMap<ShardId, Part>,
        result: Result<(Checked, Vec<LoggedWrite>), Problem>,
    ) -> Result<(), StorageError> {
        let wait_for = match result {
            Ok((checked, writes)) if checked.duplicates.is_empty() => {
                return self.start_checked(pending, others, writes);
            }
            Ok((checked, _)) => {
                return match pending.leave_out(checked.duplicates) {
                    Ok(()) => self.start(pending),
                    Err(reject) => {
                        self.finish(pending, Err(reject));
                        Ok(())
                    }
                };
            }
            Err(Problem::Rejected(_, reject)) => {
                self.finish(pending, Err(reject));
                return Ok(());
            }
            Err(Problem::HeldBy(other)) => other,
        };
        // Here, the parts of other shards would always go first.
        let Some(pending) = self.hand_over(pending) else {
            return Ok(());
        };
        if let Some(stopped) = self.stopped_for(wait_for) {
            self.finish(pending, Err(Reject::ShardUnavailable(stopped)));
            return Ok(());
        }
        let waiters = self.waiting.entry(wait_for).or_default();
        waiters.push(Waiter::Commit(Box::new(pending)));
        Ok(())
    }

    /// Makes a transaction whose own part is all right, or asks the other shards about theirs.
    pub(super) fn start_checked(
        &mut self,
        pending: Pending<T>,
        others: BTreeMap<ShardId, Part>,
        writes: Vec<LoggedWrite>,
    ) -> Result<(), StorageError> {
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
        let hold = self.next_attempt()?;
        self.hold_and_ask(pending, others, writes, hold)
    }

    /// Holds this shard's part of a new attempt, and asks the others for theirs.
    pub(super) fn hold_and_ask(
        &mut self,
        mut pending: Pending<T>,
        others: BTreeMap<ShardId, Part>,
        writes: Vec<LoggedWrite>,
        (hold, prepared_at): (AttemptNumber, Time),
    ) -> Result<(), StorageError> {
        let (_, held_at) = self.write(Record::Staged {
            attempt: self.own(hold),
            prepared_at,
            participants: others.keys().copied().collect(),
            writes,
        })?;
        pending.votes = Votes::new(others.keys().copied(), held_at);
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

    /// Gives a transaction that has to wait for another one to the shard of its first write. Returns it if it has to stay here.
    fn hand_over(&mut self, pending: Pending<T>) -> Option<Pending<T>> {
        let Some(to) = pending.better_coordinator(self.id, self.shard_count) else {
            return Some(pending);
        };
        let (reply_to, transaction) = pending.into_transaction();
        self.outputs.push(Output::Forward {
            to,
            reply_to,
            transaction,
        });
        None
    }

    /// Answers the client. `Ok` holds the time of the commit, or `None` if nothing was left to do.
    pub(super) fn finish(&mut self, pending: Pending<T>, result: Result<Option<Time>, Reject>) {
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
                    // Not decided yet. The outcome is sent when it is known.
                    if let Some(by) = self.stopped_for(self.own(hold)) {
                        self.send(from, PeerMessage::Blocked { hold, by });
                    }
                    return Ok(());
                }
                let posted_at = self.state.committed(hold)?;
                self.send(from, PeerMessage::Resolve { hold, posted_at });
            }
            PeerMessage::Blocked { hold, by } => {
                let attempt = Attempt {
                    coordinator: from,
                    number: hold,
                };
                self.fail_waiters(&[attempt], by);
            }
            PeerMessage::Ask { hold, prepared_at } => {
                let attempt = Attempt {
                    coordinator: from,
                    number: hold,
                };
                self.waiting_parts.remove(&attempt);
                let held_at = self.state.hold(attempt).map(|hold| hold.held_at);
                // A `Prepare` can still be on its way, and a coordinator that doesn't know that another copy leads now would
                // take the vote for the last one. So this must be on disk before the answer. That also goes for an attempt
                // from too long ago, because after a crash the shard can remember more than now.
                if held_at.is_none()
                    && self.state.has_posted(attempt, prepared_at) != HasPosted::Yes
                {
                    self.write(Record::Refused { attempt })?;
                }
                self.send(from, PeerMessage::Answer { hold, held_at });
            }
            PeerMessage::Answer { hold, held_at } => {
                let Some(votes) = self.recovering.get_mut(&hold) else {
                    return Ok(()); // This is a repeat.
                };
                match held_at {
                    Some(held_at) if votes.missing.remove(&from) => {
                        votes.add(Ok(held_at));
                        self.end_recovery(hold)?;
                    }
                    Some(_) => {}
                    None => {
                        self.recovering.remove(&hold);
                        self.abort(hold)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Holds this shard's part and votes, now or after an earlier attempt has ended.
    fn hold_part(&mut self, attempt: Attempt, prepared: Prepared) -> Result<(), StorageError> {
        if self.waiting_parts.contains_key(&attempt) {
            return Ok(()); // This is a repeat.
        }
        if let Some(held) = self.state.hold(attempt) {
            let (hold, vote) = (attempt.number, Ok(held.held_at));
            self.send(attempt.coordinator, PeerMessage::Vote { hold, vote });
            return Ok(());
        }
        match self.state.has_posted(attempt, prepared.prepared_at) {
            HasPosted::Yes => return Ok(()), // Its coordinator has decided long ago, or is about to call it off.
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
        let result = self.state.check(part, steps, unreferenced, versions)?;
        self.hold_checked(attempt, prepared, result)
    }

    /// Goes on with what the check of this shard's part has found.
    pub(super) fn hold_checked(
        &mut self,
        attempt: Attempt,
        prepared: Prepared,
        result: Result<(Checked, Vec<LoggedWrite>), Problem>,
    ) -> Result<(), StorageError> {
        let vote = match result {
            Ok((checked, writes)) if checked.duplicates.is_empty() => {
                let (_, held_at) = self.write(Record::Held {
                    attempt,
                    prepared_at: prepared.prepared_at,
                    writes,
                })?;
                Ok(held_at)
            }
            Ok((checked, _)) => Err(No::Duplicates(checked.duplicates)),
            Err(problem) => match self.wait_or_refuse(attempt, &prepared, problem) {
                Ok(other) => {
                    let waiters = self.waiting.entry(other).or_default();
                    waiters.push(Waiter::Part(attempt));
                    self.waiting_parts.insert(attempt, prepared);
                    return Ok(());
                }
                Err(no) => Err(no),
            },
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
        if let Some(stopped) = self.stopped_for(other) {
            return Err(No::Rejected(0, Reject::ShardUnavailable(stopped)));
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
        let votes = std::mem::replace(&mut pending.votes, Votes::new([], Time::ZERO));
        if votes.start_again || !votes.duplicates.is_empty() {
            // Other problems may go away with the duplicates, so they don't count yet.
            self.abort(hold)?;
            pending.sent_back += u32::from(votes.start_again);
            if votes.start_again {
                pending = match self.hand_over(pending) {
                    Some(pending) => pending,
                    None => return Ok(()),
                };
            }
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
            let posted_at = self.post(hold, votes.held_at)?;
            // Everybody has logged a hold, so this stays true even if the batch is lost.
            let result = Ok(pending.receipt(Some(posted_at)));
            let to = pending.reply_to;
            self.certain.push(Output::Reply { to, result });
        }
        Ok(())
    }

    /// Makes this shard's part of an attempt that all shards hold, the last of them since `held_at`, and tells the others.
    fn post(&mut self, hold: AttemptNumber, held_at: Time) -> Result<Time, StorageError> {
        let posted_at = held_at.next();
        self.clock.raise(posted_at);
        let (attempt, participants) = (self.own(hold), self.participants(hold));
        self.write(Record::Posted { attempt, posted_at })?;
        // The others may forget the attempt once they hear of this, so it has to wait for the record.
        self.resolve(hold, participants, Some(posted_at));
        self.wake(attempt, Some(posted_at))?;
        Ok(posted_at)
    }

    /// Finds out what became of an own attempt that was undecided at a crash. The client may have an answer already.
    pub(super) fn recover_own(&mut self, hold: AttemptNumber) -> Result<(), StorageError> {
        let own = self.own_hold(hold);
        // This is a `Record::Prepared` of an older version, because an attempt starts before its `Record::Staged`. That version
        // had to log a decision before anybody could hear of it. And in a backup, a decision can be missing because it was later.
        if own.held_at == own.prepared_at {
            let participants = own.participants.clone();
            self.write(Record::Aborted { hold })?;
            self.resolve(hold, participants, None);
            return Ok(());
        }
        let votes = Votes::new(own.participants.iter().copied(), own.held_at);
        self.recovering.insert(hold, votes);
        self.ask_again(hold, None);
        self.end_recovery(hold)
    }

    /// Asks the shards that have not answered about such an attempt, or one of them.
    pub(super) fn ask_again(&mut self, hold: AttemptNumber, only: Option<ShardId>) {
        let prepared_at = self.own_hold(hold).prepared_at;
        let missing = self.recovering[&hold].missing.iter().copied();
        let asked: Vec<_> = missing.filter(|s| only.is_none_or(|o| o == *s)).collect();
        for shard in asked {
            self.send(shard, PeerMessage::Ask { hold, prepared_at });
        }
    }

    fn end_recovery(&mut self, hold: AttemptNumber) -> Result<(), StorageError> {
        if self.recovering[&hold].missing.is_empty()
            && let Some(votes) = self.recovering.remove(&hold)
        {
            self.post(hold, votes.held_at)?;
        }
        Ok(())
    }

    /// The shard that has stopped and is needed to end an attempt, if there is one.
    pub(super) fn stopped_for(&self, attempt: Attempt) -> Option<ShardId> {
        let votes = match attempt.coordinator == self.id {
            true => self.recovering.get(&attempt.number),
            false => None,
        };
        let mut needed = votes
            .into_iter()
            .flat_map(|votes| &votes.missing)
            .chain([&attempt.coordinator]);
        needed.find(|s| self.stopped_peers.contains(*s)).copied()
    }

    /// How many calls of [`Self::remind`] a transaction waits for after its last attempt. The number
    /// looks random, but a simulation can be repeated. Its limit doubles with every rest, up to 32.
    fn resting_time(&self, attempt: AttemptNumber, rests: u32) -> u64 {
        let mut hasher = DefaultHasher::new();
        (self.id, attempt).hash(&mut hasher);
        1 + hasher.finish() % (1 << rests.min(5))
    }

    /// Calls off an attempt. Its client may only hear of that once it is logged, because the others could all hold their parts,
    /// and after a restart that would count.
    fn abort(&mut self, hold: AttemptNumber) -> Result<(), StorageError> {
        let participants = self.participants(hold);
        let attempt = self.own(hold);
        self.write(Record::Released { attempt })?;
        self.resolve(hold, participants, None);
        self.wake(attempt, None)
    }

    pub(super) fn own_hold(&self, number: AttemptNumber) -> &Hold {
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
                pending.votes = Votes::new([], Time::ZERO);
                pending.votes.refuse(0, Reject::ShardUnavailable(peer));
                self.decide(hold)?;
            }
        }
        let blocked: Vec<Attempt> = self
            .waiting
            .keys()
            .copied()
            .filter(|attempt| self.stopped_for(*attempt) == Some(peer))
            .collect();
        self.fail_waiters(&blocked, peer);
        Ok(())
    }

    /// Refuses whatever waits for these attempts, because their outcome can't be known without a shard that has stopped.
    fn fail_waiters(&mut self, blocked: &[Attempt], peer: ShardId) {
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
    }

    /// Carries on with whatever waited for a hold that has just ended. `posted_at` is `None` if it was
    /// called off.
    ///
    /// Parts go first, in the order of their attempts, because those already hold something on other
    /// shards. If a waiting commit took the key instead, it would be the later attempt and send the
    /// part back to start again. Two shards could do that to each other forever.
    pub(super) fn wake(
        &mut self,
        ended: Attempt,
        posted_at: Option<Time>,
    ) -> Result<(), StorageError> {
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
