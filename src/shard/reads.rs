//! Reads: what they wait for, and how they take turns. See the part about them in `src/shard.rs`.

use super::*;

pub(super) struct WaitingRead {
    /// The number of holds that it still waits for.
    pub(super) left: usize,
    pub(super) run: ReadFn,
    /// What the read looks at, and the latest posting time of the holds that it has waited for. `None`
    /// if it only waits for those that could hide one of them.
    pub(super) first: Option<(Scope, Time)>,
}

/// What a shard was before a batch.
///
/// Everything that the batch writes for its own transactions has a later time than `at`. Only a transaction of another
/// shard can be posted with an earlier time, and only if it held something before. If that matters to a read, the read has
/// to wait anyway, because its client can know more than the shard did.
pub(super) struct Before {
    at: Time,
    /// The latest time as of which a read can look at everything.
    everything_at: Time,
    /// Everything that is posted from now on has a later time than this, also after a restart.
    closed_at: Time,
    /// Whether another shard's transaction held something.
    has_unsettled: bool,
    /// What such transactions held and don't hold any more since the batch.
    ended: KeySet<Key>,
    /// Whether tables or indexes change. The state doesn't remember how they were.
    changes_tables: bool,
}

impl Before {
    pub fn new<S: Storage, T>(shard: &Shard<S, T>) -> Self {
        let state = &shard.state;
        Self {
            at: shard.clock.get(),
            everything_at: shard.clock.get().min(state.latest_time(None)),
            closed_at: shard.closed_at(),
            has_unsettled: state.is_held_by_others(),
            ended: KeySet::new(),
            changes_tables: false,
        }
    }

    /// Notes what matters about a record before the state gets it.
    pub fn note(&mut self, record: &Record, state: &State) {
        match record {
            Record::Applied { writes } | Record::Decided { writes, .. } => {
                self.changes_tables |= !writes.iter().all(LoggedWrite::is_of_row);
            }
            Record::Posted { attempt, .. } | Record::Released { attempt } => {
                self.note_end(*attempt, state, usize::MAX);
            }
            // Only older versions logged it.
            Record::Committed { .. } => self.changes_tables = true,
            _ => {}
        }
    }

    /// Notes that up to so many writes of a hold are about to be made or called off.
    pub fn note_end(&mut self, attempt: Attempt, state: &State, most: usize) {
        let Some(hold) = state.hold(attempt) else {
            return;
        };
        let writes = &hold.writes[hold.posting.map_or(0, |(_, done)| done)..];
        self.note_writes(&writes[..writes.len().min(most)]);
    }

    /// Notes that these are about to be no longer held.
    pub fn note_writes(&mut self, writes: &[LoggedWrite]) {
        self.ended.reserve(writes.len());
        for write in writes {
            self.changes_tables |= !write.is_of_row();
            self.ended.insert(write.key());
        }
    }

    /// The time for a read, or nothing if it has to wait. `holds` finds those that it would have to wait for now.
    fn settled_at(&self, scope: &Scope, holds: impl FnOnce() -> Vec<Attempt>) -> Option<Time> {
        if self.changes_tables {
            return None;
        }
        match scope {
            Scope::All => (!self.has_unsettled).then_some(self.everything_at),
            Scope::Row(key) => self.is_settled(key, holds).then_some(self.at),
            Scope::Snapshot(at) => (self.has_passed(*at) && !self.has_unsettled).then_some(*at),
            Scope::RowAt(key, at) => {
                (self.has_passed(*at) && self.is_settled(key, holds)).then_some(*at)
            }
            #[cfg(test)]
            Scope::Unsettled => None,
        }
    }

    /// Whether nothing of the batch can matter to a read as of this time, except for what others have decided.
    fn has_passed(&self, at: Time) -> bool {
        at <= self.at.min(self.closed_at)
    }

    /// Whether nobody can know more about a row than the shard did.
    fn is_settled(&self, key: &RowKey, holds: impl FnOnce() -> Vec<Attempt>) -> bool {
        !self.has_unsettled || !self.ended.contains(&Key::Row(key.clone())) && holds().is_empty()
    }
}

/// Answers a read. Returns what is left of it if it has to pause.
pub(crate) fn read(state: &State, read: ReadFn, pace: &Pace) -> Option<Rest> {
    // A read changes nothing, so if one panics, the shard is still good. The caller sees that its
    // answer never comes.
    match catch_unwind(AssertUnwindSafe(|| read(Ok(state), pace))) {
        Ok(rest) => rest,
        // The reads of the simulation check what they see, and that must fail the test.
        Err(panic) if cfg!(test) => resume_unwind(panic),
        Err(_) => None,
    }
}

impl<S: Storage, T> Shard<S, T> {
    pub(super) fn read(&mut self, read: ReadFn, pace: &Pace) {
        let rest = reads::read(&self.state, read, pace);
        self.paused.extend(rest);
    }

    /// The state for a read that can be done right now, because there is nothing that it has to wait for. See
    /// [`Input::Read`] for all others.
    ///
    /// If this gives the states of several shards at the same moment, a transaction is in all of them or in none: from
    /// before it is decided until a shard has posted it, that shard holds something for it.
    ///
    /// While a batch is being written, this gives a time too. As of that time, the state is what it was before the batch.
    /// Nobody can know more yet.
    pub fn settled(&self, scope: &Scope) -> Option<(&State, Option<Time>)> {
        if let Some(before) = &self.before {
            let holds = || self.unsettled(scope.clone());
            let at = before.settled_at(scope, holds)?;
            return self
                .state
                .has_rows_at(at)
                .then_some((&self.state, Some(at)));
        }
        assert!(!self.is_unconfirmed, "it may be taken back");
        if !self.is_ready_for(scope) {
            return None;
        }
        let at = scope.time();
        if let Some(at) = at {
            // Whatever comes next gets a later time. No batch has begun that knows an earlier one.
            self.clock.raise(at);
        }
        Some((&self.state, at))
    }

    /// A time that is not before anything that was confirmed until now, as [`Input::Clock`] asks for it, or nothing if this has
    /// to be asked. What it writes at the moment can be later.
    ///
    /// Without a change it stays the same, however much time passes. So after one read as of it, others need no new
    /// [`Record::Ceiling`].
    pub fn seen(&self) -> Option<Time> {
        match &self.before {
            Some(before) => (!before.changes_tables).then_some(before.at),
            None => {
                assert!(!self.is_unconfirmed, "it may be taken back");
                Some(self.clock.get())
            }
        }
    }

    /// Takes in a batch that only wants to know something, if it can have that at once. The caller must do the reads that
    /// this returns with [`read`], and keep what is left of them for later. If the batch needs more, it comes back.
    ///
    /// Then the shard doesn't have to be locked for a change, so others can look at it all the time. This is only for a shard
    /// without copies. With them, even an answer has to be confirmed, because another copy can lead by now.
    pub fn take_in_reads(
        &self,
        inputs: Vec<Input<T>>,
        now: Time,
    ) -> Result<Vec<ReadFn>, Vec<Input<T>>> {
        assert!(!self.is_unconfirmed, "it may be taken back");
        if !inputs.iter().all(|input| self.is_ready_read(input)) {
            return Err(inputs);
        }
        self.clock.raise(now);
        let reads = inputs
            .into_iter()
            .filter_map(|input| self.begin_read(input));
        Ok(reads.collect())
    }

    /// Whether this only wants to know something, and can have that at once.
    fn is_ready_read(&self, input: &Input<T>) -> bool {
        match input {
            Input::Read { scope, .. } => self.is_ready_for(scope),
            Input::Clock(_) => true,
            _ => false,
        }
    }

    /// Takes in such an input. If it has to look at the state, this returns the read.
    fn begin_read(&self, input: Input<T>) -> Option<ReadFn> {
        match input {
            Input::Read { scope, run } => {
                if let Some(at) = scope.time() {
                    self.clock.raise(at);
                }
                Some(run)
            }
            Input::Clock(tell) => {
                tell(self.clock.get());
                None
            }
            _ => unreachable!("it is no read"),
        }
    }

    /// Answers whatever only wants to know something and can have that at once, and takes it out of `inputs`. It doesn't have
    /// to wait for what came before it, because nobody has an answer to that yet. The caller must [`pause`](Self::pause) what
    /// is left of the reads.
    pub fn answer_reads(&self, inputs: &mut VecDeque<Input<T>>, now: Time) -> Vec<Rest> {
        assert!(!self.is_unconfirmed, "it may be taken back");
        let mut rest = Vec::new();
        if !inputs.iter().any(|input| self.is_ready_read(input)) {
            return rest;
        }
        self.clock.raise(now);
        for input in std::mem::take(inputs) {
            if !self.is_ready_read(&input) {
                inputs.push_back(input);
            } else if let Some(read) = self.begin_read(input) {
                rest.extend(reads::read(&self.state, read, &(self.first_pace)()));
            }
        }
        rest
    }

    /// Whether a new read of this has to wait for nothing, not even for a record that has to be written first.
    fn is_ready_for(&self, scope: &Scope) -> bool {
        let is_closed = |at| at <= self.closed_at();
        scope.time().is_none_or(is_closed)
            && (!self.state.has_holds() || self.unsettled(scope.clone()).is_empty())
    }

    /// Everything that is posted from now on has a later time, also after a restart, once the clock is there.
    fn closed_at(&self) -> Time {
        self.position().last_at.max(self.state.ceiling())
    }

    /// Whether a read has paused.
    pub fn is_reading(&self) -> bool {
        !self.paused.is_empty()
    }

    /// These have paused. They go on when somebody takes them with [`Self::next_paused`].
    pub fn pause(&mut self, reads: Vec<Rest>) {
        self.paused.extend(reads);
    }

    /// Takes out the read that has paused for the longest time.
    pub fn next_paused(&mut self) -> Option<Rest> {
        self.paused.pop_front()
    }

    /// Goes on with the read that has paused for the longest time.
    #[cfg(test)]
    pub fn read_on(&mut self, pace: &Pace) {
        assert!(!self.is_unconfirmed, "it may be taken back");
        if let Some(Rest(read)) = self.paused.pop_front() {
            self.read(read, pace);
        }
    }

    /// Lets each read pause after so many rows, so that a simulation can be repeated.
    #[cfg(test)]
    pub fn set_first_pace(&mut self, pace: fn() -> Pace) {
        self.first_pace = pace;
    }

    pub(super) fn on_read(&mut self, scope: Scope, run: ReadFn) -> Result<(), StorageError> {
        if let Some(at) = scope.time() {
            self.close(at)?;
        }
        let holds = self.unsettled(scope.clone());
        self.wait_for(holds, run, Some((scope, Time::ZERO)));
        Ok(())
    }

    /// Goes on with a read once the holds that it waited for have ended.
    ///
    /// One of them can have been posted by a clock that is ahead of this one. Others that came after the
    /// read can add to the same row since an earlier time, and then [`State::latest_time`] is too early
    /// to see it. So these must end as well. All that come from now on are later.
    pub(super) fn go_on(&mut self, read: WaitingRead) {
        let holds = match read.first {
            Some((scope, latest)) => {
                let mut holds = self.unsettled(scope);
                holds.retain(|a| {
                    self.state
                        .hold(*a)
                        .is_some_and(|hold| hold.held_at < latest)
                });
                holds
            }
            None => Vec::new(),
        };
        self.wait_for(holds, read.run, None);
    }

    fn wait_for(&mut self, holds: Vec<Attempt>, run: ReadFn, first: Option<(Scope, Time)>) {
        if let Some(stopped) = holds
            .iter()
            .find(|a| self.stopped_peers.contains(&a.coordinator))
        {
            self.failed.push((run, stopped.coordinator));
            return;
        }
        if holds.is_empty() {
            self.ready.push(run);
            return;
        }
        let id = self.next_read;
        self.next_read += 1;
        let left = holds.len();
        self.waiting_reads
            .insert(id, WaitingRead { left, run, first });
        for attempt in holds {
            let waiters = self.waiting.entry(attempt).or_default();
            waiters.push(Waiter::Read(id));
        }
    }

    /// Makes sure that nothing is posted up to `at` any more, except by the holds that are here now.
    pub(super) fn close(&mut self, at: Time) -> Result<(), StorageError> {
        self.clock.raise(at);
        if at > self.closed_at() {
            let until = at.saturating_add(CEILING_MARGIN);
            self.write(Record::Ceiling { until })?;
        }
        Ok(())
    }

    /// Holds whose outcome may already be known to a client, but not to this shard.
    fn unsettled(&self, scope: Scope) -> Vec<Attempt> {
        if let Some(at) = scope.time() {
            let mut holds = self.unsettled(match scope {
                Scope::RowAt(key, _) => Scope::Row(key),
                _ => Scope::All,
            });
            // The others can only be posted later than `at`.
            holds.retain(|a| self.state.hold(*a).is_some_and(|hold| hold.held_at < at));
            return holds;
        }
        let holds: Vec<Attempt> = match scope {
            #[cfg(test)]
            Scope::Unsettled => Vec::new(),
            Scope::Snapshot(_) | Scope::RowAt(..) => Vec::new(),
            Scope::All => self.state.holds().into_keys().collect(),
            Scope::Row(key) => self.state.holders(&Key::Row(key)),
        };
        holds
            .into_iter()
            .filter(|a| self.state.is_unsettled(*a))
            .collect()
    }

    /// The number of reads that wait for a hold.
    #[cfg(test)]
    pub fn waiting_reads(&self) -> usize {
        self.waiting_reads.len()
    }
}
