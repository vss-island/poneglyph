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

    /// The read that has paused for the longest time.
    pub fn next_paused(&mut self) -> Option<Rest> {
        self.paused.pop_front()
    }

    /// Keeps what is left of some reads for later.
    pub fn pause(&mut self, reads: impl IntoIterator<Item = Rest>) {
        self.paused.extend(reads);
    }

    /// The state for a read that can be done right now, because there is nothing that it has to wait for. See
    /// [`Input::Read`] for all others.
    ///
    /// If this gives the states of several shards at the same moment, a transaction is in all of them or in none: from
    /// before it is decided until a shard has posted it, that shard holds something for it.
    pub fn settled(&self, scope: &Scope) -> Option<&State> {
        assert!(!self.is_unconfirmed, "it may be taken back");
        let is_settled = !self.state.has_holds() || self.unsettled(scope.clone()).is_empty();
        is_settled.then_some(&self.state)
    }

    /// Whether a read has paused.
    pub fn is_reading(&self) -> bool {
        !self.paused.is_empty()
    }

    /// Goes on with the read that has paused for the longest time.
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
        if let Scope::Snapshot(at) = scope {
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
        self.clock = self.clock.max(at);
        if at > self.log.position().last_at.max(self.state.ceiling()) {
            let until = at.saturating_add(CEILING_MARGIN);
            self.write(Record::Ceiling { until })?;
        }
        Ok(())
    }

    /// Holds whose outcome may already be known to a client, but not to this shard.
    fn unsettled(&self, scope: Scope) -> Vec<Attempt> {
        if let Scope::Snapshot(at) = scope {
            let mut holds = self.unsettled(Scope::All);
            // The others can only be posted later than `at`.
            holds.retain(|a| self.state.hold(*a).is_some_and(|hold| hold.held_at < at));
            return holds;
        }
        let holds: Vec<Attempt> = match scope {
            #[cfg(test)]
            Scope::Unsettled => Vec::new(),
            Scope::Snapshot(_) => Vec::new(),
            Scope::All => self.state.holds().into_keys().collect(),
            Scope::Row(key) => self.state.holders(&Key::Row(key)),
        };
        // This shard answers clients about its own decisions only after it has made them.
        holds
            .into_iter()
            .filter(|a| a.coordinator != self.id)
            .collect()
    }

    /// The number of reads that wait for a hold.
    #[cfg(test)]
    pub fn waiting_reads(&self) -> usize {
        self.waiting_reads.len()
    }
}
