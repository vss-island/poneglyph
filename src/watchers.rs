//! The undecided transactions that need a row to stay as it is.
//!
//! They only look at the row, so any number of them can do that at once. Whoever wants to change it waits
//! until all have ended.

use std::collections::BTreeSet;

use crate::numbers::Time;
use crate::record::Attempt;

#[derive(Default)]
pub(crate) struct Watchers {
    /// With the time when each attempt was started, so that the latest is at the end.
    attempts: BTreeSet<(Time, Attempt)>,
    /// Somebody waits for all of them to end. Without this, others could always come first.
    is_closed: bool,
}

impl Watchers {
    /// Returns `false` if the attempt is there already.
    #[must_use]
    pub fn add(&mut self, prepared_at: Time, attempt: Attempt) -> bool {
        self.attempts.insert((prepared_at, attempt))
    }

    pub fn remove(&mut self, prepared_at: Time, attempt: Attempt) {
        self.attempts.remove(&(prepared_at, attempt));
    }

    pub fn is_empty(&self) -> bool {
        self.attempts.is_empty()
    }

    #[cfg(test)]
    pub fn attempts(&self) -> impl Iterator<Item = Attempt> {
        self.attempts.iter().map(|(_, attempt)| *attempt)
    }

    /// The attempt that was started last. If something may wait for this one, it may wait for all.
    pub fn latest(&self) -> Option<Attempt> {
        self.attempts.last().map(|(_, attempt)| *attempt)
    }

    pub fn is_closed(&self) -> bool {
        self.is_closed
    }

    /// Lets nobody join any more until all have ended.
    pub fn close(&mut self) {
        self.is_closed = true;
    }
}
