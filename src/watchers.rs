//! The undecided transactions that need a row to stay as it is, or just to stay there.
//!
//! They only look at the row, so any number of them can do that at once. Whoever wants to change or delete it
//! waits until all have ended.

use std::collections::BTreeSet;

use hashbrown::HashMap;

use crate::numbers::Time;
use crate::record::Attempt;
use crate::types::RowKey;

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

    /// Removes an attempt from those of a row, and the row if it was the last one.
    pub fn end(
        rows: &mut HashMap<RowKey, Self>,
        key: &RowKey,
        prepared_at: Time,
        attempt: Attempt,
    ) {
        if let Some(watchers) = rows.get_mut(key) {
            watchers.attempts.remove(&(prepared_at, attempt));
            if watchers.attempts.is_empty() {
                rows.remove(key);
            }
        }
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
