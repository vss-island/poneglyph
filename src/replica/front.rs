//! The shard of a leader, which its thread shares with short reads.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{PoisonError, RwLock, RwLockReadGuard};
use std::time::{Duration, Instant, SystemTime};

use super::Proposals;
use crate::numbers::Time;
use crate::record::Key;
use crate::shard::Shard;
use crate::state::State;
use crate::storage::StorageError;
use crate::types::RowKey;

/// Whoever wants to know something can look at the shard here, as long as [nobody else can lead](Self::is_sure). While a batch waits
/// for the other copies, [`Shard::settled`] gives what was there before it.
///
/// If the copy follows, its state is here too, for those who can [make do with it](Self::look_behind).
pub(crate) struct Front<T> {
    inside: RwLock<Inside<T>>,
    /// Until when nobody else can lead: by the clock of the system, since `start`, and by the time of day, since 1970. Both in
    /// nanoseconds. It counts as over once one of them says so.
    sure: [AtomicU64; 2],
    start: Instant,
}

pub(super) struct Inside<T> {
    /// `None` if this copy doesn't lead.
    shard: Option<Shard<Proposals, T>>,
    /// If it follows, the state with everything of which it knows that it is confirmed, and the time of the last record in
    /// that.
    follower: Option<(Box<State>, Time)>,
    /// Not after a change that has failed, because nobody knows what it has left.
    is_clear: bool,
}

/// The shard of a [`Front`]. As long as this is there, it can't change.
pub(crate) struct Seen<'a, T>(RwLockReadGuard<'a, Inside<T>>);

impl<T> std::ops::Deref for Seen<'_, T> {
    type Target = Shard<Proposals, T>;

    fn deref(&self) -> &Self::Target {
        self.0.shard.as_ref().expect("it was there before")
    }
}

impl<T> Front<T> {
    pub(super) fn new() -> Self {
        Self {
            inside: RwLock::new(Inside {
                shard: None,
                follower: None,
                is_clear: true,
            }),
            sure: Default::default(),
            start: Instant::now(),
        }
    }

    /// Returns nothing if the shard is being changed, or isn't here. Whether this copy still leads has to be asked after this.
    pub fn look(&self) -> Option<Seen<'_, T>> {
        // Only a bug poisons it.
        let inside = self.inside.try_read().ok()?;
        (inside.is_clear && inside.shard.is_some()).then_some(Seen(inside))
    }

    /// The same for the thread that changes it.
    pub(super) fn get(&self) -> Option<Seen<'_, T>> {
        let inside = self.inside.read().expect("only a bug can poison it");
        inside.shard.is_some().then_some(Seen(inside))
    }

    /// Changes the shard, which must be there, while nobody looks. After an error, nobody can look at it any more.
    pub(super) fn change<R>(
        &self,
        f: impl FnOnce(&mut Shard<Proposals, T>) -> Result<R, StorageError>,
    ) -> Result<R, StorageError> {
        let mut inside = self.inside.write().expect("only a bug can poison it");
        inside.is_clear = false;
        let result = f(inside.shard.as_mut().expect("this copy leads"))?;
        inside.is_clear = true;
        Ok(result)
    }

    /// Puts another shard there, or none. Returns once nobody looks at the old one any more, and it is dropped.
    pub(super) fn set(&self, shard: Option<Shard<Proposals, T>>) {
        let mut inside = self.inside.write().unwrap_or_else(PoisonError::into_inner);
        inside.shard = shard;
        inside.follower = None;
        inside.is_clear = true;
    }

    /// Gives `read` the state of a follower, if that has the change of the row that was posted at `latest`, and all before. It can
    /// be behind apart from that. Returns nothing if the copy leads or is busy.
    pub fn look_behind<R>(
        &self,
        key: &RowKey,
        latest: Time,
        read: impl FnOnce(&State) -> Option<R>,
    ) -> Option<R> {
        let inside = self.inside.try_read().ok()?;
        let (state, known_until) = inside.follower.as_ref().filter(|_| inside.is_clear)?;
        // If another shard has decided it, this one has logged a hold before that time, but the row perhaps only after it.
        let is_held = || !state.holders(&Key::Row(key.clone())).is_empty();
        (latest <= *known_until && !is_held()).then(|| read(state))?
    }

    /// This copy follows from now on.
    pub(super) fn follow(&self, state: Box<State>, at: Time) {
        let mut inside = self.inside.write().expect("only a bug can poison it");
        inside.shard = None;
        inside.follower = Some((state, at));
        inside.is_clear = true;
    }

    /// Takes the state of a follower.
    pub(super) fn take_state(&self) -> Option<Box<State>> {
        let mut inside = self.inside.write().expect("only a bug can poison it");
        Some(inside.follower.take()?.0)
    }

    pub(super) fn with_state<R>(&self, f: impl FnOnce(&State) -> R) -> Option<R> {
        let inside = self.inside.read().expect("only a bug can poison it");
        let (state, _) = inside.follower.as_ref()?;
        Some(f(state))
    }

    /// Changes the state of a follower while nobody looks. `f` returns the new time, if there is one.
    pub(super) fn change_state(
        &self,
        f: impl FnOnce(&mut State) -> Result<Option<Time>, StorageError>,
    ) -> Result<(), StorageError> {
        let mut inside = self.inside.write().expect("only a bug can poison it");
        let Inside {
            follower, is_clear, ..
        } = &mut *inside;
        let (state, at) = follower.as_mut().expect("this copy follows");
        *is_clear = false;
        *at = f(state)?.unwrap_or(*at);
        *is_clear = true;
        Ok(())
    }

    /// Says for how long nobody else can lead, counted from these times.
    pub fn is_sure_for(&self, left: Duration, (instant, of_day): (Instant, SystemTime)) {
        let of_day = of_day.duration_since(SystemTime::UNIX_EPOCH);
        let since = [
            instant.duration_since(self.start),
            of_day.unwrap_or_default(),
        ];
        for (sure, since) in self.sure.iter().zip(since) {
            let until = match left.is_zero() {
                true => 0,
                false => nanos(since + left),
            };
            sure.store(until, Ordering::SeqCst);
        }
    }

    /// Whether nobody else can lead now, so that the shard has everything that anybody has confirmed.
    pub fn is_sure(&self) -> bool {
        let of_day = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
        let since = [self.start.elapsed(), of_day.unwrap_or_default()];
        let mut both = self.sure.iter().zip(since);
        both.all(|(sure, since)| nanos(since) < sure.load(Ordering::SeqCst))
    }
}

fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_is_sure_until_one_of_the_clocks_says_that_it_is_over() {
        let front = Front::<()>::new();
        assert!(!front.is_sure());
        let (instant, of_day) = (Instant::now(), SystemTime::now());
        let (hour, second) = (Duration::from_secs(3_600), Duration::from_secs(1));
        front.is_sure_for(hour, (instant, of_day));
        assert!(front.is_sure());
        // The machine has slept, and only one of them has noticed.
        front.is_sure_for(second, (instant, of_day - hour));
        assert!(!front.is_sure());
        front.is_sure_for(hour, (instant, of_day));
        front.is_sure_for(Duration::ZERO, (instant, of_day));
        assert!(!front.is_sure(), "this takes it back");
    }
}
