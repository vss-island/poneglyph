//! Numbers that mean different things, each as a type of its own. So the compiler finds a time where a
//! position in the log belongs, and only the operations that make sense exist.
//!
//! All of them look like plain numbers on disk and between nodes.

use std::fmt;
use std::num::NonZeroU16;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::types::ShardId;

macro_rules! number {
    ($(#[$doc:meta])* $name:ident($inner:ty)) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        pub(crate) struct $name($inner);

        // Not every number needs all of these.
        #[allow(dead_code)]
        impl $name {
            pub const fn new(number: $inner) -> Self {
                Self(number)
            }

            pub const fn get(self) -> $inner {
                self.0
            }

            pub const fn to_le_bytes(self) -> [u8; size_of::<$inner>()] {
                self.0.to_le_bytes()
            }

            pub const fn from_le_bytes(bytes: [u8; size_of::<$inner>()]) -> Self {
                Self(<$inner>::from_le_bytes(bytes))
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.0)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

number! {
    /// A moment by the clock of a shard or a machine, in nanoseconds since the Unix epoch.
    #[derive(Default)]
    Time(u64)
}

number! {
    /// Position of a record in its shard's log.
    Lsn(u64)
}

number! {
    /// Tells the attempts of one coordinator apart. See [`crate::record::Attempt`].
    AttemptNumber(u64)
}

number! {
    /// Names a table. Shard 0 numbers them from 0 in the order they were made.
    TableNumber(u32)
}

number! {
    /// Names a step of a transaction. See [`crate::types::Steps`].
    StepNumber(u32)
}

impl StepNumber {
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

number! {
    /// Decides the shard of a row, whatever the number of shards is. See [`ShardCount::shard_of`].
    RowPlace(u16)
}

number! {
    /// Counts the leaders of a shard. Without copies, it goes up whenever the shard moves to another node.
    /// With copies, it is the term of Raft. Each frame of a log has the one that it was written in.
    #[derive(Default)]
    Epoch(u64)
}

impl Epoch {
    /// Before a shard has run anywhere. No frame has it.
    pub const ZERO: Self = Self(0);
    /// The one that a shard starts with.
    pub const FIRST: Self = Self(1);

    /// The one after the shard has moved.
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// Tests can count nanoseconds.
#[cfg(test)]
impl std::ops::Add<u64> for Time {
    type Output = Self;

    fn add(self, nanos: u64) -> Self {
        Self(self.0 + nanos)
    }
}

#[cfg(test)]
impl std::ops::Sub<u64> for Time {
    type Output = Self;

    fn sub(self, nanos: u64) -> Self {
        Self(self.0 - nanos)
    }
}

impl Time {
    /// Before everything that has happened.
    pub const ZERO: Self = Self(0);
    /// After everything that can happen.
    pub const MAX: Self = Self(u64::MAX);

    /// The first moment after this one, or `None` for [`Self::MAX`].
    pub fn checked_next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }

    /// The first moment after this one.
    pub fn next(self) -> Self {
        self.checked_next().expect("the clock ran out")
    }

    /// The time between the two, whichever is later.
    pub fn abs_diff(self, other: Self) -> Duration {
        Duration::from_nanos(self.0.abs_diff(other.0))
    }

    /// Stops at [`Self::MAX`].
    pub fn saturating_add(self, duration: Duration) -> Self {
        let nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        Self(self.0.saturating_add(nanos))
    }
}

impl Lsn {
    pub const FIRST: Self = Self(1);

    /// The position so many records later.
    pub fn after(self, records: usize) -> Self {
        Self(self.0 + records as u64)
    }
}

impl AttemptNumber {
    /// In logs of older versions, the number of an attempt is the position of its record.
    pub fn of_record(lsn: Lsn) -> Self {
        Self(lsn.0)
    }

    /// The number so many attempts later.
    pub fn after(self, attempts: u64) -> Self {
        Self(self.0 + attempts)
    }
}

impl TableNumber {
    /// The number of the table that is made next.
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// How many shards a database has. There is at least one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) struct ShardCount(NonZeroU16);

impl ShardCount {
    /// `None` for 0.
    pub const fn new(count: u16) -> Option<Self> {
        match NonZeroU16::new(count) {
            Some(count) => Some(Self(count)),
            None => None,
        }
    }

    pub const fn get(self) -> u16 {
        self.0.get()
    }

    pub fn has(self, shard: ShardId) -> bool {
        shard.0 < self.get()
    }

    pub fn shards(self) -> impl Iterator<Item = ShardId> + Clone {
        (0..self.get()).map(ShardId)
    }

    /// The shard of the rows with this place.
    pub fn shard_of(self, place: RowPlace) -> ShardId {
        ShardId(place.get() % self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Nodes of older versions send plain numbers.
    #[test]
    fn numbers_are_sent_like_plain_ones() {
        let plain = postcard::to_stdvec(&(1u64 << 60, 7u64, 300u32, 65_535u16, 4u16)).unwrap();
        let place = RowPlace::new(65_535);
        let count = ShardCount::new(4).unwrap();
        let time = Time::new(1 << 60);
        let sent = (
            time,
            AttemptNumber::new(7),
            TableNumber::new(300),
            place,
            count,
        );
        assert_eq!(postcard::to_stdvec(&sent).unwrap(), plain);
        assert_eq!(postcard::from_bytes(&plain), Ok(sent));
    }

    #[test]
    fn no_database_has_no_shards() {
        assert_eq!(ShardCount::new(0), None);
        assert!(postcard::from_bytes::<ShardCount>(&[0]).is_err());
    }

    #[test]
    fn each_place_has_a_shard() {
        let count = ShardCount::new(3).unwrap();
        assert!(count.shards().eq([0, 1, 2].map(ShardId)));
        for (place, shard) in [(0, 0), (2, 2), (3, 0), (65_535, 0), (65_534, 2)] {
            let shard = ShardId(shard);
            assert_eq!(count.shard_of(RowPlace::new(place)), shard);
            assert!(count.has(shard));
        }
        assert!(!count.has(ShardId(3)));
    }

    #[test]
    fn time_stops_at_its_end() {
        assert_eq!(Time::ZERO.next(), Time::new(1));
        assert_eq!(Time::MAX.checked_next(), None);
        let second = Duration::from_secs(1);
        assert_eq!(
            Time::new(5).saturating_add(second),
            Time::new(1_000_000_005)
        );
        assert_eq!(Time::new(u64::MAX - 5).saturating_add(second), Time::MAX);
        assert_eq!(Time::new(5).saturating_add(Duration::MAX), Time::MAX);
        let (a, b) = (Time::new(3), Time::new(10));
        assert_eq!(
            (a.abs_diff(b), b.abs_diff(a)),
            (Duration::from_nanos(7), Duration::from_nanos(7))
        );
    }
}
