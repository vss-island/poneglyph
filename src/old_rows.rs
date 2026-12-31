//! Rows that were replaced or deleted a short while ago.
//!
//! A read of several shards looks at all of them as of one time, and reaches each a moment later. If
//! a row has changed in between, the read has to get the row as it was. So a shard keeps what its
//! last changes replaced, up to a fixed amount of memory. A read that comes too late for that fails,
//! and has to start again with a new time.
//!
//! None of this is on disk. Reads don't survive a restart either.

use std::collections::{BTreeMap, BTreeSet, VecDeque, btree_set};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use crate::ledger::MEMORY;
use crate::numbers::{RowPlace, TableNumber, Time};
use crate::state::Row;
use crate::store::Direction;
use crate::store::cache::memory;
use crate::types::{RowKey, RowRange};

/// How much more of them there can be while somebody needs them, see [`Pin`].
static PINNED: LazyLock<usize> = LazyLock::new(|| {
    // An eighth of the memory at most, unless it is that much anyway.
    let part = memory().map_or(MEMORY, |all| all / 8);
    (part / MEMORY).clamp(1, 4)
});

/// The times that transactions of this process read as of, and how many do.
static PINS: Mutex<BTreeMap<Time, usize>> = Mutex::new(BTreeMap::new());
/// The first of them, or the largest number.
static FIRST_PIN: AtomicU64 = AtomicU64::new(u64::MAX);

/// A time that a transaction reads as of. As long as it is there, the shards of this process try to keep the rows that
/// were there then.
#[derive(Debug)]
pub(crate) struct Pin(Time);

impl Pin {
    pub fn new(at: Time) -> Self {
        Self::change(|pins| *pins.entry(at).or_default() += 1);
        Self(at)
    }

    pub fn time(&self) -> Time {
        self.0
    }

    /// How many transactions read as of this time.
    #[cfg(test)]
    pub fn count(at: Time) -> usize {
        let pins = PINS.lock().unwrap_or_else(PoisonError::into_inner);
        pins.get(&at).copied().unwrap_or_default()
    }

    fn change(change: impl FnOnce(&mut BTreeMap<Time, usize>)) {
        let mut pins = PINS.lock().unwrap_or_else(PoisonError::into_inner);
        change(&mut pins);
        let first = pins.keys().next().map_or(u64::MAX, |at| at.get());
        FIRST_PIN.store(first, Ordering::Relaxed);
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        Self::change(|pins| {
            if let Some(count) = pins.get_mut(&self.0) {
                *count -= 1;
                if *count == 0 {
                    pins.remove(&self.0);
                }
            }
        });
    }
}

pub(crate) struct OldRows {
    /// What each change replaced, by its posting time.
    changes: BTreeMap<(Time, RowKey), Row>,
    /// The same keys the other way round, those that were noted first at the front. Most reads are only about the last
    /// changes, so they need only the last part. And a small set stays in the caches of the CPU, where a large one wouldn't.
    parts: VecDeque<Part>,
    /// What is left of a part that isn't needed any more. To free all of it at once would keep the shard waiting.
    unneeded: btree_set::IntoIter<(InStore, Time)>,
    /// The latest posting time of a change that is not in `changes`.
    forgotten: Time,
    size: usize,
    max_size: usize,
    /// How many times as much it can be while somebody needs them.
    pinned: usize,
}

/// The keys of some changes that were noted one after another.
#[derive(Default)]
struct Part {
    /// Some of these changes can be forgotten already.
    times: BTreeSet<(InStore, Time)>,
    latest: Time,
    /// Roughly the memory that they take.
    size: usize,
}

/// How many changes a [`Part`] has, unless their keys are long.
const PART: usize = if cfg!(test) { 3 } else { 1 << 14 };

/// A key in the order in which the store has the rows: by table, then by the bytes.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct InStore {
    table: TableNumber,
    /// The first bytes of the key, with zeros after a shorter one. Most keys differ there already, so that comparing them
    /// doesn't have to fetch the rest from somewhere else in memory.
    beginning: u128,
    key: Arc<[u8]>,
    place: RowPlace,
}

impl InStore {
    fn new(table: TableNumber, key: Arc<[u8]>, place: RowPlace) -> Self {
        let mut beginning = [0; 16];
        let len = key.len().min(beginning.len());
        beginning[..len].copy_from_slice(&key[..len]);
        Self {
            table,
            beginning: u128::from_be_bytes(beginning),
            key,
            place,
        }
    }
}

fn in_store(key: &RowKey) -> InStore {
    InStore::new(key.table, key.key.clone(), key.place)
}

fn row_key(key: &InStore) -> RowKey {
    RowKey {
        table: key.table,
        place: key.place,
        key: key.key.clone(),
    }
}

impl OldRows {
    /// Changes up to `forgotten` are not known.
    pub fn new(max_size: usize, forgotten: Time) -> Self {
        Self {
            changes: BTreeMap::new(),
            parts: VecDeque::new(),
            unneeded: BTreeSet::new().into_iter(),
            forgotten,
            size: 0,
            max_size,
            pinned: *PINNED,
        }
    }

    /// Notes that `row` was replaced or deleted at a time.
    pub fn add(&mut self, key: &RowKey, row: Row, at: Time) {
        self.size += size(key, &row);
        // A part keeps the keys of changes that are forgotten until all of its changes are, so it can't be large.
        let is_full = |part: &Part| part.times.len() >= PART || part.size >= self.max_size / 4;
        if self.parts.back().is_none_or(is_full) {
            self.parts.push_back(Part::default());
        }
        if let Some(part) = self.parts.back_mut() {
            part.times.insert((in_store(key), at));
            part.latest = part.latest.max(at);
            part.size += key_size(key);
        }
        self.changes.insert((at, key.clone()), row);
        while self.size > self.limit()
            && let Some(((at, key), row)) = self.changes.pop_first()
        {
            self.size -= size(&key, &row);
            self.forgotten = self.forgotten.max(at);
        }
        // Two for each new one, so there is mostly nothing left when the next part isn't needed any more.
        self.unneeded.by_ref().take(2).for_each(drop);
        let first = self.changes.first_key_value().map(|((at, _), _)| *at);
        let is_unneeded = |part: &Part| first.is_none_or(|first| part.latest < first);
        // Two parts, because this change can have begun one. And those that are noted late can be forgotten before the ones
        // in the parts in front of theirs.
        for _ in 0..2 {
            if let Some(unneeded) = self.parts.iter().position(is_unneeded)
                && let Some(part) = self.parts.remove(unneeded)
            {
                self.unneeded = part.times.into_iter();
            }
        }
    }

    /// The parts that can have changes after a time.
    fn parts_after(&self, at: Time) -> impl Iterator<Item = &Part> {
        self.parts.iter().filter(move |part| part.latest > at)
    }

    /// How much it keeps. The first change is needed if somebody reads as of a time before it.
    fn limit(&self) -> usize {
        let pinned = FIRST_PIN.load(Ordering::Relaxed);
        let first = self.changes.first_key_value();
        match first.is_some_and(|((at, _), _)| at.get() > pinned) {
            true => self.max_size * self.pinned,
            false => self.max_size,
        }
    }

    /// Notes that a row was also changed at a time that is before its last change. `row` is the one that is
    /// there now, and `change` makes the change to what a row had. Returns the row as it must be now, or
    /// `None` if `change` does.
    ///
    /// No read can have looked at that time or a later one yet, because it would have waited.
    pub fn change_past(
        &mut self,
        key: &RowKey,
        row: Row,
        at: Time,
        change: impl Fn(&[u8]) -> Option<Arc<[u8]>>,
    ) -> Option<Row> {
        let from = (in_store(key), at.checked_next()?);
        let to = (in_store(key), Time::MAX);
        let parts = self.parts_after(at);
        let times = parts.flat_map(|part| part.times.range(&from..=&to));
        let mut times: Vec<_> = times.map(|(_, time)| *time).collect();
        times.sort_unstable();
        for time in times {
            // It can be forgotten when this makes room.
            let Some(old) = self.changes.get_mut(&(time, key.clone())) else {
                continue;
            };
            let value = change(&old.value)?;
            self.size = self.size + value.len() - old.value.len();
            let before = std::mem::replace(&mut old.value, value);
            if old.posted_at < at {
                let posted_at = std::mem::replace(&mut old.posted_at, at);
                let before = Row {
                    value: before,
                    posted_at,
                };
                if at > self.forgotten {
                    self.add(key, before, at);
                }
            }
        }
        Some(Row {
            value: change(&row.value)?,
            posted_at: row.posted_at,
        })
    }

    /// Whether all changes after this time are still known.
    pub fn reach_back_to(&self, at: Time) -> bool {
        at >= self.forgotten
    }

    /// What was replaced after a time in a range of a table, with the row that each key had then. The first one is last.
    /// Returns nothing if so much has changed that it is better to look for one key after another.
    pub fn since(
        &self,
        at: Time,
        table: TableNumber,
        range: &RowRange,
        direction: Direction,
    ) -> Option<Vec<(RowKey, Option<&Row>)>> {
        const MANY: usize = 200;
        let Some(from) = at.checked_next() else {
            return Some(Vec::new());
        };
        let first = RowKey {
            table: TableNumber::new(0),
            place: RowPlace::new(0),
            key: [].into(),
        };
        let mut changes = self.changes.range((from, first)..);
        let mut found = Vec::new();
        for ((_, key), row) in changes.by_ref().take(MANY) {
            if key.table == table && range.contains(&key.key) {
                found.push((key.clone(), Some(row).filter(|row| row.posted_at <= at)));
            }
        }
        if changes.next().is_some() {
            return None;
        }
        // Of several changes of a row, the first one replaced what was there at that time.
        let place = |key: &RowKey| (key.key.clone(), key.place);
        found.sort_by_key(|(key, _)| place(key));
        found.dedup_by(|later, first| later.0 == first.0);
        if direction == Direction::Ascending {
            found.reverse();
        }
        Some(found)
    }

    /// The first key in a range of a table, or the last one if it goes backwards, whose row has changed
    /// after a time. It can also be one that has only changed before.
    pub fn next_key(
        &self,
        at: Time,
        table: TableNumber,
        range: &RowRange,
        direction: Direction,
    ) -> Option<RowKey> {
        let from = |table: TableNumber, key: &[u8]| {
            let first = InStore::new(table, key.into(), RowPlace::new(0));
            (first, Time::ZERO)
        };
        let end = match &range.end {
            Some(end) => from(table, end),
            None => from(table.next(), &[]),
        };
        let start = from(table, &range.start);
        let ranges = (self.parts_after(at)).map(|part| part.times.range(&start..&end));
        let (key, _) = match direction {
            Direction::Ascending => ranges.filter_map(|mut times| times.next()).min(),
            Direction::Descending => ranges.filter_map(|mut times| times.next_back()).max(),
        }?;
        Some(row_key(key))
    }

    /// The row that was there at a time, if it has changed since.
    pub fn row_at(&self, key: &RowKey, at: Time) -> Option<&Row> {
        let from = (in_store(key), at.checked_next()?);
        let times = (self.parts_after(at)).filter_map(|part| part.times.range(&from..).next());
        let times = times.filter(|(found, _)| *found == from.0);
        let changed_at = times.map(|(_, changed_at)| *changed_at).min()?;
        let row = self.changes.get(&(changed_at, key.clone()))?;
        (row.posted_at <= at).then_some(row)
    }
}

/// Roughly the memory that an entry takes.
fn size(key: &RowKey, row: &Row) -> usize {
    key_size(key) + row.value.len()
}

fn key_size(key: &RowKey) -> usize {
    200 + key.key.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(table: u32, name: u8) -> RowKey {
        RowKey {
            table: TableNumber::new(table),
            place: RowPlace::new(0),
            key: [name].into(),
        }
    }

    fn row(posted_at: u64) -> Row {
        Row {
            value: [posted_at as u8].into(),
            posted_at: t(posted_at),
        }
    }

    fn t(nanos: u64) -> Time {
        Time::new(nanos)
    }

    #[test]
    fn keys_have_the_order_of_the_store() {
        let long = [7; 20];
        let mut other = long;
        other[19] = 6;
        let keys: [&[u8]; 11] = [
            &[],
            &[0],
            &[0, 0],
            &[1],
            &[1, 0],
            &[1, 0, 0],
            &[1, 1],
            &long[..15],
            &long[..16],
            &long[..17],
            &long,
        ];
        let keys = keys.into_iter().chain([&other[..]]);
        let all = keys.flat_map(|key| [1, 2].map(|table| (table, key)));
        let all = all.flat_map(|(table, key)| [0, 1].map(|place| (table, key, place)));
        let all: Vec<_> = all.collect();
        let in_store = |(table, key, place): (u32, &[u8], u16)| {
            InStore::new(TableNumber::new(table), key.into(), RowPlace::new(place))
        };
        for a in &all {
            for b in &all {
                assert_eq!(in_store(*a).cmp(&in_store(*b)), a.cmp(b), "{a:?} {b:?}");
            }
        }
    }

    #[test]
    fn each_time_has_the_row_that_was_there() {
        let mut old = OldRows::new(1 << 20, t(3));
        let (a, b) = (key(1, 1), key(1, 2));
        old.add(&a, row(5), t(10));
        old.add(&key(2, 1), row(1), t(11));
        old.add(&a, row(10), t(20));
        // It came back at 30.
        old.add(&a, row(30), t(40));
        old.add(&b, row(2), t(15));
        // All keys that it finds, one after another.
        let keys = |start: &[u8], end: Option<&[u8]>, direction| {
            let (start, end) = (start.into(), end.map(<[u8]>::to_vec));
            let mut range = RowRange { start, end };
            let mut keys = Vec::new();
            while let Some(key) = old.next_key(t(0), TableNumber::new(1), &range, direction) {
                range = range.beyond(&key.key, direction);
                keys.push(key);
            }
            keys
        };
        let up = Direction::Ascending;
        let all = keys(&[], None, up);
        assert_eq!(all, [a.clone(), b.clone()]);
        assert_eq!(
            keys(&[], None, Direction::Descending),
            [b.clone(), a.clone()]
        );
        // Parts of it.
        assert_eq!(keys(&[2], None, up), std::slice::from_ref(&b));
        assert_eq!(keys(&[], Some(&[2]), up), std::slice::from_ref(&a));
        assert_eq!(keys(&[1], Some(&[1, 0]), up), std::slice::from_ref(&a));
        assert_eq!(keys(&[3], Some(&[4]), up), []);
        assert_eq!(keys(&[2], Some(&[2]), up), []);
        let at = |at| -> Vec<_> {
            let rows = all
                .iter()
                .filter_map(|k| Some((k.key[0], old.row_at(k, t(at))?)));
            rows.map(|(k, row)| (k, row.posted_at.get())).collect()
        };
        assert_eq!(at(4), [(2, 2)]);
        assert_eq!(at(9), [(1, 5), (2, 2)]);
        assert_eq!(at(10), [(1, 10), (2, 2)]);
        assert_eq!(at(20), []);
        assert_eq!(at(30), [(1, 30)]);
        assert_eq!(at(40), []);
        assert_eq!(at(u64::MAX), []);
        assert_eq!(old.row_at(&a, Time::MAX), None);
        assert!(old.reach_back_to(t(3)) && !old.reach_back_to(t(2)));
    }

    /// Many changes of a few rows, some of them noted late, against a plain list of them.
    #[test]
    fn parts_find_the_same_as_a_list() {
        let mut seed = 7u64;
        let mut random = |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        for max_size in [3_000, 1 << 20] {
            let mut old = OldRows::new(max_size, t(0));
            let mut all = BTreeMap::<(RowKey, u64), Row>::new();
            for step in 1..400u64 {
                let key = key(1, random(12) as u8);
                let at = (10 * step).saturating_sub(random(3) * random(40)) + 1;
                if t(at) > old.forgotten && !all.contains_key(&(key.clone(), at)) {
                    let mut before = all.range((key.clone(), 0)..(key.clone(), at));
                    // Every third one was inserted again a moment before.
                    let posted_at = match before.next_back() {
                        Some(((_, before), _)) if random(3) > 0 => *before,
                        _ => at - 1,
                    };
                    old.add(&key, row(posted_at), t(at));
                    all.insert((key, at), row(posted_at));
                }
                let at = old.forgotten.get() + random(10 * step + 1);
                let there = |key: &RowKey| {
                    let mut later = all.range((key.clone(), at + 1)..=(key.clone(), u64::MAX));
                    let (_, row) = later.next()?;
                    (row.posted_at <= t(at)).then_some(row)
                };
                let mut range = RowRange {
                    start: Vec::new(),
                    end: None,
                };
                let direction = match random(2) {
                    0 => Direction::Ascending,
                    _ => Direction::Descending,
                };
                let mut found = Vec::new();
                while let Some(key) = old.next_key(t(at), TableNumber::new(1), &range, direction) {
                    range = range.beyond(&key.key, direction);
                    found.push(key);
                }
                if direction == Direction::Descending {
                    found.reverse();
                }
                assert!(found.is_sorted_by_key(|key| key.key[0]));
                for name in 0..12 {
                    let key = self::key(1, name);
                    assert_eq!(old.row_at(&key, t(at)), there(&key), "{key:?} at {at}");
                    assert!(there(&key).is_none() || found.contains(&key));
                }
            }
            assert_eq!(old.forgotten > t(0), max_size == 3_000);
        }
    }

    #[test]
    fn forgotten_keys_take_little_memory() {
        // Each long key has a part of its own, which goes with it.
        let mut old = OldRows::new(20_000, t(0));
        for at in 1..20 {
            let mut key = key(1, at as u8);
            key.key = vec![at as u8; 10_000].into();
            old.add(&key, row(at - 1), t(at));
            let noted: usize = old.parts.iter().map(|part| part.times.len()).sum();
            assert_eq!(noted, old.changes.len());
        }
        // Many that are noted late, behind some that stay.
        let mut old = OldRows::new(1_000, t(0));
        for at in (1_000..1_003).chain(1..100) {
            old.add(&key(1, 1), row(at - 1), t(at));
            assert!(old.parts.len() <= 4, "{} parts", old.parts.len());
        }
        assert_eq!(old.row_at(&key(1, 1), t(1_001)), Some(&row(1_001)));
    }

    #[test]
    fn the_oldest_changes_go_first() {
        let mut old = OldRows::new(1_000, t(0));
        // It depends on the memory of the machine.
        old.pinned = 4;
        for at in 2..100 {
            old.add(&key(1, 1), row(at - 1), t(at));
        }
        let noted: usize = old.parts.iter().map(|part| part.times.len()).sum();
        assert!(noted < old.changes.len() + PART && (2..=5).contains(&old.changes.len()));
        assert!(old.reach_back_to(t(98)) && !old.reach_back_to(t(90)));
        assert_eq!(old.row_at(&key(1, 1), t(98)), Some(&row(98)));
        // Those that somebody needs can stay longer, except for older ones. Other tests can have pins too.
        let pin = Pin::new(t(98));
        for at in 100..104 {
            old.add(&key(1, 1), row(at - 1), t(at));
        }
        assert!(old.reach_back_to(t(98)) && !old.reach_back_to(t(90)));
        assert_eq!(old.row_at(&key(1, 1), t(98)), Some(&row(98)));
        drop(pin);
        old.max_size = 0;
        old.add(&key(1, 1), row(103), t(104));
        assert!(old.changes.is_empty() && old.size == 0 && old.forgotten == t(104));
        // Each new one has a part, and frees two.
        for at in 105..125 {
            old.add(&key(1, 1), row(at - 1), t(at));
        }
        assert!(old.parts.is_empty());
    }
}
