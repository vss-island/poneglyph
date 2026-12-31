//! Rows that were replaced or deleted a short while ago.
//!
//! A read of several shards looks at all of them as of one time, and reaches each a moment later. If
//! a row has changed in between, the read has to get the row as it was. So a shard keeps what its
//! last changes replaced, up to a fixed amount of memory. A read that comes too late for that fails,
//! and has to start again with a new time.
//!
//! None of this is on disk. Reads don't survive a restart either.

use std::collections::{BTreeMap, VecDeque, btree_map};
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
    /// What the last changes replaced, those that were noted first at the front. It goes away in whole parts. Most reads are
    /// only about the last changes, so they need only the last part. And a small map stays in the caches of the CPU, where a
    /// large one wouldn't.
    parts: VecDeque<Part>,
    /// What is left of a part that isn't needed any more. To free all of it at once would keep the shard waiting.
    unneeded: btree_map::IntoIter<(InStore, Time), Row>,
    /// The latest posting time of a change that is not in `parts`.
    forgotten: Time,
    size: usize,
    max_size: usize,
    /// How many times as much it can be while somebody needs them.
    pinned: usize,
}

/// Some changes that were noted one after another.
#[derive(Default)]
struct Part {
    /// What each of them replaced, by the row and the posting time of the change.
    rows: BTreeMap<(InStore, Time), Row>,
    /// The same changes in the order of their times.
    order: Vec<(Time, RowKey)>,
    /// Roughly the memory that they take.
    size: usize,
}

impl Part {
    /// The posting time of its last change.
    fn latest(&self) -> Time {
        self.order.last().map_or(Time::ZERO, |(at, _)| *at)
    }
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
            parts: VecDeque::new(),
            unneeded: BTreeMap::new().into_iter(),
            forgotten,
            size: 0,
            max_size,
            pinned: *PINNED,
        }
    }

    /// Notes that `row` was replaced or deleted at a time.
    pub fn add(&mut self, key: &RowKey, row: Row, at: Time) {
        // A part goes away as a whole, so it can't be large. But a read looks into each of them, so there can't be many
        // either while more is kept.
        let most = self.limit() / 8;
        let is_full = |part: &Part| part.rows.len() >= PART || part.size >= most;
        if self.parts.back().is_none_or(is_full) {
            self.parts.push_back(Part::default());
        }
        if let Some(part) = self.parts.back_mut() {
            let size = size(key, &row);
            self.size += size;
            part.size += size;
            // Nearly always it is the latest one.
            let place = match part.latest() <= at {
                true => part.order.len(),
                false => part.order.partition_point(|(time, _)| *time <= at),
            };
            part.order.insert(place, (at, key.clone()));
            part.rows.insert((in_store(key), at), row);
        }
        // Two for each new one, so there is mostly nothing left when the next part goes.
        self.unneeded.by_ref().take(2).for_each(drop);
        while self.size > self.limit()
            && let Some(part) = self.parts.pop_front()
        {
            self.size -= part.size;
            self.forgotten = self.forgotten.max(part.latest());
            self.unneeded = part.rows.into_iter();
        }
    }

    /// The parts that can have changes after a time.
    fn parts_after(&self, at: Time) -> impl Iterator<Item = &Part> {
        self.parts.iter().filter(move |part| part.latest() > at)
    }

    /// How much it keeps. The first part is needed if somebody reads as of a time before one of its changes.
    fn limit(&self) -> usize {
        let pinned = FIRST_PIN.load(Ordering::Relaxed);
        let first = self.parts.front();
        match first.is_some_and(|part| part.latest().get() > pinned) {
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
        let mut before = None;
        for part in self.parts.iter_mut().filter(|part| part.latest() > at) {
            for (_, old) in part.rows.range_mut(&from..=&to) {
                let value = change(&old.value)?;
                part.size = part.size + value.len() - old.value.len();
                self.size = self.size + value.len() - old.value.len();
                let value = std::mem::replace(&mut old.value, value);
                // Only the first change after that time replaced what was there then.
                if old.posted_at < at {
                    let posted_at = std::mem::replace(&mut old.posted_at, at);
                    before = Some(Row { value, posted_at });
                }
            }
        }
        if let Some(before) = before
            && at > self.forgotten
        {
            self.add(key, before, at);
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
        let mut found = Vec::new();
        let mut count = 0;
        for part in self.parts_after(at) {
            let known = part.order.partition_point(|(time, _)| *time <= at);
            count += part.order.len() - known;
            if count > MANY {
                return None;
            }
            for (time, key) in &part.order[known..] {
                if key.table == table && range.contains(&key.key) {
                    let row = part.rows.get(&(in_store(key), *time));
                    let row = row.filter(|row| row.posted_at <= at);
                    found.push((*time, key.clone(), row));
                }
            }
        }
        // Of several changes of a row, the first one replaced what was there at that time.
        let place = |key: &RowKey| (key.key.clone(), key.place);
        found.sort_by_key(|(time, key, _)| (place(key), *time));
        found.dedup_by(|later, first| later.1 == first.1);
        let found = found.into_iter().map(|(_, key, row)| (key, row));
        let mut found: Vec<_> = found.collect();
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
        let ranges = (self.parts_after(at)).map(|part| part.rows.range(&start..&end));
        let ends = ranges.filter_map(|mut rows| match direction {
            Direction::Ascending => rows.next(),
            Direction::Descending => rows.next_back(),
        });
        let keys = ends.map(|(key, _)| key);
        let (key, _) = match direction {
            Direction::Ascending => keys.min(),
            Direction::Descending => keys.max(),
        }?;
        Some(row_key(key))
    }

    /// Whether one of the rows that were there at a time in a range of a table was replaced or deleted since.
    pub fn had_others(&self, table: TableNumber, range: &RowRange, at: Time) -> bool {
        if let Some(changes) = self.since(at, table, range, Direction::Ascending) {
            return changes.iter().any(|(_, row)| row.is_some());
        }
        let mut rest = range.clone();
        while let Some(key) = self.next_key(at, table, &rest, Direction::Ascending) {
            if self.row_at(&key, at).is_some() {
                return true;
            }
            rest = rest.beyond(&key.key, Direction::Ascending);
        }
        false
    }

    /// The row that was there at a time, if it has changed since.
    pub fn row_at(&self, key: &RowKey, at: Time) -> Option<&Row> {
        let from = (in_store(key), at.checked_next()?);
        let rows = (self.parts_after(at)).filter_map(|part| part.rows.range(&from..).next());
        let rows = rows.filter(|((found, _), _)| *found == from.0);
        let (_, row) = rows.min_by_key(|((_, changed_at), _)| *changed_at)?;
        (row.posted_at <= at).then_some(row)
    }
}

/// Roughly the memory that an entry takes.
fn size(key: &RowKey, row: &Row) -> usize {
    200 + key.key.len() + row.value.len()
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
    fn it_keeps_little_more_than_it_may() {
        // Long keys and long rows have parts of their own.
        for (key_len, row_len) in [(10_000, 1), (1, 10_000)] {
            let mut old = OldRows::new(30_000, t(0));
            for at in 1..20 {
                let mut key = key(1, at as u8);
                key.key = vec![at as u8; key_len].into();
                let mut row = row(at - 1);
                row.value = vec![0; row_len].into();
                old.add(&key, row, t(at));
                assert_eq!(old.parts.len(), at.min(2) as usize);
                assert_eq!(
                    old.size,
                    old.parts.iter().map(|part| part.size).sum::<usize>()
                );
            }
            assert_eq!(old.forgotten, t(17));
        }
        // Many that are noted late.
        let mut old = OldRows::new(1_000, t(0));
        // Other tests can have pins too.
        old.pinned = 1;
        for at in (1_000..1_003).chain(1..100) {
            old.add(&key(1, 1), row(at - 1), t(at));
            assert!(old.parts.len() <= 5, "{} parts", old.parts.len());
        }
    }

    #[test]
    fn a_read_has_few_parts_to_look_into() {
        let mut old = OldRows::new(1 << 16, t(0));
        old.pinned = 4;
        // All changes are later than this one, and than those of other tests.
        let pin = Pin::new(t(1_000_000));
        for at in 1_000_001..1_000_200 {
            let mut row = row(at - 1);
            row.value = vec![0; 15_000].into();
            old.add(&key(1, at as u8), row, t(at));
            assert!(old.parts.len() <= 10, "{} parts", old.parts.len());
        }
        assert!(old.size > 3 << 16);
        drop(pin);
    }

    #[test]
    fn the_oldest_changes_go_first() {
        let mut old = OldRows::new(1_000, t(0));
        // It depends on the memory of the machine.
        old.pinned = 4;
        for at in 2..100 {
            old.add(&key(1, 1), row(at - 1), t(at));
        }
        let count = |old: &OldRows| old.parts.iter().map(|part| part.rows.len()).sum::<usize>();
        assert!((2..=5).contains(&count(&old)));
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
        assert!(old.parts.is_empty() && old.size == 0 && old.forgotten == t(104));
    }

    #[test]
    fn a_late_change_is_in_all_later_ones() {
        let mut old = OldRows::new(1 << 20, t(0));
        let key = key(1, 1);
        let with = |values: &[u8], posted_at| Row {
            value: values.into(),
            posted_at: t(posted_at),
        };
        for at in [10, 20, 30, 40, 50] {
            old.add(&key, with(&[at as u8], at - 10), t(at));
        }
        let late = |value: &[u8]| Some([value, &[7]].concat().into());
        let now = old.change_past(&key, with(&[60], 50), t(25), late);
        assert_eq!(now, Some(with(&[60, 7], 50)));
        let at = |at| old.row_at(&key, t(at)).cloned();
        assert_eq!(at(15), Some(with(&[20], 10)));
        assert_eq!(at(24), Some(with(&[30], 20)));
        assert_eq!(at(25), Some(with(&[30, 7], 25)));
        assert_eq!(at(30), Some(with(&[40, 7], 30)));
        assert_eq!(at(45), Some(with(&[50, 7], 40)));
        assert_eq!(
            old.size,
            old.parts.iter().map(|part| part.size).sum::<usize>()
        );
        let all = RowRange {
            start: Vec::new(),
            end: None,
        };
        let since = |at| old.since(t(at), TableNumber::new(1), &all, Direction::Ascending);
        assert_eq!(since(24), Some(vec![(key.clone(), Some(&with(&[30], 20)))]));
        assert_eq!(
            since(25),
            Some(vec![(key.clone(), Some(&with(&[30, 7], 25)))])
        );
        assert_eq!(since(50), Some(vec![]));
    }
}
