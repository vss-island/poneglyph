//! What takes too long to read at once.

use super::*;
use std::sync::{PoisonError, RwLock};

/// These places, as far as somebody has noticed.
///
/// A query first tries to look at all shards at the same moment, because that is the fastest way for few rows. With many, it
/// has to begin again, so the next one that reads as much of the same table should know that.
#[derive(Default)]
pub(in crate::sql) struct LargePlaces(RwLock<HashSet<Place>>);

/// A table or an index, and roughly how much of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct Place {
    number: TableNumber,
    /// `None` for everything.
    width: Option<Width>,
}

/// How far the ends of a range are apart, as the number of bits of the difference if both are numbers below one. So ranges
/// of about the same length have the same width, wherever they are, if the keys are numbers or times.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Width(i64);

impl Width {
    fn of(range: &RowRange) -> Option<Self> {
        let (start, end) = (&range.start, range.end.as_ref()?);
        let common = start.iter().zip(end).take_while(|(a, b)| a == b).count();
        let next = |key: &[u8]| {
            let mut bytes = [0; 8];
            for (byte, from) in bytes.iter_mut().zip(&key[common..]) {
                *byte = *from;
            }
            u64::from_be_bytes(bytes)
        };
        let difference = next(end).saturating_sub(next(start));
        let bits = difference.checked_ilog2().unwrap_or(0);
        Some(Self(i64::from(bits) - 8 * common as i64))
    }
}

/// Some can be of tables that were dropped.
const MOST: usize = 10_000;

impl LargePlaces {
    pub(super) fn has(&self, place: Place) -> bool {
        let places = self.0.read().unwrap_or_else(PoisonError::into_inner);
        places.contains(&place)
    }

    pub(super) fn set(&self, place: Place, is_large: bool) {
        if self.has(place) == is_large {
            return;
        }
        let mut places = self.0.write().unwrap_or_else(PoisonError::into_inner);
        if !is_large {
            places.remove(&place);
            return;
        }
        if places.len() >= MOST {
            places.clear();
        }
        places.insert(place);
    }
}

/// The place that these scans read on several shards, or `None` if they read a few rows, or several places.
pub(super) fn place_of(table: &Table, scans: &[(ShardId, Arc<Scan>)]) -> Option<Place> {
    let [(_, scan), _, ..] = scans else {
        return None;
    };
    if scan.needed.is_some() && scan.select.grouping.is_none() {
        return None;
    }
    let ([access], number) = (&scan.accesses[..], table.number) else {
        return None;
    };
    let (number, range) = match access {
        Access::Row(_) => return None,
        Access::Everything => (number, None),
        Access::Rows { range, .. } => (number, Some(range)),
        Access::Index { index, range, .. } => (*index, Some(range)),
    };
    // Without an end it goes up to the last one, which is as much as everything for all that is known.
    let width = range.and_then(Width::of);
    if range.is_some() && width.is_none() {
        return None;
    }
    Some(Place { number, width })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_of_the_same_length_have_the_same_width() {
        let range = |start: i64, end: i64| RowRange {
            start: (start as u64 ^ 1 << 63).to_be_bytes().to_vec(),
            end: Some((end as u64 ^ 1 << 63).to_be_bytes().to_vec()),
        };
        let width = |start, end| Width::of(&range(start, end)).unwrap().0;
        assert_eq!(width(1_000, 2_000), 9);
        for start in [-500, 0, 65_000, 300_000, (1 << 32) - 7] {
            assert_eq!(width(start, start + 1_000), 9);
            assert_eq!(width(start, start + 1), 0);
            assert_eq!(width(start, start + 100_000), 16);
        }
        let open = RowRange {
            start: vec![1],
            end: None,
        };
        assert_eq!(Width::of(&open), None);
    }
}
