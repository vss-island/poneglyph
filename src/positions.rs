//! A set of positions in a list.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Positions in a list, as ranges. Most lists have few of them, however long they are.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Positions {
    /// The end of each range by its start. They neither overlap nor touch.
    ranges: BTreeMap<usize, usize>,
}

impl Positions {
    /// The range with this position.
    fn range(&self, position: usize) -> Option<(usize, usize)> {
        let (start, end) = self.ranges.range(..=position).next_back()?;
        (position < *end).then_some((*start, *end))
    }

    pub fn contains(&self, position: usize) -> bool {
        self.range(position).is_some()
    }

    /// Whether it wasn't there yet.
    pub fn insert(&mut self, position: usize) -> bool {
        let mut start = position;
        if let Some((before, end)) = self.ranges.range_mut(..=position).next_back() {
            if position < *end {
                return false;
            }
            if position == *end {
                start = *before;
                *end += 1;
            }
        }
        // Most are added at the end, and then there is nothing after them.
        let after = match self.ranges.last_key_value() {
            Some((last, _)) if *last > position => self.ranges.remove(&(position + 1)),
            _ => None,
        };
        if start == position || after.is_some() {
            self.ranges.insert(start, after.unwrap_or(position + 1));
        }
        true
    }

    /// Whether it was there.
    pub fn remove(&mut self, position: usize) -> bool {
        let Some((start, end)) = self.range(position) else {
            return false;
        };
        match start == position {
            true => self.ranges.remove(&start),
            false => self.ranges.insert(start, position),
        };
        if position + 1 < end {
            self.ranges.insert(position + 1, end);
        }
        true
    }
}

impl FromIterator<usize> for Positions {
    fn from_iter<I: IntoIterator<Item = usize>>(positions: I) -> Self {
        let mut all = Self::default();
        for position in positions {
            all.insert(position);
        }
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn it_is_a_set() {
        let mut random = crate::sim::Rng(1);
        for _ in 0..200 {
            let mut positions = Positions::default();
            let mut set = BTreeSet::new();
            for _ in 0..200 {
                let position = random.below(24) as usize;
                match random.below(5) {
                    0 | 1 => assert_eq!(positions.remove(position), set.remove(&position)),
                    _ => assert_eq!(positions.insert(position), set.insert(position)),
                }
                for position in 0..26 {
                    assert_eq!(positions.contains(position), set.contains(&position));
                }
                // The same positions always have the same ranges.
                assert_eq!(positions, set.iter().copied().collect());
                let mut before = None;
                for (start, end) in &positions.ranges {
                    assert!(start < end && before.is_none_or(|before| before < *start));
                    before = Some(*end);
                }
            }
        }
    }

    #[test]
    fn a_long_list_takes_one_range() {
        let positions: Positions = (0..100_000).collect();
        assert_eq!(positions.ranges.len(), 1);
    }
}
