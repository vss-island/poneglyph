//! The different values of an aggregate with `DISTINCT`.

use super::*;
use std::borrow::Cow;

/// All of them are kept until the end, when only one of each is added up.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct Distinct {
    /// Integers have a set of their own, which takes a quarter of the memory.
    integers: hashbrown::HashSet<i64>,
    others: hashbrown::HashSet<Value>,
    /// The memory that the values take.
    size: usize,
}

/// The sets have one more byte for each place, and right after they have grown, only 7 of 16 places are taken.
const SIZE_OF_INTEGER: usize = ((size_of::<i64>() + 1) * 16).div_ceil(7);

impl Distinct {
    pub fn insert(&mut self, value: Cow<Value>) {
        if let Value::Int(n) = &*value {
            if self.integers.insert(*n) {
                self.size += SIZE_OF_INTEGER;
            }
        } else if !self.others.contains(&*value) {
            self.size += size_of::<Value>() + size_of_values(std::slice::from_ref(&*value));
            self.others.insert(value.into_owned());
        }
    }

    pub fn merge(&mut self, mut other: Self) {
        if other.len() > self.len() {
            std::mem::swap(self, &mut other);
        }
        for value in other.into_values() {
            self.insert(Cow::Owned(value));
        }
    }

    pub fn len(&self) -> usize {
        self.integers.len() + self.others.len()
    }

    /// The memory that they take.
    pub fn size(&self) -> usize {
        self.size
    }

    pub fn into_values(self) -> impl Iterator<Item = Value> {
        let integers = self.integers.into_iter().map(Value::Int);
        integers.chain(self.others)
    }
}
