//! When this node has last changed which rows, for those who look at a copy that can be behind.

use std::hash::{BuildHasher, RandomState};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::numbers::Time;
use crate::types::{RowKey, Transaction, Write};

/// How many slots there are for the keys. Several keys can share one, and then the latest change counts for all of them.
const SLOTS: usize = 1 << 16;
/// Whoever changes more than this at once needn't note each key.
const MAX_NOTED: usize = 1_000;

/// The times of the latest commits that this node knows of, by the keys of their rows. So a client that has changed a row finds out
/// whether a copy on this node knows of that yet.
#[derive(Default)]
pub(crate) struct Recent {
    /// Only made if a shard has copies.
    slots: OnceLock<Box<[AtomicU64]>>,
    /// The latest commit that isn't in there.
    others: AtomicU64,
    hasher: RandomState,
}

/// What a transaction changes. See [`Recent::note`].
pub(crate) enum Changed {
    Slots(Vec<u16>),
    Anything,
}

impl Changed {
    pub fn by(transaction: &Transaction, recent: &Recent) -> Self {
        let slot = |write: &Write| match write {
            Write::InsertRow { key, .. }
            | Write::ChangeRow { key, .. }
            | Write::Update { key, .. }
            | Write::Unchanged { key, .. }
            | Write::Exists { key } => Some(recent.slot(key)),
            _ => None,
        };
        let slots = (transaction.len() <= MAX_NOTED)
            .then(|| transaction.writes.iter().map(slot).collect::<Option<_>>());
        slots.flatten().map_or(Self::Anything, Self::Slots)
    }
}

impl Recent {
    fn slot(&self, key: &RowKey) -> u16 {
        const { assert!(SLOTS == 1 << u16::BITS) };
        self.hasher.hash_one(key) as u16
    }

    /// As if a transaction had changed only this row.
    pub fn only(&self, key: &RowKey) -> Changed {
        Changed::Slots(vec![self.slot(key)])
    }

    /// Must be called before a client hears of the commit.
    pub fn note(&self, changed: &Changed, at: Time) {
        let slots = match changed {
            Changed::Slots(slots) => slots,
            Changed::Anything => {
                self.others.fetch_max(at.get(), Ordering::SeqCst);
                return;
            }
        };
        let all = self.slots.get_or_init(|| {
            let slots = std::iter::repeat_with(AtomicU64::default);
            slots.take(SLOTS).collect()
        });
        for slot in slots {
            all[usize::from(*slot)].fetch_max(at.get(), Ordering::SeqCst);
        }
    }

    /// The latest change of a row that this node knows of. It can be one of another row, but never an earlier one.
    pub fn latest(&self, key: &RowKey) -> Time {
        let slot = usize::from(self.slot(key));
        let of_slot = self.slots.get();
        let of_slot = of_slot.map_or(0, |slots| slots[slot].load(Ordering::SeqCst));
        Time::new(of_slot.max(self.others.load(Ordering::SeqCst)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::{all_of, insert, row_key};

    #[test]
    fn it_knows_the_latest_change_of_each_row() {
        let recent = Recent::default();
        let [first, second] = [row_key(0, 1), row_key(0, 2)];
        assert_eq!(recent.latest(&first), Time::ZERO);
        let note = |writes: Vec<Write>, at| {
            let changed = Changed::by(&all_of(writes), &recent);
            recent.note(&changed, Time::new(at));
        };
        note(vec![insert(0, 1, 0)], 7);
        note(vec![insert(0, 1, 0)], 5); // It heard of this one later.
        assert_eq!(recent.latest(&first), Time::new(7));
        // One time in 65,536 they share a slot.
        let is_shared = recent.slot(&first) == recent.slot(&second);
        assert_eq!(recent.latest(&second) == Time::ZERO, !is_shared);
        let many = (0..=MAX_NOTED as u64).map(|local| insert(1, local, 0));
        note(many.collect(), 9);
        assert_eq!(recent.latest(&second), Time::new(9));
        assert_eq!(recent.latest(&first), Time::new(9));
    }
}
