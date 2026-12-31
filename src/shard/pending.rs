//! A transaction that its coordinator has not decided yet.

use super::*;
use crate::positions::Positions;

/// A transaction on its way to a decision.
pub(crate) struct Pending<T> {
    pub(crate) reply_to: T,
    /// The writes that are still to be made.
    pub(super) writes: Part,
    pub(super) steps: Steps,
    pub(super) unreferenced: Unreferenced,
    pub(super) versions: Versions,
    /// It must get a later time than this.
    pub(super) after: Time,
    pub(super) duplicates: Vec<Duplicate>,
    /// Writes that appear twice in the transaction, with the index of the first one.
    repeated: Vec<(usize, usize)>,
    /// The writes that aren't in `writes` any more, because they are in `duplicates` or `repeated`.
    left_out: Part,
    must_be_new: Positions,
    pub(super) votes: Votes,
    /// How often another shard has sent this back to start again.
    pub(super) sent_back: u32,
}

pub(super) struct Votes {
    pub(super) missing: BTreeSet<ShardId>,
    /// The latest time since when one of the shards has held its part.
    pub(super) held_at: Time,
    pub(super) duplicates: Vec<Duplicate>,
    pub(super) refused: Option<(usize, Reject)>,
    pub(super) start_again: bool,
}

impl Votes {
    pub(super) fn new(missing: impl IntoIterator<Item = ShardId>, held_at: Time) -> Self {
        Self {
            missing: missing.into_iter().collect(),
            held_at,
            duplicates: Vec::new(),
            refused: None,
            start_again: false,
        }
    }

    /// Whether nobody has voted against it until now.
    pub(super) fn are_good(&self) -> bool {
        self.duplicates.is_empty() && self.refused.is_none() && !self.start_again
    }

    pub(super) fn add(&mut self, vote: Vote) {
        match vote {
            Ok(held_at) => self.held_at = self.held_at.max(held_at),
            Err(No::Duplicates(duplicates)) => self.duplicates.extend(duplicates),
            Err(No::Rejected(index, reject)) => self.refuse(index, reject),
            Err(No::StartAgain) => self.start_again = true,
        }
    }

    /// Keeps the first problem in the transaction, so the answer doesn't depend on timing.
    pub(super) fn refuse(&mut self, index: usize, reject: Reject) {
        if self.refused.is_none_or(|(first, _)| index < first) {
            self.refused = Some((index, reject));
        }
    }
}

/// Whether a shard would refuse a transaction for its size alone.
pub(crate) fn is_too_large(transaction: &Transaction) -> bool {
    let len: usize = transaction.writes.iter().map(Write::encoded_len).sum();
    len > MAX_TRANSACTION
}

/// Whether a key is greater than that of the last write, or its table has a higher number. Its place doesn't matter,
/// because it follows from these.
fn is_later(key: &RowKey, last: &Write) -> bool {
    match last {
        // The rows that it needs can be anywhere.
        Write::Exists { .. } => false,
        last => {
            (last.row_key()).is_some_and(|last| (key.table, &key.key) > (last.table, &last.key))
        }
    }
}

impl<T> Pending<T> {
    pub(crate) fn new(reply_to: T, transaction: Transaction) -> Result<Self, (T, Reject)> {
        if is_too_large(&transaction) {
            return Err((reply_to, Reject::TransactionTooLarge));
        }
        let mut writes = Vec::<(usize, Write)>::with_capacity(transaction.len());
        let (mut repeated, mut left_out) = (Vec::new(), Part::new());
        // Where the first write of each key is in `writes`. Many rows often come in the order of their keys, and as long as
        // they do, none of them can be there twice, and this stays empty.
        let mut first = KeyMap::<Key, usize>::new();
        let len = transaction.writes.len();
        let mut refused = None;
        if transaction.is_empty() {
            refused = Some(Reject::EmptyTransaction);
        }
        for (index, write) in transaction.writes.into_iter().enumerate() {
            if let Write::Exists { .. } = write {
                writes.push((index, write));
                continue;
            }
            if let Some(key) = write.row_key()
                && first.is_empty()
                && writes.last().is_none_or(|(_, last)| is_later(key, last))
            {
                writes.push((index, write));
                continue;
            }
            if first.is_empty() {
                first.reserve(len);
                let known = writes.iter().enumerate();
                let known = known.filter(|(_, (_, w))| !matches!(w, Write::Exists { .. }));
                first.extend(known.map(|(place, (_, write))| (write.key(), place)));
            }
            let place = writes.len();
            let earlier = *first.entry(write.key()).or_insert(place);
            if let Some(earlier) = writes.get(earlier) {
                if transaction.must_be_new.contains(index) {
                    refused = refused.or(Some(Reject::AlreadyExists(index)));
                } else if match (&earlier.1, &write) {
                    (
                        Write::ChangeRow { .. } | Write::Update { .. } | Write::Unchanged { .. },
                        _,
                    )
                    | (
                        _,
                        Write::ChangeRow { .. } | Write::Update { .. } | Write::Unchanged { .. },
                    ) => false,
                    (_, Write::InsertRow { .. }) => true,
                    (earlier, write) => earlier == write,
                } {
                    repeated.push((index, earlier.0));
                    left_out.push((index, write));
                } else {
                    refused = refused.or(Some(Reject::AlreadyExists(index)));
                }
                continue;
            }
            writes.push((index, write));
        }
        if let Some(reject) = refused {
            return Err((reply_to, reject));
        }
        Ok(Self {
            reply_to,
            writes,
            duplicates: Vec::new(),
            repeated,
            left_out,
            must_be_new: transaction.must_be_new,
            steps: transaction.steps,
            unreferenced: transaction.unreferenced,
            versions: transaction.versions,
            after: transaction.after,
            votes: Votes::new([], Time::ZERO),
            sent_back: 0,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.writes.len()
    }

    /// The writes that each shard has a part in.
    pub(crate) fn parts(&self, shard_count: ShardCount) -> BTreeMap<ShardId, Part> {
        let mut parts = BTreeMap::<ShardId, Part>::new();
        for (index, write) in &self.writes {
            let part = parts.entry(write.shard(shard_count)).or_default();
            part.push((*index, write.clone()));
        }
        parts
    }

    /// The same, but only [`Self::put_back`] brings them back.
    pub(crate) fn take_parts(&mut self, shard_count: ShardCount) -> BTreeMap<ShardId, Part> {
        let mut parts: Vec<_> = shard_count.shards().map(|_| Part::new()).collect();
        for (index, write) in std::mem::take(&mut self.writes) {
            let shard = write.shard(shard_count);
            parts[usize::from(shard.0)].push((index, write));
        }
        let parts = shard_count.shards().zip(parts);
        parts.filter(|(_, part)| !part.is_empty()).collect()
    }

    pub(crate) fn put_back(&mut self, parts: impl Iterator<Item = Part>) {
        self.writes = parts.flatten().collect();
        self.writes.sort_by_key(|(index, _)| *index);
    }

    /// The shard of the first write, if that isn't the `current` one. That includes writes that were left out, so that it is
    /// always the same shard, and a transaction can't go back and forth.
    pub(super) fn better_coordinator(
        &self,
        current: ShardId,
        shard_count: ShardCount,
    ) -> Option<ShardId> {
        let all = self.writes.iter().chain(&self.left_out);
        let (_, first) = all.min_by_key(|(index, _)| *index)?;
        Some(first.shard(shard_count)).filter(|first| *first != current)
    }

    /// Gives the transaction back as it came. Whoever gets it finds out again what to leave out.
    pub(super) fn into_transaction(mut self) -> (T, Transaction) {
        if !self.left_out.is_empty() {
            self.writes.append(&mut self.left_out);
            self.writes.sort_by_key(|(index, _)| *index);
        }
        let transaction = Transaction {
            writes: self.writes.into_iter().map(|(_, write)| write).collect(),
            must_be_new: self.must_be_new,
            steps: self.steps,
            unreferenced: self.unreferenced,
            versions: self.versions,
            after: self.after,
        };
        (self.reply_to, transaction)
    }

    /// Leaves out writes that were already made, unless they had to be new.
    pub(super) fn leave_out(&mut self, duplicates: Vec<Duplicate>) -> Result<(), Reject> {
        let mut indexes = duplicates.iter().map(|d| d.index);
        if let Some(index) = indexes.find(|i| self.must_be_new.contains(*i)) {
            return Err(Reject::AlreadyExists(index));
        }
        let known: HashSet<usize> = self.duplicates.iter().map(|d| d.index).collect();
        let mut new: BTreeMap<usize, Duplicate> =
            duplicates.into_iter().map(|d| (d.index, d)).collect();
        new.retain(|index, _| !known.contains(index));
        if !new.is_empty() {
            let writes = std::mem::take(&mut self.writes).into_iter();
            let (made, left) = writes.partition(|(index, _)| new.contains_key(index));
            self.writes = left;
            self.left_out.extend::<Part>(made);
        }
        self.duplicates.extend(new.into_values());
        Ok(())
    }

    pub(crate) fn receipt(&self, committed_at: Option<Time>) -> CommitReceipt {
        let mut duplicates = self.duplicates.clone();
        let latest = duplicates.iter().map(|d| d.posted_at).max();
        let posted_at = committed_at.or(latest).unwrap_or(Time::ZERO);
        let times: HashMap<usize, Time> =
            duplicates.iter().map(|d| (d.index, d.posted_at)).collect();
        duplicates.extend(self.repeated.iter().map(|&(index, first)| Duplicate {
            index,
            posted_at: times.get(&first).copied().unwrap_or(posted_at),
        }));
        duplicates.sort_by_key(|d| d.index);
        CommitReceipt {
            posted_at,
            duplicates,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::{Rng, all_of, insert, row_key};

    /// The keys are in order at first, so that both ways of finding those that are there twice have some.
    #[test]
    fn writes_of_the_same_key_are_found() {
        let mut random = Rng(1);
        for _ in 0..2_000 {
            let sorted = random.below(12);
            let others = random.below(6);
            let rows = (0..sorted).chain((0..others).map(|_| random.below(16)));
            let rows: Vec<_> = rows.map(|n| (n as usize % 3, n)).collect();
            let mut writes: Vec<_> = rows.iter().map(|(s, n)| insert(*s, *n, 1)).collect();
            if random.below(4) == 0 {
                let key = row_key(1, 1);
                writes.insert(
                    random.below(1 + writes.len() as u64) as usize,
                    Write::Exists { key },
                );
            }
            let mut transaction = all_of(writes.clone());
            let mut seen = HashSet::new();
            let is_repeated =
                |write: &Write| !matches!(write, Write::Exists { .. }) && !seen.insert(write.key());
            let repeated: Vec<_> = writes.iter().map(is_repeated).collect();
            let must_be_new = random.below(2) == 0;
            if must_be_new {
                transaction.must_be_new = (0..writes.len()).collect();
            }
            let first = repeated.iter().position(|is| *is);
            match Pending::new((), transaction) {
                Err((_, reject)) if writes.is_empty() => {
                    assert_eq!(reject, Reject::EmptyTransaction);
                }
                Err((_, reject)) => {
                    assert!(must_be_new);
                    assert_eq!(Some(reject), first.map(Reject::AlreadyExists));
                }
                Ok(mut pending) => {
                    assert!(first.is_none() || !must_be_new);
                    let duplicates = pending.receipt(Some(Time::new(5))).duplicates;
                    let duplicates: Vec<_> = duplicates.iter().map(|d| d.index).collect();
                    let expected = repeated.iter().enumerate().filter(|(_, is)| **is);
                    assert_eq!(duplicates, Vec::from_iter(expected.map(|(index, _)| index)));
                    // The parts have everything else, and can come back.
                    let before = pending.writes.clone();
                    let count = ShardCount::new(3).unwrap();
                    let parts = pending.take_parts(count);
                    assert!(pending.writes.is_empty());
                    for (shard, part) in &parts {
                        assert!(
                            !part.is_empty() && part.iter().all(|(_, w)| w.shard(count) == *shard)
                        );
                    }
                    pending.put_back(parts.into_values());
                    assert_eq!(pending.writes, before);
                    assert_eq!(pending.len(), repeated.iter().filter(|is| !**is).count());
                    // Another shard gets all of it, also what is already there.
                    if !must_be_new {
                        let there = before.iter().filter(|_| random.below(3) == 0);
                        let there = there.map(|(index, _)| Duplicate {
                            index: *index,
                            posted_at: Time::new(1),
                        });
                        pending.leave_out(there.collect()).unwrap();
                    }
                    let to = writes[0].shard(count);
                    for shard in count.shards() {
                        let better = pending.better_coordinator(shard, count);
                        assert_eq!(better, (shard != to).then_some(to));
                    }
                    assert_eq!(pending.into_transaction().1.writes, writes);
                }
            }
        }
    }
}
