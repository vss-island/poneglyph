//! A transaction that its coordinator has not decided yet.

use super::*;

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
    must_be_new: BTreeSet<usize>,
    pub(super) votes: Votes,
    /// How often another shard has sent this back to start again.
    pub(super) sent_back: u32,
}

#[derive(Default)]
pub(super) struct Votes {
    pub(super) missing: BTreeSet<ShardId>,
    pub(super) duplicates: Vec<Duplicate>,
    pub(super) refused: Option<(usize, Reject)>,
    pub(super) start_again: bool,
}

impl Votes {
    pub(super) fn add(&mut self, vote: Vote) {
        match vote {
            Ok(checked) => {
                self.duplicates.extend(checked.duplicates);
            }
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

impl<T> Pending<T> {
    pub(crate) fn new(reply_to: T, transaction: Transaction) -> Result<Self, (T, Reject)> {
        let mut writes = Vec::<(usize, Write)>::with_capacity(transaction.len());
        let mut repeated = Vec::new();
        // Where the first write of each key is in `writes`.
        let mut first = HashMap::<Key, usize>::with_capacity(transaction.len());
        let mut refused = None;
        if transaction.is_empty() {
            refused = Some(Reject::EmptyTransaction);
        }
        if is_too_large(&transaction) {
            return Err((reply_to, Reject::TransactionTooLarge));
        }
        for (index, write) in transaction.writes.into_iter().enumerate() {
            if let Write::Exists { .. } = write {
                writes.push((index, write));
                continue;
            }
            let place = writes.len();
            let earlier = *first.entry(write.key()).or_insert(place);
            if let Some(earlier) = writes.get(earlier) {
                if transaction.must_be_new.contains(&index) {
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
            must_be_new: transaction.must_be_new,
            steps: transaction.steps,
            unreferenced: transaction.unreferenced,
            versions: transaction.versions,
            after: transaction.after,
            votes: Votes::default(),
            sent_back: 0,
        })
    }

    /// The writes that each shard has a part in.
    pub(crate) fn parts(&self, shard_count: ShardCount) -> BTreeMap<ShardId, Part> {
        let mut parts = BTreeMap::<ShardId, Part>::new();
        for (index, write) in &self.writes {
            let part = parts.entry(write.key().shard(shard_count)).or_default();
            part.push((*index, write.clone()));
        }
        parts
    }

    /// Leaves out writes that were already made, unless they had to be new.
    pub(super) fn leave_out(&mut self, duplicates: Vec<Duplicate>) -> Result<(), Reject> {
        let mut indexes = duplicates.iter().map(|d| d.index);
        if let Some(index) = indexes.find(|i| self.must_be_new.contains(i)) {
            return Err(Reject::AlreadyExists(index));
        }
        let known: HashSet<usize> = self.duplicates.iter().map(|d| d.index).collect();
        let mut new: BTreeMap<usize, Duplicate> =
            duplicates.into_iter().map(|d| (d.index, d)).collect();
        new.retain(|index, _| !known.contains(index));
        self.writes.retain(|(index, _)| !new.contains_key(index));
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
