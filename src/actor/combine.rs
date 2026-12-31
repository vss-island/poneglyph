//! Commits the transactions of several clients at once, with one sync.
//!
//! With few clients that send small changes, threads take most of the time: each step wakes one up, and each waits for the
//! disk on its own. So whoever has a transaction across shards puts it into a queue. The first one there takes the turns of
//! all these shards and commits what is in the queue, see `src/together.rs`. The others only wait for their answers. What came
//! meanwhile is next. The first client has its answer by then, so another thread goes on with that, the committer.
//!
//! If most transactions stay on one shard, the actors get more done, because each has a thread of its own. So that only
//! happens while many go across shards. It then includes those on one shard, whose actor would be in the way.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Condvar;

use super::*;

/// A transaction whose shards are all here.
pub(super) struct Job {
    pub shards: BTreeSet<ShardId>,
    pub coordinator: ShardId,
    pub reply_to: ReplyTo,
    pub transaction: Transaction,
}

#[derive(Default)]
pub(super) struct Combiner {
    queue: Mutex<Vec<Job>>,
    /// Whoever has this commits what is in the queue.
    leading: Mutex<()>,
    /// How many of the last transactions went across shards, from 0 to [`ALL`]. It needs not be exact.
    share: AtomicUsize,
    /// Whether transactions are committed together at the moment.
    is_on: AtomicBool,
    /// What the committer has to do.
    call: Mutex<Call>,
    called: Condvar,
}

/// See [`Combiner::share`].
const ALL: usize = 1 << 16;

#[derive(Default)]
struct Call {
    is_wanted: bool,
    is_over: bool,
}

impl Combiner {
    /// Notes a small transaction on so many shards. Returns whether it should be committed together with others.
    ///
    /// Both ways are about as fast if half of all go across shards, but changing between them all the time costs a quarter.
    /// So there is a wide gap between beginning and ending it.
    pub fn wants(&self, shards: usize) -> bool {
        let share = self.share.load(Ordering::Relaxed);
        let target = if shards > 1 { ALL } else { 0 };
        let share = share - share / 256 + target / 256;
        self.share.store(share, Ordering::Relaxed);
        let was_on = self.is_on.load(Ordering::Relaxed);
        let is_on = share > if was_on { ALL / 8 * 3 } else { ALL / 8 * 5 };
        if is_on != was_on {
            self.is_on.store(is_on, Ordering::Relaxed);
        }
        is_on
    }

    fn call(&self) -> MutexGuard<'_, Call> {
        self.call.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn queue(&self) -> MutexGuard<'_, Vec<Job>> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ends the thread that runs [`Places::keep_committing`].
    pub fn end(&self) {
        self.call().is_over = true;
        self.called.notify_all();
    }
}

impl Places {
    /// Commits it, now or together with others. If this thread `can_wait`, it may do that itself.
    pub(super) fn combine(&self, job: Job, can_wait: bool) {
        self.combiner.queue().push(job);
        if !can_wait {
            return self.call_committer();
        }
        match catch_unwind(AssertUnwindSafe(|| self.commit_queue())) {
            Ok(false) => {}
            Ok(true) => self.call_committer(),
            Err(bug) => {
                // Others may wait for what is in the queue.
                self.call_committer();
                resume_unwind(bug);
            }
        }
    }

    fn call_committer(&self) {
        let mut call = self.combiner.call();
        if call.is_over {
            drop(call);
            while self.commit_queue() {}
            return;
        }
        call.is_wanted = true;
        drop(call);
        self.combiner.called.notify_one();
    }

    /// The committer.
    pub(super) fn keep_committing(&self) {
        loop {
            let call = self.combiner.call();
            let wait = |call: &mut Call| !call.is_wanted && !call.is_over;
            let mut call = (self.combiner.called)
                .wait_while(call, wait)
                .unwrap_or_else(PoisonError::into_inner);
            call.is_wanted = false;
            let is_over = call.is_over;
            drop(call);
            // After a bug, the actors of these shards notice it and stop. The other shards still need this thread.
            while catch_unwind(AssertUnwindSafe(|| self.commit_queue())).unwrap_or(true) {}
            if is_over {
                return;
            }
        }
    }

    /// Commits what is in the queue, unless somebody else is at it. Returns whether there is more now that nobody has seen.
    fn commit_queue(&self) -> bool {
        let combiner = &self.combiner;
        let leading = match combiner.leading.try_lock() {
            Ok(leading) => leading,
            // A bug has ended somebody else's turn, and the shards that were in it.
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            // Whoever that is looks at the queue again after letting go.
            Err(TryLockError::WouldBlock) => return false,
        };
        let jobs = std::mem::take(&mut *combiner.queue());
        if !jobs.is_empty() {
            for job in self.commit_together(jobs, true) {
                self.give(job);
            }
        }
        drop(leading);
        !combiner.queue().is_empty()
    }

    /// Gives a transaction to the actor that coordinates it.
    pub(super) fn give(&self, job: Job) {
        // If the shard isn't here any more, dropping the message says so.
        self.read()[usize::from(job.coordinator.0)].send(Input::Commit {
            reply_to: job.reply_to,
            transaction: job.transaction,
        });
    }

    /// Commits some transactions with one sync for all of their shards. Returns those with a shard whose turn it can't get, if it
    /// `can_wait` for that or not.
    pub(super) fn commit_together(&self, jobs: Vec<Job>, can_wait: bool) -> Vec<Job> {
        let journal = self.journal.as_ref().expect("it was asked for before");
        let shards: BTreeSet<_> = jobs.iter().flat_map(|job| &job.shards).copied().collect();
        // They are dropped after the turns.
        let nudges: Vec<_> = shards
            .iter()
            .filter_map(|shard| {
                let (mailbox, glass) = self.here(*shard)?;
                Some((*shard, Nudge { mailbox, glass }))
            })
            .collect();
        let turns = nudges
            .iter()
            .filter_map(|(shard, nudge)| Some((*shard, nudge.glass.take_part(can_wait)?)));
        let mut members: BTreeMap<_, _> = turns.collect();
        let is_possible = |job: &Job| job.shards.iter().all(|shard| members.contains_key(shard));
        let (jobs, others): (Vec<_>, Vec<_>) = jobs.into_iter().partition(is_possible);
        members.retain(|shard, _| jobs.iter().any(|job| job.shards.contains(shard)));
        if jobs.is_empty() {
            return others;
        }
        let transactions = jobs
            .into_iter()
            .map(|job| (job.coordinator, job.reply_to, job.transaction));
        let count = self.shard_count();
        match together::commit(journal, &mut members, count, transactions.collect(), now()) {
            Ok(outputs) => {
                for (from, outputs) in outputs {
                    if !outputs.is_empty() {
                        self.deliver(from, outputs);
                    }
                }
                members.values_mut().for_each(|m| m.finish());
            }
            Err(e) => (members.values_mut()).for_each(|m| m.fail(together::copy_of(&e))),
        }
        others
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Notes 100,000 transactions, of which so many percent go across shards, in an order that looks random. Returns how
    /// often the answer changed, and the last one.
    fn note(combiner: &Combiner, percent: u64) -> (usize, bool) {
        let mut seed = 1u64;
        let answers: Vec<bool> = std::iter::repeat_with(|| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            combiner.wants(if seed % 100 < percent { 2 } else { 1 })
        })
        .take(100_000)
        .collect();
        let changes = answers.windows(2).filter(|w| w[0] != w[1]).count();
        (changes, answers[answers.len() - 1])
    }

    #[test]
    fn it_does_not_change_all_the_time() {
        let combiner = Combiner::default();
        assert_eq!(note(&combiner, 50), (0, false));
        assert_eq!(note(&combiner, 75), (1, true)); // Random rows on four shards.
        assert_eq!(note(&combiner, 50), (0, true));
        assert_eq!(note(&combiner, 10), (1, false));
        assert_eq!(note(&combiner, 100), (1, true));
    }
}
