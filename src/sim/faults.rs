//! Disks that fail without a crash: reads, writes and syncs that return an error, and full disks.

use super::*;

/// What happened in all rounds, to show that they tested something.
#[derive(Default)]
struct Seen {
    stopped: BTreeMap<String, usize>,
    /// The fault hit a client's read, which must not stop the shard.
    survived: usize,
    failed_opens: usize,
    posted: usize,
    /// How often a transaction needed a reminder.
    rested: usize,
}

impl Cluster {
    /// Runs random traffic. If a shard's disk fails, only that shard stops. Every client of the
    /// others must still get an answer.
    fn run_with_faults(&mut self, failing: usize, fault: Fault, seen: &mut Seen) {
        let shards = self.shards.len();
        let mut stopped = false;
        for step in 0.. {
            assert!(step < 20_000, "the shards never finish");
            let live = |i: usize| !(stopped && i == failing);
            if step > 150 && (0..shards).all(|i| !live(i) || self.inboxes[i].is_empty()) {
                // A transaction that rests goes on only after a reminder, which can hit the fault too.
                let resting = (0..shards).find(|i| live(*i) && self.shards[*i].is_resting());
                let Some(shard) = resting else { break };
                seen.rested += 1;
                if let Err(e) = self.remind(shard) {
                    assert!(matches!(e, StorageError::Io(_)), "{e}");
                    assert_eq!(shard, failing);
                    stopped = true;
                    self.stop(failing);
                }
                continue;
            }
            match self.rng.below(5) {
                0 | 1 if step <= 150 => {
                    let transaction = self.random_transaction();
                    let coordinator = transaction.coordinator(shards as u16);
                    if live(coordinator.0 as usize) {
                        self.submit(transaction);
                    }
                }
                2 if step <= 150 => {
                    self.submit_read();
                    if stopped {
                        self.inboxes[failing].clear();
                    }
                }
                _ => {
                    let shard = self.rng.below(shards as u64) as usize;
                    if !live(shard) {
                        continue;
                    }
                    if let Err(e) = self.step(shard, 6) {
                        assert!(matches!(e, StorageError::Io(_)), "{e}");
                        assert_eq!(shard, failing);
                        stopped = true;
                        self.stop(failing);
                    }
                }
            }
        }
        assert!(self.unanswered.is_empty(), "a client never got its answer");
        let ended = lock(&self.disks[failing].0)
            .fuse
            .as_ref()
            .unwrap()
            .has_ended();
        assert!(ended || !stopped);
        if stopped {
            *seen.stopped.entry(format!("{fault:?}")).or_default() += 1;
        } else if ended {
            assert_eq!(fault, Fault::Read, "nobody noticed the fault");
            seen.survived += 1;
        }
    }
}

#[test]
fn a_failing_disk_loses_nothing_that_was_confirmed() {
    let mut seen = Seen::default();
    for seed in seeds(300) {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 1 + seed as usize % 3;
        let mut c = Cluster::with_memory(seed, shards, 500 << (seed % 5));
        for _ in 0..8 {
            let failing = c.rng.below(shards as u64) as usize;
            let faults = [Fault::Read, Fault::Write, Fault::FullDisk];
            let fault = faults[c.rng.below(3) as usize];
            let most = if fault == Fault::Read { 300 } else { 80 };
            let operations = 1 + c.rng.below(most);
            // Sometimes the disk already fails while the shards open.
            c.set_shard_fuse(failing, &Countdown::new(fault, operations));
            if c.rng.below(2) == 0 {
                match c.start() {
                    Ok(()) => {}
                    Err(StorageError::Io(_)) => {
                        seen.failed_opens += 1;
                        c.set_shard_fuse(failing, &None);
                        c.start().unwrap();
                    }
                    Err(e) => panic!("{e}"),
                }
            }
            if lock(&c.disks[failing].0).fuse.is_some() {
                c.run_with_faults(failing, fault, &mut seen);
            }
            // A full disk stays full until someone notices, so it may fail to open as well.
            if c.rng.below(2) == 0
                && let Err(e) = c.start()
            {
                assert!(matches!(e, StorageError::Io(_)), "{e}");
                seen.failed_opens += 1;
            }
            c.set_shard_fuse(failing, &None);
            if c.rng.below(2) == 0 {
                // The shard works again for a while before the power is lost.
                c.start().unwrap();
                c.drain();
                c.check_settled();
                for _ in 0..c.rng.below(20) {
                    let transaction = c.random_transaction();
                    c.submit(transaction);
                }
                c.drain();
            }
            c.crash();
            c.start().unwrap();
            c.drain();
            c.check_settled();
        }
        seen.posted += c.acknowledged.len();
    }
    println!(
        "{:?} stopped, {} survived, {} failed to open, {} transfers, {} rested",
        seen.stopped, seen.survived, seen.failed_opens, seen.posted, seen.rested
    );
    // Guards against a change that quietly stops this from testing anything.
    assert!(seen.stopped["Write"] > 500 && seen.stopped["FullDisk"] > 400);
    assert!(seen.stopped["Read"] > 20 && seen.survived > 20);
    assert!(seen.failed_opens > 100 && seen.posted > 50_000);
}

/// After a failed sync, the operating system believes that the data is on disk. A ledger that is
/// opened again must not find that data and build on it.
#[test]
fn what_a_failed_sync_left_out_is_cut_off() {
    let transfer = |n| Transfer {
        id: transfer_id(0, n),
        debit: account(0, 0),
        credit: account(0, 1),
        amount: 10,
    };
    for seed in 0..50 {
        let mut c = Cluster::new(seed, 1);
        // The write works, and the sync after it fails.
        c.set_shard_fuse(0, &Countdown::new(Fault::Write, 2));
        c.submit(one(transfer(1)));
        assert!(c.step(0, 1).is_err());
        c.unanswered.clear();

        c.start().unwrap();
        c.submit(one(transfer(2)));
        c.drain();
        assert_eq!(c.acknowledged.len(), 1);

        c.disks[0].lose_power(&mut c.rng);
        c.start().unwrap();
        c.drain();
        c.check_settled();
    }
}
