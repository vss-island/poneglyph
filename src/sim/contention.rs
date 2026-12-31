//! Transactions that want the same keys, and shards that stop in the middle of that.

use super::*;

impl Cluster {
    /// Transactions that mostly want the same few keys, in any order and combination.
    pub(super) fn contended_transaction(&mut self) -> Transaction {
        let shards = self.disks.len();
        let mut writes = Vec::new();
        for _ in 0..1 + self.rng.below(4) {
            let n = self.rng.below(6);
            // Sometimes another row with the same key, of which only one can win.
            let value = 10 + i64::from(self.rng.below(8) == 0);
            writes.push(insert(n as usize % shards, 500 + n, value));
            // Up to two other shards have a row that belongs to it, and that others want as well.
            writes.push(insert((n as usize + 1) % shards, 600 + n, value));
            writes.push(insert(n as usize / 2 % shards, 700 + n, value));
        }
        if self.rng.below(3) == 0 {
            writes.push(self.random_row(1_000 + 10 * self.sent.len() as u64));
        }
        match self.rng.below(8) {
            0 => all_new(writes),
            _ => all_of(writes),
        }
    }

    /// Tells the others that a shard has stopped, and forgets the clients that only it could answer.
    pub(super) fn stop(&mut self, stopped: usize) {
        let stopped = ShardId(stopped as u16);
        self.stopped = Some(stopped);
        for inbox in &mut self.inboxes {
            inbox.push_back(Input::PeerStopped(stopped));
        }
        let coordinators = &self.coordinators;
        self.unanswered
            .retain(|token, _| coordinators[*token] != stopped);
    }
}

/// Transactions that share keys send each other back to the start. That must come to an end.
#[test]
fn contended_keys_do_not_keep_transactions_going_in_circles() {
    let mut forwarded = 0;
    for seed in 0..300 {
        println!("seed {seed}"); // Shown only if the test fails.
        let mut c = Cluster::new(seed, 2 + seed as usize % 6);
        c.goes_anywhere = seed % 2 == 0;
        for _ in 0..100 {
            let transaction = c.contended_transaction();
            c.submit(transaction);
        }
        let mut steps = 0;
        while c.inboxes.iter().any(|i| !i.is_empty()) {
            let shard = c.rng.below(c.shards.len() as u64) as usize;
            c.step(shard, 3).unwrap();
            steps += 1;
            assert!(steps < 20_000, "the shards never finish");
        }
        forwarded += c.forwarded;
        c.drain();
        c.check_settled();
    }
    assert!(forwarded > 100, "{forwarded} went to another shard");
}

/// If everything happens in a regular order, a few of them can send each other back forever, unless
/// they rest.
#[test]
fn a_regular_order_does_not_keep_them_going_in_circles_either() {
    let mut rested = 0;
    for seed in seeds(20_000) {
        let mut c = Cluster::new(seed, 2 + seed as usize % 3);
        c.goes_anywhere = seed % 2 == 0;
        for _ in 0..3 + seed % 4 {
            let transaction = c.contended_transaction();
            c.submit(transaction);
        }
        for _ in 0..c.rng.below(30) {
            let shard = c.rng.below(c.shards.len() as u64) as usize;
            c.step(shard, 3).unwrap();
        }
        let mut steps = 0;
        while let Some(shard) = c.inboxes.iter().position(|i| !i.is_empty()) {
            c.step(shard, 64).unwrap();
            steps += 1;
            assert!(steps < 5_000, "seed {seed}: the shards never finish");
        }
        rested += usize::from(c.shards.iter().any(|s| s.is_resting()));
        c.drain();
        c.check_settled();
    }
    // Guards against a change that quietly stops this from testing anything.
    println!("transactions rested in {rested} runs");
    assert!(rested > 0);
}

/// One shard fails at a random disk operation while the others carry on. No client of theirs may be
/// left waiting, and everything must be whole after a restart.
#[test]
fn a_shard_that_stops_at_any_time_hangs_nobody() {
    let (mut stops, mut posted, mut forwarded) = (0, 0, 0);
    for seed in 0..500 {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 2 + seed as usize % 3;
        let mut c = Cluster::new(seed, shards);
        c.has_jobs = has_jobs(seed);
        c.goes_anywhere = goes_anywhere(seed);
        let failing = c.rng.below(shards as u64) as usize;
        let operations = 1 + c.rng.below(40);
        c.set_shard_fuse(failing, &Countdown::new(Fault::Crash, operations));
        let answered = Arc::new(AtomicUsize::new(0));
        let (mut asked, mut stopped) = (0, false);
        let mut steps = 0;
        loop {
            steps += 1;
            assert!(steps < 20_000, "the shards never finish");
            let live = |i: usize| !(stopped && i == failing);
            let is_done = |i: usize| c.inboxes[i].is_empty() && !c.shards[i].is_resting();
            if steps > 250 && (0..shards).all(|i| !live(i) || is_done(i)) {
                break;
            }
            let shard = c.rng.below(shards as u64) as usize;
            if !live(shard) {
                continue;
            }
            match c.rng.below(6) {
                0 | 1 if steps <= 250 => {
                    let transaction = match c.rng.below(3) {
                        0 => c.random_transaction(),
                        _ => c.contended_transaction(),
                    };
                    let coordinator = c.coordinator(&transaction);
                    if live(coordinator.0 as usize) {
                        c.submit(transaction);
                    }
                }
                2 if steps <= 250 && shard != failing => {
                    let local = c.rng.below(ACCOUNTS_PER_SHARD);
                    let answered = Arc::clone(&answered);
                    asked += 1;
                    c.inboxes[shard].push_back(Input::Read {
                        scope: Scope::Row(balance_key((shard, local))),
                        run: Box::new(move |_, _| {
                            answered.fetch_add(1, Ordering::Relaxed);
                            None
                        }),
                    });
                }
                _ => {
                    let result = if c.inboxes[shard].is_empty() {
                        c.remind(shard)
                    } else {
                        c.step(shard, 4)
                    };
                    if result.is_err() {
                        assert_eq!(shard, failing);
                        stopped = true;
                        c.stop(failing);
                    }
                }
            }
        }
        assert!(c.unanswered.is_empty(), "a client never got its answer");
        forwarded += c.forwarded;
        assert_eq!(answered.load(Ordering::Relaxed), asked, "a read never ran");

        c.set_shard_fuse(failing, &None);
        c.disks[failing].lose_power(&mut c.rng);
        c.directories[failing].lose_power(&mut c.rng);
        c.start().unwrap();
        c.drain();
        c.check_settled();
        stops += usize::from(stopped);
        posted += c.acknowledged.len();
    }
    // Guards against a change that quietly stops this from testing anything.
    println!("{stops} stopped, {posted} rows, {forwarded} went to another shard");
    assert!(stops > 400 && posted > 3_000 && forwarded > 100);
}
