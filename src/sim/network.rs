//! Tests on a network that loses, repeats and reorders messages, with shards that restart one by
//! one while the others carry on.

use super::*;
use crate::log::LogPosition;
use crate::sql::error::code;

/// A client that passes the same money on from wallet to wallet, each of which is a row that it makes
/// and later deletes. It sends each transaction only after the one before was confirmed, so there is
/// never a reason to refuse one.
pub struct Payer {
    /// The wallet that has the money, with the time when it was made. `None` at the start.
    wallet: Option<(RowKey, Time)>,
    next_wallet: RowKey,
    sent: Option<Token>,
    /// Whether the last transaction was sent before, and may have been made then.
    is_repeated: bool,
    /// How many wallets it has thought of, which makes their keys unique.
    wallets: u64,
    pub payments: usize,
}

impl Payer {
    pub fn new() -> Self {
        Self {
            wallet: None,
            next_wallet: row_key(0, 0),
            sent: None,
            is_repeated: false,
            wallets: 0,
            payments: 0,
        }
    }

    fn pay(&mut self, c: &mut Cluster, number: usize) -> Transaction {
        self.wallets += 1;
        let local = ((number as u64) << 40) + self.wallets;
        self.next_wallet = RowKey {
            table: WALLETS,
            ..row_key(c.random_shard(), local)
        };
        let mut writes = vec![Write::ChangeRow {
            key: self.next_wallet.clone(),
            expected: None,
            value: Some(numbers(&[7])),
        }];
        if let Some((key, at)) = &self.wallet {
            let first = c.rng.below(2) as usize;
            let delete = Write::ChangeRow {
                key: key.clone(),
                expected: Some(*at),
                value: None,
            };
            writes.insert(first, delete);
        }
        all_of(writes)
    }

    /// Sends the next transaction, or the same one again if there was no answer.
    pub fn act(&mut self, c: &mut Cluster, number: usize) {
        let mut again = None;
        if let Some(token) = self.sent {
            if c.unanswered.contains_key(&token) {
                return;
            }
            match c.answers.get(&token) {
                Some(Ok(receipt)) => {
                    self.wallet = Some((self.next_wallet.clone(), receipt.posted_at));
                    self.payments += 1;
                }
                None => {
                    self.is_repeated = true;
                    again = Some(token);
                }
                Some(Err(Reject::ShardUnavailable(_))) => again = Some(token),
                // It was made the first time, but nobody knows when. So start over.
                Some(Err(_)) if self.is_repeated => self.wallet = None,
                Some(Err(e)) => panic!("refused, but the client had seen the money arrive: {e}"),
            }
        }
        let transaction = match again {
            Some(token) => c.sent[token].clone(),
            None => {
                self.is_repeated = false;
                self.pay(c, number)
            }
        };
        self.sent = Some(c.sent.len());
        c.submit(transaction);
    }
}

/// What a scan of a shard has found, as of one time.
struct Found {
    at: Time,
    shard: usize,
    table: TableNumber,
    direction: Option<Direction>,
    rows: Vec<Vec<i64>>,
}

/// A client that looks at all shards at one time, again and again.
#[derive(Default)]
pub struct Auditor {
    clocks: Arc<Mutex<Vec<Time>>>,
    /// Whether the clocks have been asked for, and how often it has looked since then.
    asked: Option<usize>,
    /// The latest posting time that a client knew when the clocks were asked for.
    confirmed: Time,
    seen: Arc<Mutex<Vec<Found>>>,
    /// Scans that came when the shard didn't know that time any more.
    pub too_late: Arc<AtomicUsize>,
    /// Where the logs ended, as each shard has said for a backup.
    ends: Arc<Mutex<Vec<(Time, usize, LogPosition)>>>,
}

impl Auditor {
    pub fn act(&mut self, c: &mut Cluster) {
        let shards = c.disks.len();
        let Some(waited) = &mut self.asked else {
            self.clocks = Arc::default();
            self.asked = Some(0);
            self.confirmed = c.acknowledged.values().copied().max().unwrap_or(Time::ZERO);
            for inbox in &mut c.inboxes {
                let clocks = Arc::clone(&self.clocks);
                inbox.push_back(Input::Clock(Box::new(move |at| lock(&clocks).push(at))));
            }
            return;
        };
        *waited += 1;
        let clocks = lock(&self.clocks).clone();
        if clocks.len() < shards {
            if *waited > 10 {
                self.asked = None; // A shard restarted and will never answer.
            }
            return;
        }
        self.asked = None;
        let at = clocks.into_iter().max().unwrap();
        assert!(at >= self.confirmed, "the snapshot misses a row");
        for shard in 0..shards {
            let ends = Arc::clone(&self.ends);
            let tell = Box::new(move |end| lock(&ends).push((at, shard, end)));
            // It must keep the shard from writing at that time by itself, and so must the first scan.
            let mut end = Some(Input::End { at, tell });
            if c.rng.below(2) == 0 {
                c.inboxes[shard].extend(end.take());
            }
            for (table, columns) in [(BALANCES, 4), (ROWS, 3), (ENTRIES, 4)] {
                let directions = [
                    None,
                    Some(Direction::Ascending),
                    Some(Direction::Descending),
                ];
                let direction = directions[c.rng.below(3) as usize];
                let scan = Scan::rows(table, columns, direction, ReadAt::AsOf(at));
                let (seen, too_late) = (Arc::clone(&self.seen), Arc::clone(&self.too_late));
                let is_damaging = c.is_damaging;
                let run = Arc::new(scan).read(move |answer| match answer {
                    Ok(Ok(part)) => lock(&seen).push(Found {
                        at,
                        shard,
                        table,
                        direction,
                        rows: part.into_values().iter().map(|r| int_values(r)).collect(),
                    }),
                    Ok(Err(e)) => {
                        let is_damage = is_damaging && e.code == code::CORRUPT;
                        assert!(is_damage || e.code == code::SERIALIZATION, "{e:?}");
                        too_late.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {} // It waited for a shard that is away.
                });
                c.inboxes[shard].push_back(Input::Read {
                    scope: Scope::Snapshot(at),
                    run,
                });
            }
            c.inboxes[shard].extend(end);
        }
    }

    /// Compares what it saw with what the shards say about the past in the end. Returns how much
    /// that was.
    pub fn check(&self, c: &Cluster) -> usize {
        let seen = lock(&self.seen);
        for found in seen.iter() {
            let (at, state) = (found.at, c.shards[found.shard].state());
            let mut want: Vec<Vec<i64>> = match found.table {
                BALANCES => {
                    let totals = totals_at(state, at);
                    let accounts = (0..ACCOUNTS_PER_SHARD).map(|local| (found.shard, local));
                    let balances = accounts.map(|account| {
                        let total = totals.get(&account).copied().unwrap_or_default();
                        to_numbers(&total.store(account), 4)
                    });
                    balances.collect()
                }
                table => {
                    let mut rows = rows_of(state, table);
                    rows.retain(|_, row| row.posted_at <= at);
                    let columns = if table == ROWS { 3 } else { 4 };
                    let rows = rows.values().map(|row| to_numbers(&row.value, columns));
                    rows.collect()
                }
            };
            if found.direction == Some(Direction::Descending) {
                want.reverse();
            }
            let Found { shard, table, .. } = found;
            assert_eq!(found.rows, want, "table {table} on shard {shard} at {at}");
        }
        let ends = lock(&self.ends);
        for (at, shard, end) in ends.iter() {
            c.check_end(*shard, *at, *end);
        }
        seen.len()
    }
}

impl Cluster {
    /// Loses, repeats or reorders messages that are on their way to a shard.
    pub fn disturb(&mut self, to: usize) {
        let inbox = &mut self.inboxes[to];
        let is_message = |i: &Input<Token>| matches!(i, Input::Peer { .. });
        let messages: Vec<usize> = (0..inbox.len())
            .filter(|i| is_message(&inbox[*i]))
            .collect();
        if messages.is_empty() {
            return;
        }
        let mut pick = || messages[self.rng.below(messages.len() as u64) as usize];
        let (a, b) = (pick(), pick());
        match self.rng.below(3) {
            0 => drop(inbox.remove(a)),
            1 => inbox.swap(a, b),
            _ => {
                let Input::Peer { from, at, message } = &inbox[a] else {
                    unreachable!("only messages were picked")
                };
                let repeat = Input::Peer {
                    from: *from,
                    at: *at,
                    message: message.clone(),
                };
                inbox.push_back(repeat);
            }
        }
    }

    pub fn remind(&mut self, shard: usize) -> Result<(), StorageError> {
        if self.recovered[shard] {
            self.shards[shard].remind(self.now + 5_000 * shard as u64)?;
            let outputs = self.shards[shard].confirm();
            self.deliver(shard, outputs);
            self.shards[shard].maintain()?;
        }
        Ok(())
    }

    /// Stops one shard and opens it again. Its clients get no answers, and some of the messages that
    /// were on their way arrive after the restart.
    pub fn restart(&mut self, shard: usize) {
        self.set_shard_fuse(shard, &None);
        if self.rng.below(3) > 0 {
            self.disks[shard].lose_power(&mut self.rng);
            self.directories[shard].lose_power(&mut self.rng);
        }
        self.shards[shard] = self.open(shard).unwrap();
        self.recovered[shard] = false;
        if self.rng.below(3) == 0 {
            // Somebody has set the clock back.
            let earlier = self.now.get().saturating_sub(self.rng.below(20_000));
            self.now = Time::new(earlier.max(1_000));
        }
        let rng = &mut self.rng;
        self.inboxes[shard].retain(|i| matches!(i, Input::Peer { .. }) && rng.below(2) == 0);
        let coordinators = &self.coordinators;
        self.unanswered
            .retain(|token, _| coordinators[*token].0 as usize != shard);
    }

    /// Lets a shard handle something, but takes that back. That is what happens if the node with the
    /// shard gets cut off, and another one goes on with a copy that doesn't have the last batch.
    /// Returns whether there was a record in it.
    pub fn replace(&mut self, shard: usize) -> bool {
        let len = self.shards[shard].position().offset as usize;
        let told = Arc::new(AtomicBool::new(false));
        let result = match self.recovered[shard] {
            true if self.rng.below(8) == 0 => {
                self.shards[shard].remind(self.now + 5_000 * shard as u64)
            }
            true => {
                let told = told.clone();
                let tell = move || told.store(true, Ordering::Relaxed);
                let question = match self.rng.below(3) {
                    0 => Input::Clock(Box::new(move |_| tell())),
                    1 => Input::End {
                        at: Time::ZERO,
                        tell: Box::new(move |_| tell()),
                    },
                    _ => Input::Read {
                        scope: Scope::Unsettled,
                        run: Box::new(move |_, _| {
                            tell();
                            None
                        }),
                    },
                };
                self.inboxes[shard].push_front(question);
                self.handle(shard, 6, true)
            }
            false => self.shards[shard].recover(),
        };
        // While a shard waits for the confirmation, the store can finish what it has. So if it had
        // got anything of this batch, it would be ahead of the log now, and couldn't be opened.
        while result.is_ok() && self.shards[shard].has_work() {
            if self.shards[shard].work().is_err() {
                break;
            }
        }
        let has_records = result.is_ok() && self.shards[shard].position().offset as usize > len;
        assert!(
            !told.load(Ordering::Relaxed),
            "it answered before the confirmation"
        );
        self.disks[shard].cut(len);
        self.epochs[shard] = self.epochs[shard].next();
        self.restart(shard);
        has_records
    }

    /// Lets everything finish on a network that works again.
    pub fn settle(&mut self) {
        let mut rounds = 0;
        let is_open = |s: &Shard<MemDisk, Token>| s.is_waiting();
        while !self.unanswered.is_empty()
            || self.shards.iter().any(is_open)
            || self.inboxes.iter().any(|i| !i.is_empty())
            || self.recovered.contains(&false)
            || self.shards.iter().any(|s| s.is_reading())
        {
            self.drain();
            for shard in 0..self.shards.len() {
                self.remind(shard).unwrap();
            }
            rounds += 1;
            assert!(rounds < 1_000, "the shards never finish");
        }
        for shard in &self.shards {
            assert_eq!(shard.waiting_reads(), 0, "a read never finishes");
        }
    }
}

#[test]
fn a_bad_network_and_single_restarts_do_no_harm() {
    let (mut restarts, mut payments, mut acknowledged, mut lost) = (0, 0, 0, 0);
    let (mut reads, mut snapshots, mut ends, mut taken_back) = (0, 0, 0, 0);
    for seed in seeds(400) {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 2 + seed as usize % 3;
        let mut c = Cluster::with_memory(seed, shards, 1_000 << (seed % 6));
        c.has_jobs = has_jobs(seed);
        c.goes_anywhere = goes_anywhere(seed);
        // Shards can notice that another one is away, or messages just disappear.
        let notices = seed % 2 == 0;
        // What each shard has been told, by its number and that of the other shard.
        let mut away = BTreeSet::<(usize, usize)>::new();
        let mut payers: Vec<_> = (0..3).map(|_| Payer::new()).collect();
        let mut auditor = Auditor::default();
        for _ in 0..600 {
            let shard = c.rng.below(shards as u64) as usize;
            let other = c.rng.below(shards as u64) as usize;
            match c.rng.below(40) {
                0..4 => {
                    let transaction = match c.rng.below(2) {
                        0 => c.random_transaction(),
                        _ => c.contended_transaction(),
                    };
                    c.submit(transaction);
                }
                4..8 => {
                    let i = c.rng.below(payers.len() as u64) as usize;
                    payers[i].act(&mut c, i);
                }
                8 | 9 => {
                    c.disturb(shard);
                    lost += 1;
                }
                11 if c.rng.below(3) == 0 => {
                    let operations = 1 + c.rng.below(20);
                    c.set_shard_fuse(shard, &Countdown::new(Fault::Crash, operations));
                }
                12 if notices && shard != other => {
                    // The other shard may well be running, and may not notice anything.
                    let other_id = ShardId(other as u16);
                    c.inboxes[shard].push_back(if away.remove(&(shard, other)) {
                        Input::PeerStarted(other_id)
                    } else {
                        away.insert((shard, other));
                        Input::PeerStopped(other_id)
                    });
                }
                14..16 => auditor.act(&mut c),
                16 if c.rng.below(2) == 0 => {
                    taken_back += usize::from(c.replace(shard));
                    restarts += 1;
                    away.retain(|(told, _)| *told != shard);
                }
                13 if !notices => c.submit_read(),
                action => {
                    let result = match action {
                        10 => c.remind(shard),
                        _ => c.step(shard, 5),
                    };
                    if result.is_err() {
                        c.restart(shard);
                        away.retain(|(told, _)| *told != shard);
                        restarts += 1;
                    }
                }
            }
        }
        for shard in 0..shards {
            // Those that restarted have forgotten it.
            c.set_shard_fuse(shard, &None);
        }
        for (shard, other) in away {
            c.inboxes[shard].push_back(Input::PeerStarted(ShardId(other as u16)));
        }
        c.settle();
        c.check_settled();
        snapshots += auditor.check(&c);
        ends += lock(&auditor.ends).len();
        c.check_cuts();
        payments += payers.iter().map(|p| p.payments).sum::<usize>();
        acknowledged += c.acknowledged.len();
        reads += c.reads.load(Ordering::Relaxed);
    }
    println!("{restarts} restarts, {lost} disturbances, {payments} payments passed on");
    println!("{taken_back} batches taken back");
    println!("{acknowledged} rows, {reads} reads, {snapshots} scans of a shard");
    // Guards against a change that quietly stops this from testing anything.
    assert!(restarts > 1_000 && lost > 10_000 && payments > 2_000 && taken_back > 500);
    assert!(acknowledged > 10_000 && reads > 1_000 && snapshots > 15_000 && ends > 5_000);
}

/// Most of what a scan reads can be too new for it.
#[test]
fn a_scan_also_pauses_between_rows_that_do_not_count() {
    const COUNT: u64 = 50;
    let mut c = Cluster::new(1, 1);
    c.submit(all_of([insert(0, 0, 1)]));
    c.drain();
    let at = c.acknowledged[&row_key(0, 0)];
    for local in 1..COUNT {
        c.submit(all_of([insert(0, local, 1)]));
    }
    c.drain();
    let mut scan = Running::new(Arc::new(Scan::rows(ROWS, 3, None, ReadAt::AsOf(at))));
    let mut pauses = 0;
    let part = loop {
        match scan.run(c.shards[0].state(), &Pace::rows(1)) {
            Some(part) => break part.unwrap(),
            None => pauses += 1,
        }
    };
    assert_eq!(part.into_values().len(), 1);
    assert_eq!(pauses, COUNT);
}

/// A client can hear that a row was written before the row's shard does.
#[test]
fn a_row_that_a_client_has_seen_can_be_changed() {
    // The shard that decides on the first transaction, and the one that decides on the second. The
    // clocks of shards with a higher number are ahead.
    for (first, second) in [(0, 1), (0, 2), (2, 1), (2, 0)] {
        for is_new in [false, true] {
            let mut c = Cluster::new(1, 3);
            let key = match is_new {
                true => row_key(1, 70),
                false => balance_key((1, 0)),
            };
            let expected = (!is_new).then(|| lock(&c.known)[&(1, 0)].0);
            let change = |expected| Write::ChangeRow {
                key: key.clone(),
                expected,
                value: Some(numbers(&[1, 0, 0, 0])),
            };
            c.submit(all_of([insert(first, 9, 1), change(expected)]));
            for shard in [first, 1, first] {
                c.step(shard, 1).unwrap();
            }
            let seen = c.answers[&0].as_ref().unwrap().posted_at;
            let outcome = c.inboxes[1].pop_front().unwrap();

            c.submit(all_of([insert(second, 10, 1), change(Some(seen))]));
            for _ in 0..5 {
                for shard in 0..3 {
                    if !c.inboxes[shard].is_empty() {
                        c.step(shard, 1).unwrap();
                    }
                }
            }
            assert!(!c.answers.contains_key(&1), "it can't know yet");
            c.inboxes[1].push_back(outcome);
            c.settle();
            assert!(c.answers[&1].is_ok(), "{:?}", c.answers[&1]);
        }
    }
}

/// Everybody who waits for a row is told at once when it changes, and all but one are refused.
#[test]
fn many_changes_of_one_row_take_little_time() {
    const COUNT: u64 = 1_000;
    let account = (1, 1);
    for decides_at in [0, 1] {
        let mut c = Cluster::new(1, 3);
        let (at, balance) = lock(&c.known)[&account];
        let change = |shard, local| {
            all_of([
                insert(shard, local, 1),
                Write::ChangeRow {
                    key: balance_key(account),
                    expected: Some(at),
                    value: Some(balance.store(account)),
                },
            ])
        };
        c.submit(change(2, 1));
        c.step(2, 1).unwrap();
        c.step(1, 1).unwrap(); // Shard 1 holds the row now.
        for n in 0..COUNT {
            c.submit(change(decides_at, 100 + n));
        }
        let start = std::time::Instant::now();
        c.drain();
        assert!(start.elapsed().as_secs() < 10, "{:?}", start.elapsed());
        c.check_settled();
        assert_eq!(c.rejected as u64, COUNT);
        assert!(c.answers[&0].is_ok());
    }
}

/// Nothing may be posted at a time that a read has already looked at, even if the machine's clock is
/// set back while the shard is down.
#[test]
fn a_restart_with_an_earlier_clock_does_not_change_the_past() {
    // Without a store, and with one that has everything in the log.
    for memory in [1 << 20, 1] {
        let mut c = Cluster::with_memory(1, 1, memory);
        c.submit(all_of([insert(0, 1, 10)]));
        c.drain();
        // The second read is under the ceiling of the first, so it makes no record itself.
        let mut at = c.acknowledged[&row_key(0, 1)];
        for _ in 0..2 {
            at = at + 1_000_000;
            c.inboxes[0].push_back(Input::Read {
                scope: Scope::Snapshot(at),
                run: Box::new(|_, _| None),
            });
            c.drain();
        }
        c.restart(0);
        c.now = Time::new(1);
        c.submit(all_of([insert(0, 2, 10)]));
        c.drain();
        assert!(c.acknowledged[&row_key(0, 2)] > at);
    }
}

/// The same, but the clock is set back by hours while the shard runs, and the read comes after that.
#[test]
fn a_clock_that_was_set_back_before_a_read_does_not_change_the_past() {
    let hour = 3_600 * 1_000_000_000;
    let mut c = Cluster::new(1, 1);
    c.submit(all_of([insert(0, 1, 10)]));
    c.drain();
    // Nothing is written at this time, so the log doesn't show that the clock was here.
    c.now = Time::new(9 * hour);
    c.step(0, 5).unwrap();
    c.now = Time::new(hour);
    let at = 8 * hour;
    c.inboxes[0].push_back(Input::Read {
        scope: Scope::Snapshot(Time::new(at)),
        run: Box::new(|_, _| None),
    });
    c.drain();
    c.restart(0);
    c.now = Time::new(hour);
    c.submit(all_of([insert(0, 2, 10)]));
    c.drain();
    assert!(c.acknowledged[&row_key(0, 2)] > Time::new(at));
}
