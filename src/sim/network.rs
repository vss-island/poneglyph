//! Tests on a network that loses, repeats and reorders messages, with shards that restart one by
//! one while the others carry on.

use super::*;
use crate::log::LogPosition;

/// A client that passes the same money on from account to account. It sends each transaction only
/// after the one before was confirmed, so the ledger never has a reason to refuse one.
pub struct Payer {
    /// Has exactly [`Payer::AMOUNT`], and nobody else uses it. `None` at the start.
    wallet: Option<AccountId>,
    /// Transactions still to be sent for the current payment, the next one last.
    planned: Vec<Transaction>,
    next_wallet: AccountId,
    sent: Option<Token>,
    /// How often it has made a plan, which makes its ids unique.
    plans: u128,
    pub payments: usize,
}

impl Payer {
    const AMOUNT: u128 = 7;

    pub fn new() -> Self {
        Self {
            wallet: None,
            planned: Vec::new(),
            next_wallet: AccountId(0),
            sent: None,
            plans: 0,
            payments: 0,
        }
    }

    fn plan(&mut self, c: &mut Cluster, number: usize) {
        let shards = c.disks.len() as u64;
        // Far away from the ids of the other transactions.
        self.plans += 1;
        let unique = (1 << 60) + ((number as u128) << 40) + self.plans;
        self.next_wallet = account(c.rng.below(shards) as usize, unique);
        let mut open = Transaction::new();
        open.open_account(Account {
            id: self.next_wallet,
            ledger: LedgerCode(1),
            limit: BalanceLimit::DebitsWithinCredits,
        });
        let mut pay = one(Transfer {
            id: transfer_id(c.rng.below(shards) as usize, unique),
            debit: self.wallet.unwrap_or(account(0, 0)),
            credit: self.next_wallet,
            amount: Self::AMOUNT,
        });
        self.planned = if c.rng.below(2) == 0 {
            vec![pay, open]
        } else {
            open.writes.append(&mut pay.writes);
            vec![open]
        };
    }

    /// Sends the next transaction, or the same one again if there was no answer.
    pub fn act(&mut self, c: &mut Cluster, number: usize) {
        if let Some(token) = self.sent {
            if c.unanswered.contains_key(&token) {
                return;
            }
            match c.answers.get(&token) {
                Some(Ok(_)) => {
                    self.planned.pop();
                    if self.planned.is_empty() {
                        self.wallet = Some(self.next_wallet);
                        self.payments += 1;
                    }
                }
                None | Some(Err(Reject::ShardUnavailable(_))) => {}
                // Another client was faster and used the id for something else. Yet another one may
                // send this payment again, which holds the money for a while. So start over with a
                // new wallet.
                Some(Err(Reject::TransferConflict(_))) => {
                    self.planned.clear();
                    self.wallet = None;
                }
                Some(Err(e)) => panic!("refused, but the client had seen the money arrive: {e}"),
            }
        }
        if self.planned.is_empty() {
            self.plan(c, number);
        }
        self.sent = Some(c.sent.len());
        c.submit(self.planned.last().unwrap().clone());
    }
}

/// What a scan of a shard has found, as of one time.
enum Found {
    Accounts(BTreeMap<AccountId, Totals>),
    /// Those whose id belongs to the shard, by id.
    Transfers(Vec<TransferId>),
    /// The transfers that an account has paid or received, in the order of the scan.
    History {
        account: AccountId,
        is_debit: bool,
        descending: bool,
        transfers: Vec<TransferId>,
    },
}

fn uuid(value: &Value) -> u128 {
    match value {
        Value::Uuid(id) => id.as_u128(),
        other => panic!("{other:?} is not an id"),
    }
}

fn number(value: &Value) -> u128 {
    match value {
        Value::Numeric(n) => n.to_string().parse().unwrap(),
        other => panic!("{other:?} is not a number"),
    }
}

/// A client that looks at all shards at one time, again and again.
#[derive(Default)]
pub struct Auditor {
    clocks: Arc<Mutex<Vec<u64>>>,
    /// Whether the clocks have been asked for, and how often it has looked since then.
    asked: Option<usize>,
    /// The latest posting time that a client knew when the clocks were asked for.
    confirmed: u64,
    seen: Arc<Mutex<Vec<(u64, usize, Found)>>>,
    /// Where the logs ended, as each shard has said for a backup.
    ends: Arc<Mutex<Vec<(u64, usize, LogPosition)>>>,
}

impl Auditor {
    pub fn act(&mut self, c: &mut Cluster) {
        let shards = c.disks.len();
        let Some(waited) = &mut self.asked else {
            self.clocks = Arc::default();
            self.asked = Some(0);
            self.confirmed = c
                .acknowledged
                .values()
                .map(|(_, at)| *at)
                .max()
                .unwrap_or(0);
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
        assert!(at >= self.confirmed, "the snapshot misses a transfer");
        for shard in 0..shards {
            let account = account(shard, c.rng.below(ACCOUNTS_PER_SHARD as u64).into());
            let (is_debit, descending) = (c.rng.below(2) == 0, c.rng.below(2) == 0);
            let ids = |rows: Vec<Vec<Value>>| -> Vec<TransferId> {
                rows.iter().map(|row| TransferId(uuid(&row[0]))).collect()
            };
            let ends = Arc::clone(&self.ends);
            let tell = Box::new(move |end| lock(&ends).push((at, shard, end)));
            // It must keep the shard from writing at that time by itself, and so must the first scan.
            let mut end = Some(Input::End { at, tell });
            if c.rng.below(2) == 0 {
                c.inboxes[shard].extend(end.take());
            }
            self.scan(c, at, shard, Scan::accounts(at), |rows| {
                let totals = rows.iter().map(|row| {
                    let totals = Totals {
                        debits_posted: number(&row[4]),
                        credits_posted: number(&row[5]),
                    };
                    (AccountId(uuid(&row[0])), totals)
                });
                let count = rows.len();
                let found: BTreeMap<_, _> = totals.collect();
                assert_eq!(found.len(), count, "it found an account twice");
                Found::Accounts(found)
            });
            self.scan(c, at, shard, Scan::transfers(at), move |rows| {
                Found::Transfers(ids(rows))
            });
            let history = Scan::history(account, is_debit, descending, at);
            self.scan(c, at, shard, history, move |rows| Found::History {
                account,
                is_debit,
                descending,
                transfers: ids(rows),
            });
            c.inboxes[shard].extend(end);
        }
    }

    fn scan(
        &self,
        c: &mut Cluster,
        at: u64,
        shard: usize,
        scan: Scan,
        to_found: impl FnOnce(Vec<Vec<Value>>) -> Found + Send + 'static,
    ) {
        let seen = Arc::clone(&self.seen);
        let run = read_scan(Running::new(Arc::new(scan)), move |answer| match answer {
            Ok(Answer::Scan(part)) => {
                let found = to_found(part.unwrap().into_values());
                lock(&seen).push((at, shard, found));
            }
            Ok(other) => panic!("{other:?} is no answer to a scan"),
            Err(_) => {} // It waited for a shard that is away.
        });
        c.inboxes[shard].push_back(Input::Read {
            scope: Scope::Snapshot(at),
            run,
        });
    }

    /// Compares what it saw with what the shards say about the past in the end. Returns how much
    /// that was.
    pub fn check(&self, c: &Cluster) -> usize {
        let seen = lock(&self.seen);
        for (at, shard, found) in seen.iter() {
            let state = c.shards[*shard].state();
            match found {
                Found::Accounts(accounts) => {
                    let opened = state.accounts().filter(|a| a.opened_at <= *at);
                    let want = opened.map(|a| {
                        let id = a.account.id;
                        (id, state.totals_at(id, *at).unwrap().unwrap())
                    });
                    assert_eq!(*accounts, want.collect(), "shard {shard} at {at}");
                }
                Found::Transfers(transfers) => {
                    let want = state.transfers(None).unwrap().map(Result::unwrap);
                    let want = want.filter(|t| state.is_own(t));
                    let want = want.filter(|t| t.posted_at <= *at).map(|t| t.transfer.id);
                    let want: Vec<_> = want.collect();
                    assert_eq!(*transfers, want, "transfers up to {at} on shard {shard}");
                }
                Found::History {
                    account,
                    is_debit,
                    descending,
                    transfers,
                } => {
                    let direction = match descending {
                        true => Direction::Descending,
                        false => Direction::Ascending,
                    };
                    let want = state.history(*account, 0, *at, direction);
                    let want = want.map(|entry| entry.unwrap().transfer.transfer);
                    let want = want.filter(|t| *is_debit == (t.debit == *account));
                    let want: Vec<_> = want.map(|t| t.id).collect();
                    assert_eq!(*transfers, want, "{account:?} up to {at}");
                }
            }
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
            self.now = self.now.saturating_sub(self.rng.below(20_000)).max(1_000);
        }
        let rng = &mut self.rng;
        self.inboxes[shard].retain(|i| matches!(i, Input::Peer { .. }) && rng.below(2) == 0);
        let shard_count = self.disks.len() as u16;
        self.unanswered
            .retain(|_, t| t.coordinator(shard_count).0 as usize != shard);
    }

    /// Lets a shard handle something, but takes that back. That is what happens if the node with the
    /// shard gets cut off, and another one goes on with a copy that doesn't have the last batch.
    /// Returns whether there was a record in it.
    pub fn replace(&mut self, shard: usize) -> bool {
        let len = self.disks[shard].bytes().len();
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
                        at: 0,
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
                self.handle(shard, 6)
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
        let has_records = result.is_ok() && self.disks[shard].bytes().len() > len;
        assert!(
            !told.load(Ordering::Relaxed),
            "it answered before the confirmation"
        );
        self.disks[shard].cut(len);
        self.epochs[shard] += 1;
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
    println!("{acknowledged} transfers, {reads} reads, {snapshots} scans of a shard");
    // Guards against a change that quietly stops this from testing anything.
    assert!(restarts > 1_000 && lost > 10_000 && payments > 2_000 && taken_back > 500);
    assert!(acknowledged > 10_000 && reads > 1_000 && snapshots > 15_000 && ends > 5_000);
}

/// A shard can have many transfers whose ids belong to others, such as those to a bank.
#[test]
fn a_scan_also_pauses_between_transfers_that_do_not_count() {
    const COUNT: u128 = 50;
    let mut c = Cluster::new(1, 2);
    for local in 0..COUNT {
        c.submit(one(Transfer {
            id: transfer_id(0, 100 + local),
            debit: account(0, 0),
            credit: account(1, 0),
            amount: 1,
        }));
    }
    c.drain();
    for (shard, want) in [(0, COUNT as usize), (1, 0)] {
        let state = c.shards[shard].state();
        let mut scan = Running::new(Arc::new(Scan::transfers(u64::MAX - 1)));
        let mut pauses = 0;
        let part = loop {
            match scan.run(state, &Pace::rows(1)) {
                Some(part) => break part.unwrap(),
                None => pauses += 1,
            }
        };
        assert_eq!(part.into_values().len(), want);
        assert_eq!(pauses, COUNT, "on shard {shard}");
    }
}

/// A client can hear that money has arrived before the account's shard does.
#[test]
fn money_that_a_client_has_seen_arrive_can_be_spent() {
    // The shard that decides on the deposit, and the one that decides on the payment. The clocks of
    // shards with a higher number are ahead.
    for (deposit_at, payment_at) in [(0, 1), (0, 2), (2, 1), (2, 0)] {
        for account_is_new in [false, true] {
            let mut c = Cluster::new(1, 3);
            let wallet = account(1, if account_is_new { 70 } else { 1 });
            let mut deposit = Transaction::new();
            let transfer = Transfer {
                id: transfer_id(deposit_at, 9),
                debit: account(deposit_at, 0),
                credit: wallet,
                amount: 10,
            };
            deposit.transfer(transfer);
            if account_is_new {
                let open = Write::OpenAccount(Account {
                    id: wallet,
                    ledger: LedgerCode(1),
                    limit: BalanceLimit::DebitsWithinCredits,
                });
                deposit.writes.push(open);
                // An account has to be opened before it is used, and the first write decides who
                // coordinates.
                let first = one(Transfer {
                    id: transfer_id(deposit_at, 8),
                    debit: account(deposit_at, 0),
                    credit: account(deposit_at, 1),
                    amount: 1,
                });
                deposit.writes.rotate_right(1);
                deposit.writes.splice(0..0, first.writes);
            }
            c.submit(deposit);
            for shard in [deposit_at, 1, deposit_at] {
                c.step(shard, 1).unwrap();
            }
            assert!(c.answers[&0].is_ok());
            let outcome = c.inboxes[1].pop_front().unwrap();

            c.submit(one(Transfer {
                id: transfer_id(payment_at, 10),
                debit: wallet,
                credit: account(payment_at, 0),
                amount: 10,
            }));
            for _ in 0..5 {
                for shard in 0..3 {
                    if !c.inboxes[shard].is_empty() {
                        c.step(shard, 1).unwrap();
                    }
                }
            }
            assert!(!c.answers.contains_key(&1), "it can't know yet");
            c.inboxes[1].push_back(outcome);
            c.drain();
            c.check_settled();
            assert!(c.answers[&1].is_ok(), "{:?}", c.answers[&1]);
        }
    }
}

/// A question about a payment that can't be made has to be answered, however busy the account is.
#[test]
fn a_real_refusal_does_not_wait_forever() {
    for payment_at in [0, 1] {
        let mut c = Cluster::new(1, 3);
        let mut payment = None;
        for round in 0.. {
            assert!(round < 50, "new deposits keep the payment waiting");
            c.submit(one(Transfer {
                id: transfer_id(2, 100 + round),
                debit: account(2, 0),
                credit: account(1, 1),
                amount: 1,
            }));
            if round == 5 {
                payment = Some(c.sent.len());
                c.submit(one(Transfer {
                    id: transfer_id(payment_at, 10),
                    debit: account(1, 1),
                    credit: account(payment_at, 0),
                    amount: 1_000_000,
                }));
            }
            // Shard 2 can't keep up, so there is always a deposit that it hasn't decided. Its clock
            // is the furthest ahead.
            for shard in [1, 2, 0] {
                if !c.inboxes[shard].is_empty() {
                    c.step(shard, 1).unwrap();
                }
            }
            if let Some(answer) = payment.and_then(|token| c.answers.get(&token)) {
                assert_eq!(*answer, Err(Reject::LimitExceeded(account(1, 1))));
                break;
            }
        }
        c.drain();
        c.check_settled();
    }
}

/// The coordinator compares the ledgers of the two accounts, which it only knows from the votes.
#[test]
fn a_repeated_vote_says_as_much_as_the_first() {
    for account_is_new in [false, true] {
        let mut c = Cluster::new(1, 2);
        let id = account(1, 70);
        let open = Write::OpenAccount(Account {
            id,
            ledger: LedgerCode(2),
            limit: BalanceLimit::None,
        });
        let mut transaction = Transaction::new();
        transaction.writes.push(open);
        if !account_is_new {
            c.submit(transaction);
            c.drain();
            transaction = Transaction::new();
        }
        transaction.transfer(Transfer {
            id: transfer_id(0, 9),
            debit: account(0, 0),
            credit: id,
            amount: 10,
        });
        // Shard 0 coordinates, because its account is in the first write.
        transaction.writes.insert(
            0,
            Write::Transfer(Transfer {
                id: transfer_id(0, 8),
                debit: account(0, 0),
                credit: account(0, 1),
                amount: 1,
            }),
        );
        let token = c.sent.len();
        c.submit(transaction);
        c.step(0, 1).unwrap();
        c.step(1, 1).unwrap();
        c.inboxes[0].clear(); // The vote is lost.
        assert_eq!(c.shards[1].state().summary().pending_holds, 1);
        c.settle();
        c.check_settled();
        assert_eq!(c.answers[&token], Err(Reject::LedgerMismatch));
    }
}

/// Checking every payment again after each deposit would take minutes here.
#[test]
fn many_refusals_on_a_busy_account_take_little_time() {
    const COUNT: u128 = 1_000;
    for payment_at in [0, 1] {
        let mut c = Cluster::new(1, 3);
        for n in 0..COUNT {
            c.submit(one(Transfer {
                id: transfer_id(2, 100 + n),
                debit: account(2, 0),
                credit: account(1, 1),
                amount: 1,
            }));
        }
        // Shard 1 holds all deposits and doesn't know yet whether they were made.
        for shard in [2, 1] {
            while !c.inboxes[shard].is_empty() {
                c.step(shard, 100).unwrap();
            }
        }
        let first = c.sent.len();
        for n in 0..COUNT {
            c.submit(one(Transfer {
                id: transfer_id(payment_at, 10_000 + n),
                debit: account(1, 1),
                credit: account(payment_at, 0),
                amount: 1_000_000,
            }));
        }
        let start = std::time::Instant::now();
        c.drain();
        assert!(start.elapsed().as_secs() < 10, "{:?}", start.elapsed());
        c.check_settled();
        for token in first..c.sent.len() {
            let refused = Err(Reject::LimitExceeded(account(1, 1)));
            assert_eq!(c.answers[&token], refused);
        }
    }
}

/// Nothing may be posted at a time that a read has already looked at, even if the machine's clock is
/// set back while the shard is down.
#[test]
fn a_restart_with_an_earlier_clock_does_not_change_the_past() {
    // Without a store, and with one that has everything in the log.
    for memory in [1 << 20, 1] {
        for scope in [
            |_, at| Scope::Snapshot(at),
            Scope::Past,
            Scope::AccountSnapshot,
        ] {
            let mut c = Cluster::with_memory(1, 1, memory);
            let transfer = |n| Transfer {
                id: transfer_id(0, n),
                debit: account(0, 0),
                credit: account(0, 1),
                amount: 10,
            };
            let id = transfer(0).credit;
            c.submit(one(transfer(1)));
            c.drain();
            // The second read is under the ceiling of the first, so it makes no record itself.
            let mut at = c.acknowledged[&transfer(1).id].1;
            for _ in 0..2 {
                at += 1_000_000;
                c.inboxes[0].push_back(Input::Read {
                    scope: scope(id, at),
                    run: Box::new(|_, _| None),
                });
                c.drain();
            }
            c.restart(0);
            c.now = 1;
            c.submit(one(transfer(2)));
            c.drain();
            assert!(c.acknowledged[&transfer(2).id].1 > at);
        }
    }
}

/// The same, but the clock is set back by hours while the shard runs, and the read comes after that.
#[test]
fn a_clock_that_was_set_back_before_a_read_does_not_change_the_past() {
    let hour = 3_600 * 1_000_000_000;
    let mut c = Cluster::new(1, 1);
    let transfer = |n| Transfer {
        id: transfer_id(0, n),
        debit: account(0, 0),
        credit: account(0, 1),
        amount: 10,
    };
    c.submit(one(transfer(1)));
    c.drain();
    // Nothing is written at this time, so the log doesn't show that the clock was here.
    c.now = 9 * hour;
    c.step(0, 5).unwrap();
    c.now = hour;
    let at = 8 * hour;
    c.inboxes[0].push_back(Input::Read {
        scope: Scope::Past(account(0, 1), at),
        run: Box::new(|_, _| None),
    });
    c.drain();
    c.restart(0);
    c.now = hour;
    c.submit(one(transfer(2)));
    c.drain();
    assert!(c.acknowledged[&transfer(2).id].1 > at);
}
