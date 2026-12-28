//! Tests on a network that loses, repeats and reorders messages, with shards that restart one by
//! one while the others carry on.

use super::*;

/// A client that passes the same money on from account to account. It sends each transaction only
/// after the one before was confirmed, so the ledger never has a reason to refuse one.
struct Payer {
    /// Has exactly [`Payer::AMOUNT`], and nobody else uses it. `None` at the start.
    wallet: Option<AccountId>,
    /// Transactions still to be sent for the current payment, the next one last.
    planned: Vec<Transaction>,
    next_wallet: AccountId,
    sent: Option<Token>,
    /// How often it has made a plan, which makes its ids unique.
    plans: u128,
    payments: usize,
}

impl Payer {
    const AMOUNT: u128 = 7;

    fn new() -> Self {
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
    fn act(&mut self, c: &mut Cluster, number: usize) {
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

impl Cluster {
    /// Loses, repeats or reorders messages that are on their way to a shard.
    fn disturb(&mut self, to: usize) {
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

    pub fn remind(&mut self, shard: usize) {
        if self.recovered[shard] {
            let outputs = self.shards[shard].remind();
            self.deliver(shard, outputs);
        }
    }

    /// Stops one shard and opens it again. Its clients get no answers, and some of the messages that
    /// were on their way arrive after the restart.
    pub fn restart(&mut self, shard: usize) {
        self.set_shard_fuse(shard, &None);
        if self.rng.below(3) > 0 {
            self.disks[shard].lose_power(&mut self.rng);
            self.directories[shard].lose_power(&mut self.rng);
        }
        self.shards[shard] = Shard::open(
            self.disks[shard].clone(),
            Box::new(self.directories[shard].clone()),
            &self.identity(shard),
            self.memory,
        )
        .unwrap();
        self.recovered[shard] = false;
        let rng = &mut self.rng;
        self.inboxes[shard].retain(|i| matches!(i, Input::Peer { .. }) && rng.below(2) == 0);
        let shard_count = self.disks.len() as u16;
        self.unanswered
            .retain(|_, t| t.coordinator(shard_count).0 as usize != shard);
    }

    /// Lets everything finish on a network that works again.
    pub fn settle(&mut self) {
        let mut rounds = 0;
        let is_open = |s: &Shard<MemDisk, Token>| s.is_waiting();
        while !self.unanswered.is_empty()
            || self.shards.iter().any(is_open)
            || self.inboxes.iter().any(|i| !i.is_empty())
            || self.recovered.contains(&false)
        {
            self.drain();
            for shard in 0..self.shards.len() {
                self.remind(shard);
            }
            rounds += 1;
            assert!(rounds < 1_000, "the shards never finish");
        }
    }
}

#[test]
fn a_bad_network_and_single_restarts_do_no_harm() {
    let (mut restarts, mut payments, mut acknowledged, mut lost, mut reads) = (0, 0, 0, 0, 0);
    for seed in seeds(400) {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 2 + seed as usize % 3;
        let mut c = Cluster::with_memory(seed, shards, 1_000 << (seed % 6));
        // Shards can notice that another one is away, or messages just disappear.
        let notices = seed % 2 == 0;
        // What each shard has been told, by its number and that of the other shard.
        let mut away = BTreeSet::<(usize, usize)>::new();
        let mut payers: Vec<_> = (0..3).map(|_| Payer::new()).collect();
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
                8..10 => {
                    c.disturb(shard);
                    lost += 1;
                }
                10 => c.remind(shard),
                11 if c.rng.below(3) == 0 => {
                    let operations = 1 + c.rng.below(20);
                    c.set_shard_fuse(shard, &Some(Arc::new(AtomicU64::new(operations))));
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
                13 if !notices => c.submit_read(),
                _ => {
                    if c.step(shard, 5).is_err() {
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
        payments += payers.iter().map(|p| p.payments).sum::<usize>();
        acknowledged += c.acknowledged.len();
        reads += c.reads.load(Ordering::Relaxed);
    }
    println!("{restarts} restarts, {lost} disturbances, {payments} payments passed on");
    println!("{acknowledged} transfers, {reads} reads");
    // Guards against a change that quietly stops this from testing anything.
    assert!(restarts > 1_000 && lost > 10_000 && payments > 2_000);
    assert!(acknowledged > 10_000 && reads > 1_000);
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
