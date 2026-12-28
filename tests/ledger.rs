//! The public API on real files.

use std::fs;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use poneglyph::*;

const EUR: LedgerCode = LedgerCode(978);
const USD: LedgerCode = LedgerCode(840);

fn id(shard: u16, local: u128) -> AccountId {
    AccountId(local << 16).on_shard(ShardId(shard))
}

fn open_account(ledger: &Ledger, id: AccountId, code: LedgerCode, limit: BalanceLimit) {
    ledger
        .open_account(Account {
            id,
            ledger: code,
            limit,
        })
        .unwrap();
}

fn transfer(n: u128, debit: AccountId, credit: AccountId, amount: u128) -> Transfer {
    Transfer {
        id: TransferId(n),
        debit,
        credit,
        amount,
    }
}

/// Waits for cross-shard credits, then checks that debits equal credits in every ledger code.
fn check_balanced(ledger: &Ledger) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let all: Vec<_> = (0..ledger.shard_count())
            .map(|s| ledger.summary(ShardId(s)).unwrap())
            .collect();
        if all.iter().any(|s| s.pending_holds > 0) {
            assert!(Instant::now() < deadline, "holds never finished: {all:?}");
            thread::sleep(Duration::from_millis(1));
            continue;
        }
        for code in [EUR, USD] {
            let totals = all.iter().filter_map(|s| s.totals.get(&code));
            let (debits, credits) = totals.fold((0, 0), |(d, c), t| {
                (d + t.debits_posted, c + t.credits_posted)
            });
            assert_eq!(debits, credits);
        }
        return;
    }
}

fn rejected<T>(result: Result<T, Error>) -> Reject {
    match result {
        Err(Error::Rejected(reject)) => reject,
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("expected a rejection"),
    }
}

#[test]
fn transfers_survive_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Ledger::create(dir.path(), 4).unwrap();
    open_account(&ledger, id(0, 1), EUR, BalanceLimit::None);
    open_account(&ledger, id(0, 2), EUR, BalanceLimit::None);
    open_account(&ledger, id(3, 1), EUR, BalanceLimit::None);
    let local = transfer(1, id(0, 1), id(0, 2), 30);
    let cross = transfer(2, id(0, 1), id(3, 1), 12);
    let first = ledger.transfer(local).unwrap();
    let second = ledger.transfer(cross).unwrap();
    assert!(!first.duplicate && !second.duplicate);
    assert!(second.posted_at > first.posted_at);
    drop(ledger); // Possibly before shard 3 has posted its credit.

    // Opening finishes that, so there is nothing to wait for.
    let ledger = Ledger::open(dir.path()).unwrap();
    assert_eq!(
        ledger.account(id(3, 1)).unwrap().unwrap().credits_posted,
        12
    );
    for (transfer, receipt) in [(local, first), (cross, second)] {
        let again = ledger.transfer(transfer).unwrap();
        assert!(again.duplicate);
        assert_eq!(again.posted_at, receipt.posted_at);
    }
    check_balanced(&ledger);
    assert_eq!(ledger.account(id(0, 1)).unwrap().unwrap().debits_posted, 42);
    assert_eq!(
        ledger.account(id(3, 1)).unwrap().unwrap().credits_posted,
        12
    );
    assert_eq!(
        ledger.posted_transfer(cross.id).unwrap(),
        Some(PostedTransfer {
            transfer: cross,
            posted_at: second.posted_at
        })
    );
}

/// Every rule gives the same answer whether the other account is on this shard or another one.
#[test]
fn invalid_transfers_are_rejected_without_effect() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Ledger::create(dir.path(), 2).unwrap();
    let from = id(0, 1);
    open_account(&ledger, from, EUR, BalanceLimit::DebitsWithinCredits);
    open_account(&ledger, id(0, 9), EUR, BalanceLimit::None);
    ledger.transfer(transfer(1, id(0, 9), from, 100)).unwrap();

    for shard in [0, 1] {
        let to = |local| id(shard, local);
        open_account(&ledger, to(2), EUR, BalanceLimit::None);
        open_account(&ledger, to(3), USD, BalanceLimit::None);
        open_account(&ledger, to(4), EUR, BalanceLimit::CreditsWithinDebits);
        let mut n = 100 * u128::from(shard) + 100;
        let mut try_transfer = |debit, credit, amount| {
            n += 1;
            rejected(ledger.transfer(transfer(n, debit, credit, amount)))
        };
        assert_eq!(try_transfer(from, to(2), 0), Reject::ZeroAmount);
        assert_eq!(try_transfer(from, from, 1), Reject::SameAccount);
        assert_eq!(try_transfer(from, to(2), 101), Reject::LimitExceeded(from));
        assert_eq!(try_transfer(from, to(3), 1), Reject::LedgerMismatch);
        assert_eq!(try_transfer(from, to(4), 1), Reject::LimitExceeded(to(4)));
        assert_eq!(try_transfer(from, to(5), 1), Reject::AccountNotFound(to(5)));
        assert_eq!(try_transfer(to(5), from, 1), Reject::AccountNotFound(to(5)));
        let whole = id(0, 9);
        assert_eq!(
            try_transfer(whole, to(2), u128::MAX),
            Reject::BalanceOverflow(whole)
        );
    }
    assert_eq!(
        rejected(ledger.summary(ShardId(7))),
        Reject::UnknownShard(ShardId(7))
    );

    let a = ledger.account(from).unwrap().unwrap();
    assert_eq!((a.debits_posted, a.debits_pending), (0, 0));

    // A rejected transfer can be sent again with the same id once it is possible.
    let late = transfer(500, from, id(1, 2), 150);
    assert_eq!(rejected(ledger.transfer(late)), Reject::LimitExceeded(from));
    ledger.transfer(transfer(501, id(0, 9), from, 50)).unwrap();
    assert!(!ledger.transfer(late).unwrap().duplicate);
    check_balanced(&ledger);
}

#[test]
fn an_id_belongs_to_one_transfer_and_one_account() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Ledger::create(dir.path(), 3).unwrap();
    let (a, b) = (id(0, 1), id(1, 1));
    open_account(&ledger, a, EUR, BalanceLimit::None);
    open_account(&ledger, a, EUR, BalanceLimit::None); // The same again is fine.
    open_account(&ledger, b, EUR, BalanceLimit::None);
    let changed = ledger.open_account(Account {
        id: a,
        ledger: USD,
        limit: BalanceLimit::None,
    });
    assert_eq!(rejected(changed), Reject::AccountConflict(a));

    // Shard 2 has nothing to do with the first transfer, except that it may keep the id unique.
    let (c, d) = (id(2, 1), id(2, 2));
    open_account(&ledger, c, EUR, BalanceLimit::None);
    open_account(&ledger, d, EUR, BalanceLimit::None);
    for n in 1..=3 {
        ledger.transfer(transfer(n, a, b, 5)).unwrap();
        let conflict = Reject::TransferConflict(TransferId(n));
        for other in [
            transfer(n, a, b, 6),
            transfer(n, b, a, 5),
            transfer(n, c, d, 5),
        ] {
            assert_eq!(rejected(ledger.transfer(other)), conflict);
        }
    }
    check_balanced(&ledger);
}

#[test]
fn a_transaction_posts_as_a_whole_or_not_at_all() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Ledger::create(dir.path(), 4).unwrap();
    let (bank, wallet, shop) = (id(0, 1), id(1, 1), id(2, 1));
    open_account(&ledger, bank, EUR, BalanceLimit::None);
    let spend = |amount| {
        let mut transaction = Transaction::new();
        for (id, limit) in [
            (wallet, BalanceLimit::DebitsWithinCredits),
            (shop, BalanceLimit::None),
        ] {
            transaction.open_account(Account {
                id,
                ledger: EUR,
                limit,
            });
        }
        transaction
            .transfer(transfer(1, bank, wallet, 100))
            .transfer(transfer(2, wallet, shop, amount));
        transaction
    };
    let limit = Reject::LimitExceeded(wallet);
    assert_eq!(rejected(ledger.commit(spend(101))), limit);
    assert_eq!(ledger.account(wallet).unwrap(), None);
    assert_eq!(ledger.posted_transfer(TransferId(1)).unwrap(), None);

    let first = ledger.commit(spend(60)).unwrap();
    assert!(first.duplicates.is_empty());
    // Every read after the answer sees all of it, on every shard.
    let balance = |id| {
        let a = ledger.account(id).unwrap().unwrap();
        (a.debits_posted, a.credits_posted, a.opened_at)
    };
    assert_eq!(balance(wallet), (60, 100, first.posted_at));
    assert_eq!(balance(shop), (0, 60, first.posted_at));

    let again = ledger.commit(spend(60)).unwrap();
    assert_eq!(again.posted_at, first.posted_at);
    assert_eq!(again.duplicates.len(), 4);
    let conflict = Reject::TransferConflict(TransferId(2));
    assert_eq!(rejected(ledger.commit(spend(61))), conflict);

    let mut twice = Transaction::new();
    twice.transfer(transfer(3, bank, shop, 1));
    twice.transfer(transfer(3, bank, shop, 1));
    assert_eq!(ledger.commit(twice).unwrap().duplicates.len(), 1);
    assert_eq!(balance(shop).1, 61);

    let empty = ledger.commit(Transaction::new());
    assert_eq!(rejected(empty), Reject::EmptyTransaction);
    check_balanced(&ledger);
}

#[test]
fn a_transaction_can_be_large_but_not_too_large() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Ledger::create(dir.path(), 3).unwrap();
    let accounts = [id(0, 1), id(1, 1), id(2, 1)];
    for id in accounts {
        open_account(&ledger, id, EUR, BalanceLimit::None);
    }
    let with = |count: u128| {
        let mut transaction = Transaction::new();
        for n in 0..count {
            let debit = accounts[n as usize % 3];
            let credit = accounts[(n as usize + 1) % 3];
            transaction.transfer(transfer(n, debit, credit, 1));
        }
        transaction
    };
    let too_large = Reject::TransactionTooLarge;
    assert_eq!(rejected(ledger.commit(with(20_000))), too_large);
    ledger.commit(with(12_000)).unwrap();
    drop(ledger);
    let ledger = Ledger::open(dir.path()).unwrap();
    for id in accounts {
        assert_eq!(ledger.account(id).unwrap().unwrap().debits_posted, 4_000);
    }
}

#[test]
fn concurrent_retries_and_a_busy_account_stay_correct() {
    const THREADS: u128 = 8;
    const EACH: u128 = 300;
    let dir = tempfile::tempdir().unwrap();
    let ledger = Ledger::create(dir.path(), 4).unwrap();
    let busy = id(0, 1);
    open_account(&ledger, busy, EUR, BalanceLimit::DebitsWithinCredits);
    open_account(&ledger, id(0, 2), EUR, BalanceLimit::None);
    for shard in 0..4 {
        open_account(&ledger, id(shard, 7), EUR, BalanceLimit::None);
    }
    // Enough for half of the distinct transfers below.
    let funds = EACH / 2;
    ledger.transfer(transfer(0, id(0, 2), busy, funds)).unwrap();

    // Every thread sends the same transfers, so each one arrives eight times.
    let fresh: usize = thread::scope(|s| {
        let threads: Vec<_> = (0..THREADS)
            .map(|_| {
                s.spawn(|| {
                    let batch: Vec<_> = (1..=EACH)
                        .map(|n| transfer(n, busy, id((n % 4) as u16, 7), 1))
                        .collect();
                    let results = ledger.transfer_many(&batch);
                    results
                        .into_iter()
                        .filter(|r| match r {
                            Ok(receipt) => !receipt.duplicate,
                            Err(Error::Rejected(Reject::LimitExceeded(a))) => *a != busy,
                            Err(e) => panic!("{e}"),
                        })
                        .count()
                })
            })
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).sum()
    });
    assert_eq!(fresh as u128, funds);
    check_balanced(&ledger);
    let a = ledger.account(busy).unwrap().unwrap();
    assert_eq!((a.debits_posted, a.credits_posted), (funds, funds));
}

#[test]
fn files_that_are_wrong_are_refused_and_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    assert!(matches!(Ledger::open(path), Err(Error::NotFound(_))));
    assert!(matches!(
        Ledger::create(path, 0),
        Err(Error::InvalidShardCount)
    ));
    let ledger = Ledger::create(path, 2).unwrap();
    assert!(matches!(Ledger::open(path), Err(Error::Locked(_))));
    open_account(&ledger, id(1, 1), EUR, BalanceLimit::None);
    drop(ledger);
    assert!(matches!(
        Ledger::create(path, 2),
        Err(Error::AlreadyExists(_))
    ));

    let refuse = |damage: &dyn Fn(&Path)| {
        let copy = tempfile::tempdir().unwrap();
        for file in fs::read_dir(path).unwrap() {
            let file = file.unwrap();
            if file.file_type().unwrap().is_dir() {
                continue; // The stores are empty, and are made again.
            }
            fs::copy(file.path(), copy.path().join(file.file_name())).unwrap();
        }
        damage(copy.path());
        let result = Ledger::open(copy.path());
        assert!(matches!(result, Err(Error::Corrupt { .. })));
    };
    refuse(&|d| fs::remove_file(d.join("shard-00001.log")).unwrap());
    refuse(&|d| {
        fs::copy(d.join("shard-00001.log"), d.join("shard-00000.log")).unwrap();
    });
    refuse(&|d| {
        // A valid file header, but of a log.
        let log = fs::read(d.join("shard-00000.log")).unwrap();
        fs::write(d.join("MANIFEST"), &log[..36]).unwrap();
    });
    refuse(&|d| fs::write(d.join("MANIFEST"), "junk").unwrap());

    // Without its manifest, a ledger with history must not be created over.
    fs::remove_file(path.join("MANIFEST")).unwrap();
    let read = |shard| fs::read(path.join(format!("shard-0000{shard}.log"))).unwrap();
    let before = [read(0), read(1)];
    assert_eq!(
        before[0].len(),
        36,
        "shard 0 should be empty, to check that it is left alone"
    );
    for shard_count in [1, 2] {
        let result = Ledger::create(path, shard_count);
        assert!(matches!(result, Err(Error::Corrupt { .. })));
        assert_eq!([read(0), read(1)], before);
    }
}

/// The names and sizes of a shard's runs.
fn runs(store: &Path) -> Vec<(String, u64)> {
    let files = fs::read_dir(store).unwrap().map(Result::unwrap);
    let mut runs: Vec<_> = files
        .filter_map(|f| {
            let name = f.file_name().into_string().unwrap();
            if !name.ends_with(".run") {
                return None;
            }
            match f.metadata() {
                Ok(metadata) => Some((name, metadata.len())),
                // The store removes files that it has merged while it runs.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => panic!("{e}"),
            }
        })
        .collect();
    runs.sort();
    runs
}

/// More than fits in memory at once, so that most of it has to come from the store.
#[test]
fn history_and_past_balances_come_from_disk() {
    const COUNT: u128 = 150_000;
    let dir = tempfile::tempdir().unwrap();
    let ledger = Ledger::create(dir.path(), 1).unwrap();
    let before = ledger.totals_at(id(0, 1), u64::MAX).unwrap();
    assert_eq!(before, None);
    for n in 0..10 {
        open_account(&ledger, id(0, n), EUR, BalanceLimit::None);
    }
    let make = |n: u128| transfer(n, id(0, n % 10), id(0, (n / 10 + n + 1) % 10), n % 7 + 1);
    // Some have the same account twice.
    let all: Vec<_> = (0..COUNT)
        .map(make)
        .filter(|t| t.debit != t.credit)
        .collect();
    let mut expected = vec![Totals::default(); 10];
    let mut checkpoints = Vec::new();
    for batch in all.chunks(5_000) {
        let receipts = ledger.transfer_many(batch);
        for t in batch {
            expected[(t.debit.0 >> 16) as usize].debits_posted += t.amount;
            expected[(t.credit.0 >> 16) as usize].credits_posted += t.amount;
        }
        let last = receipts.last().unwrap().as_ref().unwrap().posted_at;
        checkpoints.push((last, expected.clone()));
    }
    let check = |ledger: &Ledger| {
        for (at, expected) in &checkpoints {
            for (n, totals) in expected.iter().enumerate() {
                let found = ledger.totals_at(id(0, n as u128), *at).unwrap();
                assert_eq!(found, Some(*totals));
            }
        }
        assert_eq!(ledger.totals_at(id(0, 1), 1_000).unwrap(), None);
        for t in all.iter().step_by(1_009) {
            let found = ledger.posted_transfer(t.id).unwrap().unwrap();
            assert_eq!(found.transfer, *t);
            assert!(ledger.transfer(*t).unwrap().duplicate);
        }
        let count = ledger.summary(ShardId(0)).unwrap().posted_transfers;
        assert_eq!(count, all.len());
        check_balanced(ledger);
    };
    check(&ledger);
    drop(ledger);
    let store = dir.path().join("shard-00000");
    assert!(!runs(&store).is_empty());
    check(&Ledger::open(dir.path()).unwrap());

    // The store can always be made again from the log.
    fs::remove_dir_all(&store).unwrap();
    let ledger = Ledger::open(dir.path()).unwrap();
    check(&ledger);
    // A file that is still being written would be removed at the next start.
    let mut files = Vec::new();
    while files != runs(&store) {
        files = runs(&store);
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    drop(ledger);

    // A damaged one is noticed, and the error says what to do.
    let (name, _) = runs(&store).pop().unwrap();
    let mut bytes = fs::read(store.join(&name)).unwrap();
    let end = bytes.len() - 10;
    bytes[end] ^= 1;
    fs::write(store.join(&name), bytes).unwrap();
    match Ledger::open(dir.path()).map(drop) {
        Err(Error::Corrupt { path, detail }) => {
            assert_eq!(path, store);
            assert!(detail.contains(&name) && detail.contains("from the log"));
        }
        other => panic!("{other:?}"),
    }

    // A log that lost its end doesn't match the store any more.
    fs::remove_dir_all(&store).unwrap();
    drop(Ledger::open(dir.path()).unwrap());
    let log = dir.path().join("shard-00000.log");
    let file = fs::OpenOptions::new().write(true).open(&log).unwrap();
    file.set_len(5_000).unwrap();
    match Ledger::open(dir.path()).map(drop) {
        Err(Error::Corrupt { path, .. }) => assert_eq!(path, log),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_uuid_v7_id_is_stored_in_full() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Ledger::create(dir.path(), 2).unwrap();
    let (a, b) = (id(0, 1), id(1, 1));
    open_account(&ledger, a, EUR, BalanceLimit::None);
    open_account(&ledger, b, EUR, BalanceLimit::None);
    let external: Uuid = "01941f29-7c00-7aaa-bfff-ffffffffffff".parse().unwrap();
    let made = [TransferId::now_v7(), TransferId::now_v7()];
    assert!(TransferId::from(external) < made[0] && made[0] < made[1]);
    for id in [external.into(), made[0], made[1]] {
        ledger
            .transfer(Transfer {
                id,
                ..transfer(0, a, b, 1)
            })
            .unwrap();
    }
    drop(ledger);

    let ledger = Ledger::open(dir.path()).unwrap();
    let found = ledger.posted_transfer(external.into()).unwrap().unwrap();
    assert_eq!(Uuid::from(found.transfer.id), external);
    assert_eq!(found.transfer.id.to_string(), external.to_string());
}

#[test]
fn ordinary_uuid_v7_accounts_spread_over_every_shard() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Ledger::create(dir.path(), 5).unwrap();
    let ids: Vec<_> = (0..500).map(|_| AccountId::now_v7()).collect();
    for id in &ids {
        open_account(&ledger, *id, EUR, BalanceLimit::None);
    }
    for shard in 0..5 {
        // 100 are expected, and fewer than 40 has a chance below one in a billion.
        assert!(ledger.summary(ShardId(shard)).unwrap().accounts >= 40);
    }
    for pair in ids.windows(2) {
        let together = pair[0].beside(pair[1]);
        assert_eq!(ledger.shard_of(together), ledger.shard_of(pair[1]));
        assert_eq!(Uuid::from(together).get_version_num(), 7);
        assert_eq!(ledger.shard_of(pair[0].on_shard(ShardId(3))), ShardId(3));
    }
}

/// The mapping is part of the storage format, so these results must never change.
#[test]
fn the_shard_of_an_account_is_fixed() {
    let id = AccountId::from(
        "01941f29-7c00-7aaa-bfff-00000000fffe"
            .parse::<Uuid>()
            .unwrap(),
    );
    assert_eq!(id.shard(1), ShardId(0));
    assert_eq!(id.shard(5), ShardId(4));
    assert_eq!(id.shard(64), ShardId(62));
    assert_eq!(id.shard(u16::MAX), ShardId(65_534));
}
