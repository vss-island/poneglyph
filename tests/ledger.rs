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
    for shard in [0, 3] {
        let found = ledger.posted_transfer(ShardId(shard), cross.id).unwrap();
        assert_eq!(
            found,
            Some(PostedTransfer {
                transfer: cross,
                posted_at: second.posted_at
            })
        );
    }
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
    let ledger = Ledger::create(dir.path(), 2).unwrap();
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

    ledger.transfer(transfer(1, a, b, 5)).unwrap();
    check_balanced(&ledger);
    let conflict = Reject::TransferConflict(TransferId(1));
    assert_eq!(rejected(ledger.transfer(transfer(1, a, b, 6))), conflict);
    // Shard 1 also knows the id, from the credit.
    assert_eq!(rejected(ledger.transfer(transfer(1, b, a, 5))), conflict);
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
    let found = ledger
        .posted_transfer(ShardId(0), external.into())
        .unwrap()
        .unwrap();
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
