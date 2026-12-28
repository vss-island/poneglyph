//! Kills a real process with SIGKILL while it posts transfers, over and over on the same ledger.
//!
//! This covers the real files, threads and restart path. The operating system keeps running, so it
//! can't show whether data was synced. The simulated disk in `src/sim.rs` covers that.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use poneglyph::*;

const DIR: &str = "PONEGLYPH_KILL_TEST_DIR";
const SHARDS: u16 = 4;
const CLIENTS: u128 = 4;
const ACCOUNTS_PER_SHARD: u128 = 5;
const ROUNDS: u32 = 25;

fn account(shard: ShardId, local: u128) -> AccountId {
    AccountId(local << 16).on_shard(shard)
}

/// Transfer `n` is always the same, so the parent can work out what each id should contain.
fn transfer(n: u128) -> Transfer {
    let pick = |x: u128| {
        let shard = ShardId((x % u128::from(SHARDS)) as u16);
        account(shard, x / 7 % ACCOUNTS_PER_SHARD)
    };
    let debit = pick(n.wrapping_mul(2_654_435_761) >> 5);
    let mut credit = pick(n.wrapping_mul(40_503) >> 3);
    if credit == debit {
        let local = ((credit.0 >> 16) + 1) % ACCOUNTS_PER_SHARD;
        credit = account(credit.shard(SHARDS), local);
    }
    Transfer {
        id: TransferId(n),
        debit,
        credit,
        amount: n % 97 + 1,
    }
}

/// Runs only as the child process. It posts transfers until it is killed, and notes each one in a
/// file after the ledger has confirmed it.
#[test]
#[ignore = "started by the test below"]
fn child() {
    let Some(dir) = std::env::var_os(DIR) else {
        return;
    };
    let dir = Path::new(&dir);
    let ledger = Ledger::open(dir.join("db")).unwrap();
    thread::scope(|s| {
        for client in 0..CLIENTS {
            let ledger = &ledger;
            s.spawn(move || {
                let acks = dir.join(format!("acks-{client}"));
                // Start a little before the last confirmed transfer, so some are retries.
                let done = read_acks(&acks).last().copied().unwrap_or(client);
                let mut n = done.saturating_sub(40 * CLIENTS).max(client);
                n = n - n % CLIENTS + client;
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(acks)
                    .unwrap();
                loop {
                    let batch: Vec<_> = (0..8).map(|i| transfer(n + i * CLIENTS)).collect();
                    for (t, result) in batch.iter().zip(ledger.transfer_many(&batch)) {
                        result.unwrap();
                        file.write_all(format!("{}\n", t.id.0).as_bytes()).unwrap();
                    }
                    n += 8 * CLIENTS;
                }
            });
        }
    });
}

fn read_acks(path: &Path) -> Vec<u128> {
    let text = fs::read_to_string(path).unwrap_or_default();
    text.lines().map(|l| l.parse().unwrap()).collect()
}

#[test]
fn a_killed_process_loses_and_repeats_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db");
    let ledger = Ledger::create(&db, SHARDS).unwrap();
    for shard in 0..SHARDS {
        for local in 0..ACCOUNTS_PER_SHARD {
            let id = account(ShardId(shard), local);
            ledger
                .open_account(Account {
                    id,
                    ledger: LedgerCode(1),
                    limit: BalanceLimit::None,
                })
                .unwrap();
        }
    }
    drop(ledger);

    let mut interrupted = 0;
    let mut confirmed = 0;
    for round in 0..ROUNDS {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child", "--ignored"])
            .env(DIR, dir.path())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        // Wait for new work first, so slow machines test the same thing.
        let count = || -> usize {
            (0..CLIENTS)
                .map(|c| read_acks(&dir.path().join(format!("acks-{c}"))).len())
                .sum()
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        while count() <= confirmed {
            assert!(Instant::now() < deadline, "the child made no progress");
            assert!(child.try_wait().unwrap().is_none(), "the child stopped");
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_micros(u64::from(round * 7_919 % 40_000)));
        child.kill().unwrap();
        child.wait().unwrap();
        confirmed = count();
        interrupted += usize::from(check(dir.path()));
    }
    println!("{interrupted} of {ROUNDS} kills left transfers for recovery to finish");
}

/// Reopens the ledger and compares it with the transfers alone. Returns whether the kill had
/// interrupted a cross-shard transfer.
fn check(dir: &Path) -> bool {
    let ledger = Ledger::open(dir.join("db")).unwrap();
    let mut had_holds = false;
    let deadline = Instant::now() + Duration::from_secs(30);
    for shard in (0..SHARDS).map(ShardId) {
        while ledger.summary(shard).unwrap().pending_holds > 0 {
            had_holds = true;
            assert!(Instant::now() < deadline, "a hold was never finished");
            thread::sleep(Duration::from_millis(1));
        }
    }

    let mut expected = HashMap::<AccountId, (u128, u128)>::new();
    for client in 0..CLIENTS {
        let mut acks = read_acks(&dir.join(format!("acks-{client}")));
        acks.sort();
        acks.dedup();
        let last = acks.last().copied().unwrap_or(client);
        // Unconfirmed transfers may have posted too, but only from the batch after the last one.
        let ids = (client..=last + 16 * CLIENTS).step_by(CLIENTS as usize);
        for n in ids {
            let t = transfer(n);
            let debit = ledger.posted_transfer(t.debit.shard(SHARDS), t.id).unwrap();
            let credit = ledger
                .posted_transfer(t.credit.shard(SHARDS), t.id)
                .unwrap();
            assert_eq!(debit, credit, "transfer {n} is half posted");
            if acks.binary_search(&n).is_ok() {
                assert!(debit.is_some(), "confirmed transfer {n} was lost");
            }
            if let Some(posted) = debit {
                assert_eq!(posted.transfer, t);
                expected.entry(t.debit).or_default().0 += t.amount;
                expected.entry(t.credit).or_default().1 += t.amount;
            }
        }
    }
    for shard in 0..SHARDS {
        for local in 0..ACCOUNTS_PER_SHARD {
            let id = account(ShardId(shard), local);
            let a = ledger.account(id).unwrap().unwrap();
            let want = expected.get(&id).copied().unwrap_or_default();
            assert_eq!((a.debits_posted, a.credits_posted), want, "account {id}");
        }
    }
    had_holds
}
