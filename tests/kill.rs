//! Kills a real process with SIGKILL while it makes payments, over and over on the same database.
//!
//! This covers the real files, threads and restart path. The operating system keeps running, so it
//! can't show whether data was synced. The simulated disk in `src/sim/disk.rs` covers that.

mod common;

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use common::book::{Book, Transfer, id};
use poneglyph::{Database, Uuid};

const DIR: &str = "PONEGLYPH_KILL_TEST_DIR";
const SHARDS: u16 = 4;
const CLIENTS: u64 = 4;
const ACCOUNTS_PER_SHARD: u64 = 5;
const ROUNDS: u32 = 25;

fn accounts() -> impl Iterator<Item = Uuid> {
    (0..SHARDS).flat_map(|shard| (0..ACCOUNTS_PER_SHARD).map(move |local| id(shard, local)))
}

/// Transfer `n` is always the same, so the parent can work out what each id should contain.
fn transfer(n: u64) -> Transfer {
    let pick = |x: u64| (x % u64::from(SHARDS), x / 7 % ACCOUNTS_PER_SHARD);
    let debit = pick(n.wrapping_mul(2_654_435_761) >> 5);
    let mut credit = pick(n.wrapping_mul(40_503) >> 3);
    if credit == debit {
        credit.1 = (credit.1 + 1) % ACCOUNTS_PER_SHARD;
    }
    let [debit, credit] = [debit, credit].map(|(shard, local)| id(shard as u16, local));
    Transfer {
        id: id(n as u16, n),
        debit,
        credit,
        amount: n as i64 % 97 + 1,
    }
}

/// Runs only as the child process. It makes payments until it is killed, and notes each one in a file
/// after the database has confirmed it.
#[test]
#[ignore = "started by the test below"]
fn child() {
    let Some(dir) = std::env::var_os(DIR) else {
        return;
    };
    let dir = Path::new(&dir);
    // So little memory that the stores on disk are always being written.
    let database = Database::open_with_memory(dir.join("db"), common::LITTLE_MEMORY).unwrap();
    let database = Arc::new(database);
    thread::scope(|s| {
        for client in 0..CLIENTS {
            let mut book = Book::new(&database);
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
                    book.pay(transfer(n));
                    file.write_all(format!("{n}\n").as_bytes()).unwrap();
                    n += CLIENTS;
                }
            });
        }
    });
}

fn read_acks(path: &Path) -> Vec<u64> {
    let text = fs::read_to_string(path).unwrap_or_default();
    text.lines().map(|l| l.parse().unwrap()).collect()
}

#[test]
fn a_killed_process_loses_and_repeats_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db");
    let mut book = Book::new(&Arc::new(Database::create(&db, SHARDS).unwrap()));
    book.create();
    for id in accounts() {
        book.open_account(id, None);
    }
    drop(book);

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
        check(dir.path());
    }
}

/// Opens the database again, and compares it with what was sent and confirmed.
fn check(dir: &Path) {
    let database = Database::open(dir.join("db")).unwrap();
    let mut book = Book::new(&Arc::new(database));
    let mut found = book.transfers().unwrap();
    for client in 0..CLIENTS {
        let mut acks = read_acks(&dir.join(format!("acks-{client}")));
        acks.sort();
        acks.dedup();
        for n in &acks {
            let transfer = transfer(*n);
            let found = found.remove(&transfer.id);
            assert_eq!(found, Some(transfer), "confirmed transfer {n}");
        }
        // One more may be there that wasn't confirmed.
        let next = transfer(acks.last().map_or(client, |last| last + CLIENTS));
        assert!(found.remove(&next.id).is_none_or(|found| found == next));
    }
    assert!(found.is_empty(), "nobody sent these: {found:?}");
    book.check();
}
