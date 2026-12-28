//! Files that are damaged, cut off or in the wrong place, and a disk that is full.
//!
//! Damage must be noticed or do no harm. The database may refuse to open or to answer, but it must
//! never give a wrong answer, crash or hang.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use common::{LITTLE_MEMORY, OnPanic, Rng, copy_dir, for_seeds, scale};
use poneglyph::*;
use tempfile::TempDir;

const SHARDS: u16 = 2;
const ACCOUNTS: u128 = 4;
const TRANSFERS: u128 = 24;

fn account(n: u128) -> AccountId {
    AccountId((n + 1) << 16).on_shard(ShardId(n as u16 % SHARDS))
}

fn transfer(n: u128) -> Transfer {
    Transfer {
        id: TransferId(n),
        debit: account(n % ACCOUNTS),
        credit: account((n + 1 + n / 5 % (ACCOUNTS - 1)) % ACCOUNTS),
        amount: n + 1,
    }
}

/// A small ledger that isn't open, with transfers on one shard and between both.
fn small_ledger() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    drop(Ledger::create(dir.path(), SHARDS).unwrap());
    let ledger = Ledger::open_with_memory(dir.path(), LITTLE_MEMORY).unwrap();
    for n in 0..ACCOUNTS {
        ledger
            .open_account(Account {
                id: account(n),
                ledger: LedgerCode(1),
                limit: BalanceLimit::None,
            })
            .unwrap();
    }
    for n in 0..TRANSFERS {
        ledger.transfer(transfer(n)).unwrap();
    }
    dir
}

#[derive(Debug, PartialEq)]
struct Contents {
    accounts: Vec<Option<AccountBalance>>,
    transfers: BTreeMap<u128, PostedTransfer>,
}

/// Opens a ledger and reads everything. Any error counts as noticing the damage.
fn read(dir: &Path) -> Result<Contents, Error> {
    let ledger = Ledger::open(dir)?;
    let accounts = (0..ACCOUNTS).map(|n| ledger.account(account(n)));
    let accounts = accounts.collect::<Result<_, _>>()?;
    let mut transfers = BTreeMap::new();
    for n in 0..TRANSFERS {
        if let Some(posted) = ledger.posted_transfer(TransferId(n))? {
            transfers.insert(n, posted);
        }
    }
    for shard in (0..SHARDS).map(ShardId) {
        ledger.summary(shard)?;
    }
    Ok(Contents {
        accounts,
        transfers,
    })
}

/// All files with something in them, also those in subdirectories.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else if fs::metadata(&path).unwrap().len() > 0 {
            found.push(path);
        }
    }
    found.sort();
    found
}

/// The byte at which the last frame of a log starts. See `docs/log-format.md`.
fn last_frame(log: &[u8]) -> usize {
    let mut at = 36;
    loop {
        let length = u32::from_le_bytes(log[at + 4..at + 8].try_into().unwrap());
        let next = at + 40 + length as usize;
        if next >= log.len() {
            assert_eq!(next, log.len());
            return at;
        }
        at = next;
    }
}

/// Changes one file of a copy at a time, and reads the copy.
struct Damaged {
    original: TempDir,
    contents: Contents,
}

impl Damaged {
    fn new() -> Self {
        let original = small_ledger();
        let contents = read(original.path()).unwrap();
        assert_eq!(contents.transfers.len(), TRANSFERS as usize);
        Self { original, contents }
    }

    fn files(&self) -> Vec<PathBuf> {
        let dir = self.original.path();
        let files = files(dir).into_iter();
        files.map(|f| f.strip_prefix(dir).unwrap().into()).collect()
    }

    fn read_with(&self, file: &Path, bytes: &[u8]) -> Result<Contents, Error> {
        let copy = tempfile::tempdir().unwrap();
        copy_dir(self.original.path(), copy.path()).unwrap();
        fs::write(copy.path().join(file), bytes).unwrap();
        let result = read(copy.path());
        // The damage must not be in the way of being found again.
        if let Err(Error::Corrupt { .. }) = result {
            assert!(read(copy.path()).is_err(), "the second time, it opened");
        }
        result
    }

    /// What is there must be true, even if something is missing.
    fn check_no_lies(&self, found: &Contents) {
        for (n, posted) in &found.transfers {
            assert_eq!(Some(posted), self.contents.transfers.get(n));
        }
        for (found, all) in found.accounts.iter().zip(&self.contents.accounts) {
            if let (Some(found), Some(all)) = (found, all) {
                assert_eq!(found.account, all.account);
                assert!(found.debits_posted <= all.debits_posted);
                assert!(found.credits_posted <= all.credits_posted);
            }
        }
    }
}

/// Only the last frame of a log can look like a write that a crash cut short.
fn is_end_of_log(file: &Path, bytes: &[u8], at: usize) -> bool {
    file.extension().is_some_and(|e| e == "log") && at >= last_frame(bytes)
}

#[test]
fn every_damaged_byte_is_noticed() {
    let ledger = Damaged::new();
    let mut rng = Rng(common::first_seed());
    let mut tried = 0;
    for file in ledger.files() {
        let original = fs::read(ledger.original.path().join(&file)).unwrap();
        // Every byte would take a while, so the usual run tries some.
        let step = (5 / scale() as usize).max(1);
        for at in (rng.below(step)..original.len()).step_by(step) {
            let mut bytes = original.clone();
            bytes[at] ^= match rng.below(3) {
                0 => 1 << rng.below(8),
                1 => 0xff,
                _ => 1 + rng.below(255) as u8,
            };
            let _note = OnPanic(format!("{} at byte {at}", file.display()));
            match ledger.read_with(&file, &bytes) {
                Err(_) => {}
                Ok(found) if is_end_of_log(&file, &original, at) => ledger.check_no_lies(&found),
                Ok(found) => assert_eq!(found, ledger.contents),
            }
            tried += 1;
        }
    }
    assert!(tried > 500, "only {tried} bytes");
}

/// A file that ends early, or goes on after its end.
#[test]
fn files_of_any_length_are_safe() {
    let ledger = Damaged::new();
    let mut rng = Rng(common::first_seed());
    for file in ledger.files() {
        let original = fs::read(ledger.original.path().join(&file)).unwrap();
        let step = (17 / scale() as usize).max(1);
        for len in (rng.below(step)..original.len()).step_by(step) {
            let _note = OnPanic(format!("{} with {len} bytes", file.display()));
            // A log that was cut at the end of a frame looks as if it had never been longer.
            if let Ok(found) = ledger.read_with(&file, &original[..len]) {
                ledger.check_no_lies(&found);
            }
        }
        for extra in [&[0][..], &[0xff; 100], &[0; 5_000], b"PGFR", &original] {
            let _note = OnPanic(format!("{} with {} more", file.display(), extra.len()));
            let bytes = [&original[..], extra].concat();
            if let Ok(found) = ledger.read_with(&file, &bytes) {
                assert_eq!(found, ledger.contents);
            }
        }
    }
}

/// Parts of files that were written to the wrong place, twice or not at all.
#[test]
fn blocks_that_moved_are_noticed() {
    let ledger = Damaged::new();
    let files = ledger.files();
    for_seeds(60, |seed| {
        let mut rng = Rng(seed);
        let file = rng.pick(&files);
        let mut bytes = fs::read(ledger.original.path().join(&file)).unwrap();
        let original = bytes.clone();
        let source = fs::read(ledger.original.path().join(rng.pick(&files))).unwrap();
        let len = 1 + rng.below(source.len().min(512));
        let from = rng.below(source.len() - len + 1);
        let to = rng.below(bytes.len());
        let end = bytes.len().min(to + len);
        let kind = rng.below(4);
        let last = if kind == 1 { to } else { end - 1 };
        match kind {
            0 => bytes[to..end].fill(0),
            1 => drop(bytes.splice(to..to, source[from..from + len].iter().copied())),
            2 => drop(bytes.drain(to..end)),
            _ => bytes[to..end].copy_from_slice(&source[from..from + len][..end - to]),
        }
        let _note = OnPanic(format!("{}, {len} bytes at {to}", file.display()));
        match ledger.read_with(&file, &bytes) {
            Err(_) => {}
            // If no whole frame is left after the damage, it looks like the end too.
            Ok(found) if is_end_of_log(&file, &original, last) => ledger.check_no_lies(&found),
            Ok(found) => assert_eq!(found, ledger.contents),
        }
    });
}

#[test]
fn a_file_of_another_shard_or_ledger_is_refused() {
    let ledger = Damaged::new();
    let other = small_ledger();
    let files = ledger.files();
    for file in &files {
        for source in &files {
            for dir in [ledger.original.path(), other.path()] {
                let theirs = fs::read(dir.join(source));
                let ours = fs::read(ledger.original.path().join(file)).unwrap();
                match theirs {
                    Ok(bytes) if bytes != ours => {
                        let what = format!("{} as {}", source.display(), file.display());
                        let _note = OnPanic(what);
                        if let Ok(found) = ledger.read_with(file, &bytes) {
                            assert_eq!(found, ledger.contents);
                        }
                    }
                    _ => {}
                }
            }
        }
        let copy = tempfile::tempdir().unwrap();
        copy_dir(ledger.original.path(), copy.path()).unwrap();
        fs::remove_file(copy.path().join(file)).unwrap();
        if let Ok(found) = read(copy.path()) {
            assert_eq!(found, ledger.contents, "without {}", file.display());
        }
    }
}

/// Runs a child whose files can't grow past a limit, which looks like a full disk: a write stores
/// only a part or fails, and the process goes on.
#[cfg(unix)]
mod full_disk {
    use super::*;
    use std::io::Write;
    use std::process::{Command, Stdio};

    const DIR: &str = "PONEGLYPH_FULL_DISK_TEST_DIR";
    const MOST: u128 = 3_000;

    /// Transfers with ids from 1,000, so that they are not those of `small_ledger`.
    fn more(n: u128) -> Transfer {
        Transfer {
            id: TransferId(1_000 + n),
            ..transfer(n)
        }
    }

    #[test]
    #[ignore = "started by the test below"]
    fn child() {
        let Some(dir) = std::env::var_os(DIR) else {
            return;
        };
        let dir = PathBuf::from(dir);
        let ledger = match Ledger::open_with_memory(dir.join("db"), LITTLE_MEMORY) {
            Ok(ledger) => ledger,
            Err(Error::Io(_)) => return, // It is allowed to need space to open.
            Err(e) => panic!("{e}"),
        };
        // This file stays small.
        let mut acks = fs::File::create(dir.join("acks")).unwrap();
        let mut failed = false;
        for n in 0..MOST {
            match ledger.transfer(more(n)) {
                Ok(_) => writeln!(acks, "{n}").unwrap(),
                Err(Error::Unavailable { .. } | Error::Rejected(Reject::ShardUnavailable(_))) => {
                    failed = true;
                }
                Err(e) => panic!("{e}"),
            }
        }
        fs::write(dir.join("end"), if failed { "failed" } else { "ok" }).unwrap();
    }

    #[test]
    fn nothing_confirmed_is_lost_when_the_disk_is_full() {
        let mut failures = 0;
        // In blocks of 512 bytes
        for limit in [17, 20, 25, 33, 40, 57, 80, 111, 150, 200] {
            let _note = OnPanic(format!("files of {limit} blocks"));
            let dir = small_ledger();
            let base = tempfile::tempdir().unwrap();
            copy_dir(dir.path(), &base.path().join("db")).unwrap();
            // Without the trap, a signal would kill the child instead of failing the write.
            let status = Command::new("sh")
                .arg("-c")
                .arg(format!(
                    "trap '' XFSZ; ulimit -f {limit}; exec \"$0\" \"$@\""
                ))
                .arg(std::env::current_exe().unwrap())
                .args(["--exact", "full_disk::child", "--ignored"])
                .env(DIR, base.path())
                // When coverage is measured, its file would be cut off as well.
                .env("LLVM_PROFILE_FILE", "/dev/null")
                .stdout(Stdio::null())
                .status()
                .unwrap();
            assert!(status.success());
            let end = fs::read_to_string(base.path().join("end")).unwrap_or_default();
            failures += usize::from(end == "failed");

            // There is space again.
            let ledger = Ledger::open(base.path().join("db")).unwrap();
            let acks = fs::read_to_string(base.path().join("acks")).unwrap_or_default();
            let acks: Vec<u128> = acks.lines().map(|l| l.parse().unwrap()).collect();
            let mut totals = vec![(0, 0); ACCOUNTS as usize];
            let all = (0..TRANSFERS).map(transfer).chain((0..MOST).map(more));
            for t in all {
                let found = ledger.posted_transfer(t.id).unwrap();
                let acked = t.id.0 >= 1_000 && acks.binary_search(&(t.id.0 - 1_000)).is_ok();
                assert!(found.is_some() || !acked, "{t:?} was lost");
                if let Some(found) = found {
                    assert_eq!(found.transfer, t);
                    for (n, total) in (0..).zip(&mut totals) {
                        total.0 += if t.debit == account(n) { t.amount } else { 0 };
                        total.1 += if t.credit == account(n) { t.amount } else { 0 };
                    }
                }
            }
            for (n, total) in (0..).zip(totals) {
                let a = ledger.account(account(n)).unwrap().unwrap();
                assert_eq!((a.debits_posted, a.credits_posted), total);
            }
            // It works as before.
            for n in 0..20 {
                ledger.transfer(more(n)).unwrap();
            }
        }
        assert!(failures > 5, "the disk was only full {failures} times");
    }
}
