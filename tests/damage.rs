//! Files that are damaged, cut off or in the wrong place, and a disk that is full.
//!
//! Damage must be noticed or do no harm. The database may refuse to open or to answer, but it must
//! never give a wrong answer, crash or hang.

mod common;

use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::book::{Balances, Book, Paid, Transfer, id};
use common::{LITTLE_MEMORY, OnPanic, Rng, copy_dir, for_all, for_seeds, scale};
use poneglyph::*;
use tempfile::TempDir;

const SHARDS: u16 = 2;
const ACCOUNTS: u64 = 4;
const TRANSFERS: u64 = 24;

fn account(n: u64) -> Uuid {
    id(n as u16 % SHARDS, n + 1)
}

fn transfer(n: u64) -> Transfer {
    Transfer {
        id: id(n as u16, n),
        debit: account(n % ACCOUNTS),
        credit: account((n + 1 + n / 5 % (ACCOUNTS - 1)) % ACCOUNTS),
        amount: n as i64 + 1,
    }
}

/// A small ledger that isn't open, with transfers on one shard and between both.
fn small_ledger() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    drop(Database::create(dir.path(), SHARDS).unwrap());
    let database = Database::open_with_memory(dir.path(), LITTLE_MEMORY).unwrap();
    let mut book = Book::new(&Arc::new(database));
    book.create();
    for n in 0..ACCOUNTS {
        book.open_account(account(n), None);
    }
    for n in 0..TRANSFERS {
        assert_eq!(book.pay(transfer(n)), Paid::Now);
    }
    dir
}

#[derive(Debug, PartialEq)]
struct Contents {
    balances: Balances,
    transfers: BTreeMap<Uuid, Transfer>,
}

/// Opens a ledger and reads everything. Any error counts as noticing the damage.
fn read(dir: &Path) -> Result<Contents, Box<dyn StdError>> {
    let mut book = Book::new(&Arc::new(Database::open(dir)?));
    Ok(Contents {
        balances: book.balances()?,
        transfers: book.transfers()?,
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

    fn read_with(&self, file: &Path, bytes: &[u8]) -> Result<Contents, Box<dyn StdError>> {
        let copy = tempfile::tempdir().unwrap();
        copy_dir(self.original.path(), copy.path()).unwrap();
        fs::write(copy.path().join(file), bytes).unwrap();
        let result = read(copy.path());
        // The damage must not be in the way of being found again.
        let is_damage = |e: &(dyn StdError + 'static)| {
            matches!(e.downcast_ref(), Some(Error::Corrupt { .. }))
                || e.downcast_ref()
                    .is_some_and(|e: &SqlError| e.code == "XX001")
        };
        if let Err(e) = &result
            && is_damage(&**e)
        {
            assert!(read(copy.path()).is_err(), "the second time, it opened");
        }
        result
    }

    /// What is there must be true, even if something is missing.
    fn check_no_lies(&self, found: &Contents) {
        for (id, transfer) in &found.transfers {
            assert_eq!(Some(transfer), self.contents.transfers.get(id));
        }
        for (id, (debits, credits)) in &found.balances {
            let all = self.contents.balances[id];
            assert!((0..=all.0).contains(debits) && (0..=all.1).contains(credits));
        }
    }
}

/// Only the last frame of a log can look like a write that a crash cut short.
fn is_end_of_log(file: &Path, bytes: &[u8], at: usize) -> bool {
    file.extension().is_some_and(|e| e == "log") && at >= last_frame(bytes)
}

/// Some places in a file, `step` bytes apart. The journal is much longer than all other files, and mostly empty. So there it
/// is the header, and some places in the part that was used.
fn places(file: &Path, bytes: &[u8], step: usize, rng: &mut Rng) -> Vec<usize> {
    if file != Path::new("JOURNAL") {
        return (rng.below(step)..bytes.len()).step_by(step).collect();
    }
    let used = bytes.iter().rposition(|b| *b != 0).unwrap() + 1;
    let more = (0..1_000 / step).map(|_| rng.below(used + 100));
    (0..40).chain(more).collect()
}

#[test]
fn every_damaged_byte_is_noticed() {
    let ledger = Damaged::new();
    let mut rng = Rng(common::first_seed());
    let mut cases = Vec::new();
    for file in ledger.files() {
        let original = fs::read(ledger.original.path().join(&file)).unwrap();
        // Every byte would take a while, so the usual run tries some.
        let step = (5 / scale() as usize).max(1);
        for at in places(&file, &original, step, &mut rng) {
            let change = match rng.below(3) {
                0 => 1 << rng.below(8),
                1 => 0xff,
                _ => 1 + rng.below(255) as u8,
            };
            cases.push((file.clone(), at, change));
        }
    }
    assert!(cases.len() > 500, "only {} bytes", cases.len());
    for_all(&cases, |(file, at, change)| {
        let original = fs::read(ledger.original.path().join(file)).unwrap();
        let mut bytes = original.clone();
        bytes[*at] ^= change;
        let _note = OnPanic(format!("{} at byte {at}", file.display()));
        match ledger.read_with(file, &bytes) {
            Err(_) => {}
            Ok(found) if is_end_of_log(file, &original, *at) => ledger.check_no_lies(&found),
            Ok(found) => assert_eq!(found, ledger.contents),
        }
    });
}

/// A file that ends early, or goes on after its end.
#[test]
fn files_of_any_length_are_safe() {
    let ledger = Damaged::new();
    let mut rng = Rng(common::first_seed());
    let mut cases = Vec::new();
    for file in ledger.files() {
        let original = fs::read(ledger.original.path().join(&file)).unwrap();
        let step = (17 / scale() as usize).max(1);
        for len in places(&file, &original, step, &mut rng) {
            cases.push((file.clone(), len));
        }
        for extra in [&[0][..], &[0xff; 100], &[0; 5_000], b"PGFR", &original] {
            let _note = OnPanic(format!("{} with {} more", file.display(), extra.len()));
            let bytes = [&original[..], extra].concat();
            if let Ok(found) = ledger.read_with(&file, &bytes) {
                assert_eq!(found, ledger.contents);
            }
        }
    }
    for_all(&cases, |(file, len)| {
        let original = fs::read(ledger.original.path().join(file)).unwrap();
        let _note = OnPanic(format!("{} with {len} bytes", file.display()));
        // A log that was cut at the end of a frame looks as if it had never been longer.
        if let Ok(found) = ledger.read_with(file, &original[..*len]) {
            ledger.check_no_lies(&found);
        }
    });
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
    const COUNT: &str = "PONEGLYPH_FULL_DISK_TEST_COUNT";
    const MOST: u64 = 3_000;

    /// Transfers with ids from 1,000, so that they are not those of `small_ledger`.
    fn more(n: u64) -> Transfer {
        Transfer {
            id: id(n as u16, 1_000 + n),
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
        let database = match Database::open_with_memory(dir.join("db"), LITTLE_MEMORY) {
            Ok(database) => Arc::new(database),
            // It is allowed to need space to open.
            Err(Error::Io(_) | Error::Unavailable { .. }) => return,
            Err(e) => panic!("{e}"),
        };
        let mut book = Book::new(&database);
        // This file stays small.
        let mut acks = fs::File::create(dir.join("acks")).unwrap();
        let mut failed = false;
        let count = std::env::var(COUNT).map_or(MOST, |n| n.parse().unwrap());
        for n in 0..count {
            match book.try_pay(&[more(n)]) {
                Ok(_) => writeln!(acks, "{n}").unwrap(),
                Err(e) if ["57P03", "08007"].contains(&&*e.code) => failed = true,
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
            let database = Database::open(base.path().join("db")).unwrap();
            let mut book = Book::new(&Arc::new(database));
            let found = book.transfers().unwrap();
            let acks = fs::read_to_string(base.path().join("acks")).unwrap_or_default();
            let acked = acks.lines().map(|l| more(l.parse().unwrap()));
            for t in (0..TRANSFERS).map(transfer).chain(acked) {
                assert!(found.contains_key(&t.id), "{t:?} was lost");
            }
            for t in (0..TRANSFERS).map(transfer).chain((0..MOST).map(more)) {
                assert!(found.get(&t.id).is_none_or(|found| *found == t));
            }
            book.check();
            // It works as before.
            for n in 0..20 {
                book.pay(more(n));
            }
            book.check();
        }
        assert!(failures > 5, "the disk was only full {failures} times");
    }

    /// The logs reserve 1 MiB. Without the trap, nobody may even try to go past the limit.
    #[test]
    fn files_that_can_not_get_that_long_have_no_space_ahead() {
        let base = tempfile::tempdir().unwrap();
        copy_dir(small_ledger().path(), &base.path().join("db")).unwrap();
        let status = Command::new("sh")
            .args(["-c", "ulimit -f 1000; exec \"$0\" \"$@\""])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", "full_disk::child", "--ignored"])
            .env(DIR, base.path())
            .env(COUNT, "50")
            .env("LLVM_PROFILE_FILE", "/dev/null")
            .stdout(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success(), "{status}");
        let end = fs::read_to_string(base.path().join("end")).unwrap();
        assert_eq!(end, "ok");
    }
}
