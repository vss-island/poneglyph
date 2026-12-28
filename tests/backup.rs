//! Backups of a ledger that is in use, and new ledgers that are made from them.

mod common;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use common::{LITTLE_MEMORY, Rng, for_seeds};
use poneglyph::*;
use tempfile::TempDir;

const SHARDS: u16 = 4;

fn account(n: u16) -> AccountId {
    AccountId(u128::from(n) << 16).on_shard(ShardId(n % SHARDS))
}

fn transfer(from: u16, to: u16, amount: u128) -> Transfer {
    Transfer {
        id: TransferId::now_v7(),
        debit: account(from),
        credit: account(to),
        amount,
    }
}

struct Place {
    dir: TempDir,
    restored: usize,
}

impl Place {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        Self { dir, restored: 0 }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// A ledger with eight accounts, two on each shard.
    fn ledger(&self) -> Ledger {
        drop(Ledger::create(self.path("db"), SHARDS).unwrap());
        let ledger = Ledger::open_with_memory(self.path("db"), LITTLE_MEMORY).unwrap();
        for n in 0..2 * SHARDS {
            ledger
                .open_account(Account {
                    id: account(n),
                    ledger: LedgerCode(1),
                    limit: BalanceLimit::None,
                })
                .unwrap();
        }
        ledger
    }

    fn restore(&mut self, backup: &Backup) -> Ledger {
        self.restored += 1;
        let dir = self.path(&format!("restored{}", self.restored));
        backup.restore(&dir).unwrap();
        Ledger::open(dir).unwrap()
    }
}

fn balances(ledger: &Ledger) -> Vec<(u128, u128)> {
    let accounts = (0..2 * SHARDS).map(|n| ledger.account(account(n)).unwrap().unwrap());
    accounts
        .map(|a| (a.debits_posted, a.credits_posted))
        .collect()
}

fn message<T>(result: Result<T, Error>) -> String {
    match result {
        Ok(_) => panic!("it should have failed"),
        Err(e) => e.to_string(),
    }
}

/// Every payment has two transfers. Clients post them all the time while backups are made.
#[test]
fn a_backup_has_all_that_was_confirmed_and_no_half_payments() {
    let mut place = Place::new();
    let ledger = place.ledger();
    let confirmed = Mutex::new(Vec::<[TransferId; 2]>::new());
    let sent = Mutex::new(Vec::<[TransferId; 2]>::new());
    let is_over = AtomicBool::new(false);
    let backups = thread::scope(|s| {
        for client in 0..4 {
            let (ledger, confirmed, sent, is_over) = (&ledger, &confirmed, &sent, &is_over);
            s.spawn(move || {
                let mut rng = Rng(client);
                while !is_over.load(Ordering::Relaxed) {
                    let from = rng.below(8) as u16;
                    let (via, to) = ((from + 1) % 8, (from + 2 + rng.below(5) as u16) % 8);
                    let payment = [transfer(from, via, 7), transfer(via, to, 5)];
                    let ids = payment.map(|t| t.id);
                    sent.lock().unwrap().push(ids);
                    let mut transaction = Transaction::new();
                    transaction.transfer(payment[0]).transfer(payment[1]);
                    ledger.commit(transaction).unwrap();
                    confirmed.lock().unwrap().push(ids);
                }
            });
        }
        let mut backups = Vec::new();
        for n in 0..12 {
            thread::sleep(Duration::from_millis(30));
            // Some are the first one in their folder, and others bring one up to date.
            let dir = place.path(&format!("backup{}", n % 3));
            let before = confirmed.lock().unwrap().clone();
            let receipt = ledger.back_up(&dir).unwrap();
            let kept = place.path(&format!("kept{n}"));
            copy(&dir, &kept);
            backups.push((before, receipt, kept));
        }
        is_over.store(true, Ordering::Relaxed);
        backups
    });

    let sent = sent.into_inner().unwrap();
    for (n, (before, receipt, dir)) in backups.iter().enumerate() {
        assert_eq!(receipt.new_bytes == receipt.bytes, n < 3, "{receipt:?}");
        let backup = Backup::open(dir).unwrap();
        assert_eq!(backup.as_of(), receipt.as_of);
        let restored = place.restore(&backup);
        let has = |id| {
            let found = restored.posted_transfer(id).unwrap();
            assert_eq!(found, {
                let original = ledger.posted_transfer(id).unwrap();
                original.filter(|t| t.posted_at <= receipt.as_of)
            });
            found.is_some()
        };
        for ids in before {
            assert_eq!(ids.map(has), [true; 2]);
        }
        for ids in &sent {
            let [a, b] = ids.map(has);
            assert_eq!(a, b, "half a payment");
        }
        for n in 0..2 * SHARDS {
            let then = ledger.totals_at(account(n), receipt.as_of).unwrap();
            assert_eq!(restored.totals_at(account(n), u64::MAX).unwrap(), then);
        }
        restored.transfer(transfer(0, 5, 1)).unwrap();
    }
    assert!(backups.last().unwrap().0.len() > 100);
}

fn copy(from: &Path, to: &Path) {
    fs::create_dir(to).unwrap();
    for file in fs::read_dir(from).unwrap() {
        let file = file.unwrap();
        fs::copy(file.path(), to.join(file.file_name())).unwrap();
    }
}

#[test]
fn a_backup_can_be_restored_to_any_earlier_time() {
    let mut place = Place::new();
    let ledger = place.ledger();
    let mut history = Vec::new();
    for n in 0..60 {
        let t = transfer(n % 8, (n + 1 + n / 8) % 8, u128::from(n) + 1);
        // The next one would be a duplicate or go to itself.
        if t.debit != t.credit {
            let receipt = ledger.transfer(t).unwrap();
            history.push((receipt.posted_at, balances(&ledger)));
        }
    }
    let dir = place.path("backup");
    let as_of = ledger.back_up(&dir).unwrap().as_of;
    for (at, balances_then) in history.iter().step_by(6) {
        let backup = Backup::open(&dir).unwrap().until(*at).unwrap();
        let restored = place.restore(&backup);
        assert_eq!(balances(&restored), *balances_then);
        // A backup of the new one is another backup.
        let error = message(restored.back_up(&dir));
        assert!(error.contains("another database"), "{error}");
        restored.back_up(place.path(&format!("b{at}"))).unwrap();
    }
    let backup = Backup::open(&dir).unwrap();
    let error = message(backup.clone().until(as_of + 1));
    assert!(error.contains("only has what happened up to"), "{error}");
    // As text, times are cut to microseconds. This must still mean everything.
    let text = backup.as_of_text();
    assert_eq!(backup.clone().until_text(&text).unwrap().as_of(), as_of);
    assert!(message(backup.clone().until_text("yesterday-ish")).contains("invalid input"));
    // Before anything has happened, there is nothing.
    let empty = place.restore(&backup.until_text("2020-01-01 00:00:00+00").unwrap());
    assert_eq!(empty.account(account(1)).unwrap(), None);
}

#[test]
fn a_failed_attempt_does_not_hurt_the_backup_before() {
    let mut place = Place::new();
    let ledger = place.ledger();
    let dir = place.path("backup");
    ledger.transfer(transfer(0, 1, 10)).unwrap();
    ledger.back_up(&dir).unwrap();
    let before = balances(&ledger);
    // This is what an attempt leaves that ends in the middle.
    for shard in 0..SHARDS {
        let path = dir.join(format!("shard-{shard:05}.backup"));
        let mut bytes = fs::read(&path).unwrap();
        bytes.extend([shard as u8; 1_000]);
        fs::write(path, bytes).unwrap();
    }
    fs::write(dir.join("BACKUP.tmp"), "nothing").unwrap();
    let restored = place.restore(&Backup::open(&dir).unwrap());
    assert_eq!(balances(&restored), before);

    ledger.transfer(transfer(1, 2, 10)).unwrap();
    let receipt = ledger.back_up(&dir).unwrap();
    assert!(receipt.new_bytes < 1_000, "{receipt:?}");
    let restored = place.restore(&Backup::open(&dir).unwrap());
    assert_eq!(balances(&restored), balances(&ledger));

    // The first attempt can end like that, too.
    let first = place.path("first");
    fs::create_dir(&first).unwrap();
    fs::write(first.join("shard-00000.backup"), "a part").unwrap();
    assert!(message(Backup::open(&first)).contains("no complete backup"));
    ledger.back_up(&first).unwrap();
    let restored = place.restore(&Backup::open(&first).unwrap());
    assert_eq!(balances(&restored), balances(&ledger));
}

#[test]
fn a_backup_never_goes_to_the_wrong_place() {
    let place = Place::new();
    let ledger = place.ledger();
    let other = place.path("other");
    fs::create_dir(&other).unwrap();
    fs::write(other.join("letter.txt"), "Dear").unwrap();
    for (dir, reason) in [
        (other.clone(), "has other files, such as letter.txt"),
        (place.path("db"), "in the directory of the database"),
        (
            place.path("db").join("b"),
            "in the directory of the database",
        ),
        (place.path("missing").join("b"), "can't make"),
        (other.join("letter.txt"), "can't make"),
    ] {
        let error = message(ledger.back_up(&dir));
        assert!(error.contains(reason), "{error}");
    }
    assert_eq!(fs::read(other.join("letter.txt")).unwrap(), b"Dear");
    assert_eq!(fs::read_dir(&other).unwrap().count(), 1);
    assert!(!place.path("db").join("b").exists());

    let dir = place.path("backup");
    ledger.back_up(&dir).unwrap();
    let backup = Backup::open(&dir).unwrap();
    drop(ledger);
    let error = message(backup.restore(place.path("db")));
    assert!(error.contains("already holds a ledger"), "{error}");
    #[cfg(unix)]
    for path in [dir.join("BACKUP"), dir.join("shard-00000.backup"), dir] {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "{}", path.display());
    }
}

/// Neither files that are left over nor those of the last backup may lead somewhere else, or let others
/// read what is new.
#[cfg(unix)]
#[test]
fn links_and_open_files_in_the_folder_do_no_harm() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let mut place = Place::new();
    let ledger = place.ledger();
    let log = place.path("db").join("shard-00000.log");
    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    let dir = place.path("backup");
    let copies = [0, 1].map(|shard| dir.join(format!("shard-{shard:05}.backup")));
    let open = |path: &Path| fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();

    fs::create_dir(&dir).unwrap();
    symlink(&log, &copies[0]).unwrap();
    symlink(&log, dir.join("BACKUP.tmp")).unwrap();
    fs::write(&copies[1], "left over").unwrap();
    open(&copies[1]);
    let before = fs::read(&log).unwrap();
    ledger.back_up(&dir).unwrap();
    assert!(fs::read(&log).unwrap().starts_with(&before));
    assert_eq!(copies.each_ref().map(|path| mode(path)), [0o600; 2]);

    open(&copies[1]);
    ledger.transfer(transfer(0, 1, 5)).unwrap();
    ledger.back_up(&dir).unwrap();
    assert_eq!(mode(&copies[1]), 0o600);
    let restored = place.restore(&Backup::open(&dir).unwrap());
    assert_eq!(balances(&restored), balances(&ledger));

    fs::remove_file(&copies[0]).unwrap();
    symlink(&log, &copies[0]).unwrap();
    let before = fs::read(&log).unwrap();
    let error = message(ledger.back_up(&dir));
    assert!(error.contains("not a regular file"), "{error}");
    assert!(fs::read(&log).unwrap().starts_with(&before));
}

/// Somebody has put back old files of the database, and it went on from there.
#[test]
fn a_database_that_has_lost_something_can_not_replace_its_backup() {
    for more in [0, 1, 50] {
        let mut place = Place::new();
        drop(place.ledger());
        let logs: Vec<_> = (0..SHARDS)
            .map(|shard| place.path("db").join(format!("shard-{shard:05}.log")))
            .collect();
        let old: Vec<_> = logs.iter().map(|log| fs::read(log).unwrap()).collect();
        let dir = place.path("backup");
        let ledger = Ledger::open(place.path("db")).unwrap();
        for n in 0..8 {
            ledger.transfer(transfer(n, (n + 1) % 8, 3)).unwrap();
        }
        ledger.back_up(&dir).unwrap();
        let before = balances(&ledger);
        drop(ledger);

        for (log, bytes) in logs.iter().zip(old) {
            fs::write(log, bytes).unwrap();
            fs::remove_dir_all(log.with_extension("")).unwrap();
        }
        let ledger = Ledger::open(place.path("db")).unwrap();
        for n in 0..8 * more {
            ledger.transfer(transfer(n % 8, (n + 1) % 8, 4)).unwrap();
        }
        let error = message(ledger.back_up(&dir));
        assert!(error.contains("another folder"), "{error}");
        let restored = place.restore(&Backup::open(&dir).unwrap());
        assert_eq!(balances(&restored), before);
    }
}

#[test]
fn a_damaged_backup_is_refused() {
    let place = Place::new();
    let ledger = place.ledger();
    for n in 0..40 {
        ledger.transfer(transfer(n % 8, (n + 1) % 8, 3)).unwrap();
    }
    let good = place.path("good");
    ledger.back_up(&good).unwrap();
    let mut files: Vec<_> = fs::read_dir(&good)
        .unwrap()
        .map(|f| f.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "LOCK")
        .collect();
    files.sort();
    assert_eq!(files.len(), 1 + usize::from(SHARDS));
    let mut reasons = BTreeSet::new();
    for_seeds(120, |seed| {
        let mut rng = Rng(seed);
        let bad = TempDir::new_in(place.dir.path()).unwrap();
        let dir = bad.path().join("backup");
        copy(&good, &dir);
        let name = &files[rng.below(files.len())];
        let path = dir.join(name);
        let mut bytes = fs::read(&path).unwrap();
        match rng.below(4) {
            0 => bytes.truncate(rng.below(bytes.len())),
            1 => {
                let other = &files[rng.below(files.len())];
                if other == name {
                    return;
                }
                bytes = fs::read(good.join(other)).unwrap();
            }
            _ => {
                let at = rng.below(bytes.len());
                bytes[at] ^= 1 << rng.below(8);
            }
        }
        fs::write(&path, bytes).unwrap();
        let to = bad.path().join("db");
        let error = message(Backup::open(&dir).and_then(|b| b.restore(&to)));
        assert!(error.contains(&**name), "{name}: {error}");
        reasons.insert(error.rsplit(": ").next().unwrap().to_string());
        // Nobody can take what is there for a ledger, and another attempt works.
        assert!(matches!(Ledger::open(&to), Err(Error::NotFound(_))));
        Backup::open(&good).unwrap().restore(&to).unwrap();
        assert_eq!(balances(&Ledger::open(&to).unwrap()), balances(&ledger));
    });
    assert!(reasons.len() > 3, "{reasons:?}");
}

#[test]
fn a_backup_notices_damage_in_the_old_part_of_a_log() {
    let place = Place::new();
    let ledger = place.ledger();
    for n in 0..200 {
        ledger.transfer(transfer(n % 8, (n + 1) % 8, 3)).unwrap();
    }
    let log = place.path("db").join("shard-00001.log");
    let mut bytes = fs::read(&log).unwrap();
    bytes[1_000] ^= 1;
    fs::write(&log, bytes).unwrap();
    let error = message(ledger.back_up(place.path("backup")));
    assert!(
        error.contains("shard 1") && error.contains("damaged"),
        "{error}"
    );
}
