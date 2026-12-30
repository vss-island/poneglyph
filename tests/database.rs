//! The public API on real files.

mod common;

use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use common::book::{Book, Paid, Transfer, id};
use poneglyph::*;

fn transfer(n: u64, debit: Uuid, credit: Uuid, amount: i64) -> Transfer {
    Transfer {
        id: id(n as u16, n),
        debit,
        credit,
        amount,
    }
}

fn create(dir: &Path, shards: u16) -> Arc<Database> {
    Arc::new(Database::create(dir, shards).unwrap())
}

fn open(dir: &Path) -> Arc<Database> {
    Arc::new(Database::open(dir).unwrap())
}

fn code(result: Result<Rows, SqlError>) -> String {
    match result {
        Err(e) => e.code.into(),
        Ok(rows) => panic!("expected an error, not {rows:?}"),
    }
}

#[test]
fn a_connection_runs_scripts_and_statements() {
    let dir = tempfile::tempdir().unwrap();
    let database = create(dir.path(), 3);
    assert_eq!(database.shard_count(), 3);
    let mut a = database.connect().unwrap();
    let mut b = database.connect().unwrap();
    // The last statement gives the result.
    let script = "CREATE TABLE t (id int PRIMARY KEY, n numeric, s text);
                  INSERT INTO t VALUES (1, 1.50, 'one'), (2, 2, NULL)";
    assert_eq!(a.run(script).unwrap().count, 2);
    assert_eq!(a.run("").unwrap(), Rows::default());
    let sql = "SELECT id, n AS amount, s FROM t WHERE id = $1 OR s = $2 ORDER BY id";
    let rows = b.query(sql, &[Value::Int(2), "one".into()]).unwrap();
    assert_eq!(rows.columns, ["id", "amount", "s"]);
    assert_eq!(rows.count, 2);
    let text: Vec<_> = rows.rows.iter().flatten().map(Value::to_string).collect();
    assert_eq!(text[..5], ["1", "1.50", "one", "2", "2"]);
    assert_eq!(rows.rows[1][2], Value::Null);

    // Values become the type that the statement needs, if they can.
    let update = "UPDATE t SET n = $1 WHERE id = $2 RETURNING n";
    for n in [Value::Int(7), "7".into()] {
        let rows = a.query(update, &[n, "2".into()]).unwrap().rows;
        assert_eq!(rows[0][0].to_string(), "7");
    }
    assert_eq!(code(a.query(update, &[Value::Int(1)])), "08P01");
    assert_eq!(
        code(a.query(update, &[Value::Bool(true), Value::Int(1)])),
        "42804"
    );
    let large = [Value::Int(1), Value::Int(1 << 40)];
    assert_eq!(code(a.query(update, &large)), "22003");
    assert_eq!(code(a.query(update, &["x".into(), "1".into()])), "22P02");
    // Neither are values that SQL doesn't have.
    let huge = Value::Numeric("1e1000000".parse().unwrap());
    assert_eq!(code(a.query(update, &[huge, Value::Int(1)])), "22003");
    let zero = "UPDATE t SET s = $1";
    assert_eq!(code(a.query(zero, &["a\0b".into()])), "22P02");
    let time = "SELECT 1 WHERE $1 < now()";
    assert_eq!(
        code(a.query(time, &[Value::Timestamptz(i64::MAX - 1)])),
        "22008"
    );
    // A parameter is never SQL.
    let evil = Value::from("x'; DELETE FROM t; --");
    assert_eq!(
        b.query("SELECT * FROM t WHERE s = $1", &[evil])
            .unwrap()
            .count,
        0
    );

    // A transaction is only seen after COMMIT, and an error in between ends it.
    a.run("BEGIN; DELETE FROM t WHERE id = 1").unwrap();
    assert_eq!(b.run("SELECT * FROM t").unwrap().count, 2);
    a.run("COMMIT").unwrap();
    assert_eq!(b.run("SELECT * FROM t").unwrap().count, 1);
    a.run("BEGIN; DELETE FROM t").unwrap();
    assert_eq!(code(a.query("SELECT 1 / $1", &[Value::Int(0)])), "22012");
    assert_eq!(code(a.run("SELECT 1")), "25P02");
    a.run("COMMIT").unwrap();
    a.run("BEGIN; DELETE FROM t").unwrap();
    drop(a);
    assert_eq!(b.run("SELECT * FROM t").unwrap().count, 1);
}

/// The rows of a `COPY` would need a client, so nothing of it may happen.
#[test]
fn a_refused_copy_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut client = create(dir.path(), 2).connect().unwrap();
    client
        .run("CREATE TABLE t (a int PRIMARY KEY); INSERT INTO t VALUES (1), (2)")
        .unwrap();
    let delete = "COPY (DELETE FROM t RETURNING a) TO STDOUT";
    assert_eq!(code(client.run(delete)), "0A000");
    assert_eq!(code(client.query(delete, &[])), "0A000");
    assert_eq!(code(client.run("COPY t FROM STDIN")), "0A000");
    let count = client.query("SELECT count(*) FROM t", &[]).unwrap();
    assert_eq!(count.rows[0][0], Value::Int(2));
}

/// The caller's thread may have little stack space, and may be one of an async runtime.
#[tokio::test]
async fn a_connection_works_on_any_thread() {
    let dir = tempfile::tempdir().unwrap();
    let database = create(dir.path(), 2);
    let mut client = database.connect().unwrap();
    client.run("CREATE TABLE t (id int PRIMARY KEY)").unwrap();
    let deep = format!("SELECT {}1", "1 + ".repeat(400));
    let small = thread::Builder::new().stack_size(64 << 10);
    let work = move || client.run(&deep).unwrap().rows;
    let rows = small.spawn(work).unwrap().join().unwrap();
    assert_eq!(rows, [[Value::Int(401)]]);
}

/// The conditions of `CHECK` are parsed again whenever a database is opened. Whoever opens it may have little stack
/// space, and the server's main thread has 8 MiB.
#[test]
fn a_database_with_deep_checks_opens_again() {
    let dir = tempfile::tempdir().unwrap();
    let database = create(dir.path(), 2);
    let mut client = database.connect().unwrap();
    let parentheses = format!("{}n{}", "(".repeat(280), ")".repeat(280));
    let casts = format!("n{}", "::int".repeat(980));
    let table = format!(
        "CREATE TABLE t (n int PRIMARY KEY, CHECK ({parentheses} > 0), CHECK ({casts} < 9))"
    );
    client.run(&table).unwrap();
    drop((client, database));

    let path = dir.path().to_path_buf();
    let small = thread::Builder::new().stack_size(256 << 10);
    let database = small.spawn(move || open(&path)).unwrap().join().unwrap();
    let mut client = database.connect().unwrap();
    client.run("INSERT INTO t VALUES (1)").unwrap();
    for n in [0, 9] {
        let insert = format!("INSERT INTO t VALUES ({n})");
        assert_eq!(code(client.run(&insert)), "23514");
    }
}

#[test]
fn payments_survive_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let mut book = Book::new(&create(dir.path(), 4));
    book.create();
    for id in [id(0, 1), id(0, 2), id(3, 1)] {
        book.open_account(id, None);
    }
    let local = transfer(1, id(0, 1), id(0, 2), 30);
    let cross = transfer(2, id(0, 1), id(3, 1), 12);
    assert_eq!([local, cross].map(|t| book.pay(t)), [Paid::Now; 2]);
    drop(book); // Possibly before every shard has made its part.

    let mut book = Book::new(&open(dir.path()));
    assert_eq!(book.balance(id(3, 1)), (0, 12));
    assert_eq!([local, cross].map(|t| book.pay(t)), [Paid::Before; 2]);
    assert_eq!(book.balance(id(0, 1)), (42, 0));
    assert_eq!(book.transfers().unwrap()[&cross.id], cross);
    book.check();
}

#[test]
fn a_transaction_is_made_as_a_whole_or_not_at_all() {
    let dir = tempfile::tempdir().unwrap();
    let mut book = Book::new(&create(dir.path(), 4));
    book.create();
    let (bank, wallet, shop) = (id(0, 1), id(1, 1), id(2, 1));
    book.open_account(bank, None);
    book.open_account(wallet, Some(0));
    book.open_account(shop, None);
    let spend = |amount| {
        [
            transfer(1, bank, wallet, 100),
            transfer(2, wallet, shop, amount),
        ]
    };
    assert_eq!(book.try_pay(&spend(101)), Ok(Paid::TooLittle(wallet)));
    assert!(book.transfers().unwrap().is_empty());
    assert_eq!(book.try_pay(&spend(60)), Ok(Paid::Now));
    // Every read after the answer sees all of it, on every shard.
    let balances = [bank, wallet, shop].map(|id| book.balance(id));
    assert_eq!(balances, [(100, 0), (60, 100), (0, 60)]);
    assert_eq!(book.try_pay(&spend(60)), Ok(Paid::Before));
    // Only one of these is new.
    let half = [transfer(1, bank, wallet, 100), transfer(3, bank, shop, 1)];
    assert_eq!(book.try_pay(&half), Ok(Paid::Before));
    assert_eq!(book.transfers().unwrap().len(), 2);
    book.check();
}

#[test]
fn a_transaction_can_be_large_but_not_too_large() {
    let dir = tempfile::tempdir().unwrap();
    let database = create(dir.path(), 3);
    let mut client = database.connect().unwrap();
    client
        .run("CREATE TABLE t (id uuid PRIMARY KEY, s text)")
        .unwrap();
    let insert = |count: u64, text: &str| {
        let rows = (0..count).map(|n| format!("('{}', '{text}')", id(n as u16, n)));
        let statements = rows.collect::<Vec<_>>();
        let statements = statements.chunks(1_000);
        let statements = statements.map(|rows| format!("INSERT INTO t VALUES {}", rows.join(",")));
        statements.collect::<Vec<_>>().join(";")
    };
    assert_eq!(
        code(client.run(&insert(20_000, &"text ".repeat(300)))),
        "54000"
    );
    assert_eq!(client.run("SELECT * FROM t").unwrap().count, 0);
    client.run(&insert(50_000, "some text to fill it")).unwrap();
    drop((client, database));
    let mut client = open(dir.path()).connect().unwrap();
    assert_eq!(client.run("SELECT * FROM t").unwrap().count, 50_000);
}

#[test]
fn concurrent_retries_and_a_busy_account_stay_correct() {
    const THREADS: usize = 8;
    const EACH: u64 = 60;
    let dir = tempfile::tempdir().unwrap();
    let database = create(dir.path(), 4);
    let mut book = Book::new(&database);
    book.create();
    let (bank, busy) = (id(0, 2), id(0, 1));
    book.open_account(bank, None);
    book.open_account(busy, Some(0));
    for shard in 0..4 {
        book.open_account(id(shard, 7), None);
    }
    // Enough for half of the distinct transfers below.
    let funds = EACH as i64 / 2;
    book.pay(transfer(0, bank, busy, funds));

    // Every thread sends the same transfers, so each one arrives eight times.
    let new: usize = thread::scope(|s| {
        let threads: Vec<_> = (0..THREADS)
            .map(|_| {
                s.spawn(|| {
                    let mut book = Book::new(&database);
                    let transfers = (1..=EACH).map(|n| transfer(n, busy, id(n as u16 % 4, 7), 1));
                    let results = transfers.map(|t| book.pay(t));
                    results.filter(|paid| *paid == Paid::Now).count()
                })
            })
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).sum()
    });
    assert_eq!(new as i64, funds);
    assert_eq!(book.balance(busy), (funds, funds));
    book.check();
}

#[test]
fn files_that_are_wrong_are_refused_and_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    assert!(matches!(Database::open(path), Err(Error::NotFound(_))));
    assert!(matches!(
        Database::create(path, 0),
        Err(Error::InvalidShardCount)
    ));
    let database = Database::create(path, 2).unwrap();
    assert!(matches!(Database::open(path), Err(Error::Locked(_))));
    let sql = "CREATE TABLE t (id uuid PRIMARY KEY)";
    let database = Arc::new(database);
    let mut client = database.connect().unwrap();
    client.run(sql).unwrap();
    let insert = "INSERT INTO t VALUES ($1)";
    client.query(insert, &[Value::Uuid(id(1, 1))]).unwrap();
    drop((client, database));
    assert!(matches!(
        Database::create(path, 2),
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
        let result = Database::open(copy.path());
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

    // Without its manifest, a database with history must not be created over.
    fs::remove_file(path.join("MANIFEST")).unwrap();
    let read = |shard| fs::read(path.join(format!("shard-0000{shard}.log"))).unwrap();
    // The first shard that it looks at has nothing.
    let first = fs::OpenOptions::new()
        .write(true)
        .open(path.join("shard-00000.log"))
        .unwrap();
    first.set_len(36).unwrap();
    let before = [read(0), read(1)];
    for shard_count in [1, 2] {
        let result = Database::create(path, shard_count);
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
    const ACCOUNTS: usize = 10;
    const COUNT: usize = 150_000;
    let dir = tempfile::tempdir().unwrap();
    drop(create(dir.path(), 1));
    let open = |dir: &Path| {
        let database = Database::open_with_memory(dir, 1 << 20);
        database.map(Arc::new)
    };
    let database = open(dir.path()).unwrap();
    let mut client = database.connect().unwrap();
    let sql = "CREATE TABLE entries (
                   account int, n bigint, amount bigint, balance bigint, PRIMARY KEY (account, n)
               )";
    client.run(sql).unwrap();
    let mut balances = [0; ACCOUNTS];
    let mut checkpoints = Vec::new();
    let all: Vec<_> = (0..COUNT).collect();
    for batch in all.chunks(5_000) {
        let rows = batch.iter().map(|n| {
            let (account, amount) = ((n + n / 10) % ACCOUNTS, (n % 7) as i64 - 2);
            balances[account] += amount;
            format!("({account}, {n}, {amount}, {})", balances[account])
        });
        let rows = rows.collect::<Vec<_>>().join(", ");
        client
            .run(&format!("INSERT INTO entries VALUES {rows}"))
            .unwrap();
        checkpoints.push((*batch.last().unwrap(), balances));
    }
    let check = |database: &Arc<Database>| {
        let mut client = database.connect().unwrap();
        for (last, balances) in &checkpoints {
            for (account, balance) in balances.iter().enumerate() {
                let sql = "SELECT balance FROM entries WHERE account = $1 AND n <= $2
                           ORDER BY n DESC LIMIT 1";
                let params = [account, *last].map(|n| Value::Int(n as i64));
                let rows = client.query(sql, &params).unwrap().rows;
                assert_eq!(rows, [[Value::Int(*balance)]]);
            }
        }
        let sums = client.run("SELECT account, CAST(sum(amount) AS bigint), count(*) FROM entries GROUP BY account ORDER BY account");
        let counts = [COUNT / ACCOUNTS; ACCOUNTS];
        let want = balances.iter().zip(counts).enumerate();
        let want: Vec<_> = want
            .map(|(account, (sum, count))| [account as i64, *sum, count as i64].map(Value::Int))
            .collect();
        assert_eq!(sums.unwrap().rows, want);
    };
    check(&database);
    drop((client, database));
    let store = dir.path().join("shard-00000");
    assert!(!runs(&store).is_empty());
    check(&open(dir.path()).unwrap());

    // The store can always be made again from the log.
    fs::remove_dir_all(&store).unwrap();
    let database = open(dir.path()).unwrap();
    check(&database);
    // A file that is still being written would be removed at the next start.
    let mut files = Vec::new();
    while files != runs(&store) {
        files = runs(&store);
        thread::sleep(Duration::from_millis(100));
    }
    drop(database);

    // A damaged one is noticed, and the error says what to do.
    let (name, _) = runs(&store).pop().unwrap();
    let mut bytes = fs::read(store.join(&name)).unwrap();
    let end = bytes.len() - 10;
    bytes[end] ^= 1;
    fs::write(store.join(&name), bytes).unwrap();
    match open(dir.path()).map(drop) {
        Err(Error::Corrupt { path, detail }) => {
            assert_eq!(path, store);
            assert!(detail.contains(&name) && detail.contains("from the log"));
        }
        other => panic!("{other:?}"),
    }

    // A log that lost its end doesn't match the store any more.
    fs::remove_dir_all(&store).unwrap();
    drop(open(dir.path()).unwrap());
    let log = dir.path().join("shard-00000.log");
    let file = fs::OpenOptions::new().write(true).open(&log).unwrap();
    file.set_len(5_000).unwrap();
    match open(dir.path()).map(drop) {
        Err(Error::Corrupt { path, .. }) => assert_eq!(path, log),
        other => panic!("{other:?}"),
    }
}

/// A process that starts another one shares its open files with it for a moment. The lock must not
/// stay for that long after the database is closed.
#[test]
fn a_closed_database_opens_at_once_while_the_process_starts_others() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    drop(Database::create(&path, 1).unwrap());
    let is_done = AtomicBool::new(false);
    thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                while !is_done.load(Ordering::Relaxed) {
                    let me = env!("CARGO_BIN_EXE_poneglyph");
                    let help = Command::new(me).arg("--help").output();
                    assert!(help.unwrap().status.success());
                }
            });
        }
        let failed = (0..300).find_map(|_| Database::open(&path).err());
        is_done.store(true, Ordering::Relaxed);
        assert!(failed.is_none(), "{failed:?}");
    });
}
