//! Tables and indexes that go away while others use them. What each statement answers is in
//! `tests/slt/drops.slt`, and crashes in the middle of a drop are in `src/sim/drops.rs`.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::{LITTLE_MEMORY, Rng, Server, simple, state};
use poneglyph::{Backup, Connection, Database, Value};

const TABLES: usize = 3;

/// Each table that is made has another default. So all rows of one must have the same, or some of them were
/// meant for a table that had the name before.
fn create(n: usize, life: i64) -> String {
    format!(
        "CREATE TABLE t{n} (id int PRIMARY KEY, life int NOT NULL DEFAULT {life}, name text UNIQUE)"
    )
}

/// Runs statements up to the first error, and returns its code.
fn run(connection: &mut Connection, statements: &[String]) -> Result<(), String> {
    for sql in statements {
        if let Err(e) = connection.run(sql) {
            let _ = connection.run("ROLLBACK");
            return Err(e.code.to_string());
        }
    }
    Ok(())
}

/// Counts the rows of a table, by looking at every one and through its index, if it has one just now.
fn check(connection: &mut Connection, n: usize) -> Result<i64, String> {
    let sql = format!(
        "SELECT count(*), count(b.id), min(a.life), max(a.life) FROM t{n} a
         LEFT JOIN t{n} b ON b.life = a.life AND b.id = a.id"
    );
    let row = connection.run(&sql).map_err(|e| e.code.to_string())?.rows;
    assert_eq!(row[0][0], row[0][1], "{sql}");
    assert_eq!(row[0][2], row[0][3], "rows of two tables: {row:?}");
    // The constraint has an index as well.
    let sql = format!("SELECT count(*) FROM t{n} WHERE name >= ''");
    connection.run(&sql).map_err(|e| e.code.to_string())?;
    match row[0][0] {
        Value::Int(count) => Ok(count),
        ref other => panic!("{other:?}"),
    }
}

/// What a client that knows nothing of the others does. It must be an answer that makes sense.
fn step(connection: &mut Connection, rng: &mut Rng, lives: &AtomicI64) -> (bool, i64) {
    let (n, other) = (rng.below(TABLES), rng.below(TABLES));
    let id = rng.below(200);
    let life = lives.fetch_add(1, Ordering::Relaxed);
    let (mut dropped, mut count) = (false, 0);
    let result = match rng.below(40) {
        0..=2 => run(connection, &[create(n, life)]),
        3 => {
            let result = run(connection, &[format!("DROP TABLE t{n}")]);
            dropped = result.is_ok();
            result
        }
        4 => run(
            connection,
            &[format!("DROP TABLE IF EXISTS t{n}, t{other}")],
        ),
        5 => {
            let sql = ["BEGIN".into(), format!("DROP TABLE t{n}"), create(n, life)];
            let result = run(connection, &sql).and_then(|()| run(connection, &["COMMIT".into()]));
            dropped = result.is_ok();
            result
        }
        6 => {
            let life = format!("ALTER TABLE t{n} ALTER COLUMN life SET DEFAULT {life}");
            let sql = ["BEGIN".into(), format!("TRUNCATE t{n}"), life];
            let result = run(connection, &sql).and_then(|()| run(connection, &["COMMIT".into()]));
            dropped = result.is_ok();
            result
        }
        7 | 39 => {
            let sql = format!("CREATE INDEX IF NOT EXISTS i{n} ON t{n} (life, id)");
            run(connection, &[sql])
        }
        8 => run(
            connection,
            &[format!("DROP INDEX IF EXISTS i{n}, i{other}")],
        ),
        9..=12 => {
            let sql = format!("UPDATE t{n} SET name = name || '+' WHERE id = {id}");
            run(connection, &[sql])
        }
        13 | 14 => run(connection, &[format!("DELETE FROM t{n} WHERE id = {id}")]),
        15..=20 => check(connection, n).map(|rows| count = rows),
        // Usually on two shards, and in two tables.
        21..=24 => {
            let insert = |n| format!("INSERT INTO t{n} (id) VALUES ({id}), ({})", id + 1);
            let sql = ["BEGIN".into(), insert(n), insert(other), "COMMIT".into()];
            run(connection, &sql)
        }
        _ => {
            let sql = format!("INSERT INTO t{n} (id, name) VALUES ({id}, 'name {id}')");
            run(connection, &[sql])
        }
    };
    if let Err(code) = result {
        let known = ["23505", "40001", "42P01", "42P07"];
        assert!(known.contains(&&*code), "{code}");
    }
    (dropped, count)
}

/// Rows never get into a table that was made after theirs was dropped, also if the database stops in the
/// middle of it all.
#[test]
fn tables_come_and_go_while_clients_use_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    drop(Database::create(&path, 4).unwrap());
    let open = |path: &Path| Arc::new(Database::open_with_memory(path, LITTLE_MEMORY).unwrap());
    let (dropped, found) = (AtomicUsize::new(0), AtomicI64::new(0));
    let lives = AtomicI64::new(1);
    let contents = |database: &Arc<Database>| {
        let mut connection = database.connect().unwrap();
        let mut all = Vec::new();
        for n in 0..TABLES {
            let _ = check(&mut connection, n);
            let rows = connection.run(&format!("SELECT * FROM t{n} ORDER BY id"));
            all.push(rows.map(|r| r.rows).map_err(|e| e.code.to_string()));
        }
        all
    };
    let rounds = 5 * common::scale();
    for round in 0..rounds {
        let database = open(&path);
        let is_over = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for client in 0..4 {
                let mut connection = database.connect().unwrap();
                let (is_over, dropped, found, lives) = (&is_over, &dropped, &found, &lives);
                scope.spawn(move || {
                    let mut rng = Rng(common::first_seed() + round * 10 + client);
                    while !is_over.load(Ordering::Relaxed) {
                        let (has_dropped, count) = step(&mut connection, &mut rng, lives);
                        dropped.fetch_add(has_dropped as usize, Ordering::Relaxed);
                        found.fetch_add(count, Ordering::Relaxed);
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(600));
            // On a busy machine it takes longer until enough has happened for this to mean something.
            let share = |all: usize| all * (round as usize + 1) / rounds as usize;
            let started = Instant::now();
            while started.elapsed() < Duration::from_secs(20)
                && (dropped.load(Ordering::Relaxed) <= share(21)
                    || found.load(Ordering::Relaxed) <= share(1_001) as i64)
            {
                std::thread::sleep(Duration::from_millis(20));
            }
            is_over.store(true, Ordering::Relaxed);
        });
        let before = contents(&database);
        drop(database);
        assert_eq!(contents(&open(&path)), before);
    }
    let (dropped, found) = (dropped.into_inner(), found.into_inner());
    println!("{dropped} tables dropped, {found} rows found");
    assert!(dropped > 20 && found > 1_000);

    let database = open(&path);
    database.back_up(dir.path().join("backup")).unwrap();
    let copy = dir.path().join("copy");
    let backup = Backup::open(dir.path().join("backup")).unwrap();
    backup.restore(&copy).unwrap();
    assert_eq!(contents(&open(&copy)), contents(&database));
}

/// `TRUNCATE` leaves no row that refers to one that is gone, and keeps the numbers of columns, also for the next start.
#[test]
fn tables_are_emptied_while_clients_use_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let database = Arc::new(Database::create(&path, 4).unwrap());
    let mut connection = database.connect().unwrap();
    for sql in [
        "CREATE TABLE p (id int PRIMARY KEY)",
        "CREATE TABLE c (id serial PRIMARY KEY, p int NOT NULL REFERENCES p)",
        "CREATE INDEX c_p ON c (p)",
    ] {
        connection.run(sql).unwrap();
    }
    let (emptied, added) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let is_over = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for client in 0..4 {
            let mut connection = database.connect().unwrap();
            let (is_over, emptied, added) = (&is_over, &emptied, &added);
            scope.spawn(move || {
                let mut rng = Rng(common::first_seed() + client);
                while !is_over.load(Ordering::Relaxed) {
                    let id = rng.below(10);
                    let (sql, done) = match rng.below(40) {
                        0 => ("TRUNCATE p CASCADE".into(), Some(emptied)),
                        1 => ("TRUNCATE c, p".into(), Some(emptied)),
                        2 => ("TRUNCATE c".into(), Some(emptied)),
                        3 => (format!("DELETE FROM p WHERE id = {id}"), None),
                        4..15 => (
                            format!("INSERT INTO p VALUES ({id}) ON CONFLICT DO NOTHING"),
                            None,
                        ),
                        _ => (format!("INSERT INTO c (p) VALUES ({id})"), Some(added)),
                    };
                    match (run(&mut connection, &[sql]), done) {
                        (Ok(()), Some(done)) => {
                            done.fetch_add(1, Ordering::Relaxed);
                        }
                        (Ok(()), None) => {}
                        (Err(code), _) => assert!(["23503", "40001"].contains(&&*code), "{code}"),
                    }
                }
            });
        }
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(20)
            && (emptied.load(Ordering::Relaxed) < 50 || added.load(Ordering::Relaxed) < 200)
        {
            std::thread::sleep(Duration::from_millis(20));
        }
        is_over.store(true, Ordering::Relaxed);
    });
    println!("{emptied:?} times emptied, {added:?} rows added");
    assert!(emptied.into_inner() >= 50 && added.into_inner() >= 200);
    let number =
        |connection: &mut Connection, sql: &str| match connection.run(sql).unwrap().rows[0][0] {
            Value::Int(n) => n,
            ref other => panic!("{other:?}"),
        };
    let orphans = "SELECT count(*) FROM c WHERE NOT EXISTS (SELECT 1 FROM p WHERE p.id = c.p)";
    assert_eq!(number(&mut connection, orphans), 0);
    connection.run("TRUNCATE p, c").unwrap();
    connection.run("INSERT INTO p VALUES (1)").unwrap();
    let insert = "INSERT INTO c (p) VALUES (1) RETURNING id";
    let last = number(&mut connection, insert);
    drop(connection);
    drop(database);
    // The definition of the sequence is an older one than that of its table.
    let mut connection = Arc::new(Database::open(&path).unwrap()).connect().unwrap();
    assert!(number(&mut connection, insert) > last);
    connection.run("TRUNCATE c RESTART IDENTITY").unwrap();
    assert_eq!(number(&mut connection, insert), 1);
}

/// Somebody drops the wrong table, and gets it back from a backup that was made after that.
#[test]
fn a_backup_brings_a_dropped_table_back() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::create(dir.path().join("db"), 3).unwrap();
    let database = Arc::new(database);
    let mut connection = database.connect().unwrap();
    connection.run(&create(0, 7)).unwrap();
    connection.run("CREATE INDEX i0 ON t0 (life, id)").unwrap();
    let rows = (0..500).map(|id| format!("({id}, 'name {id}')"));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let sql = format!("INSERT INTO t0 (id, name) VALUES {rows}");
    connection.run(&sql).unwrap();
    let backup = dir.path().join("backup");
    let before = database.back_up(&backup).unwrap().as_of;
    connection.run("DROP TABLE t0").unwrap();
    database.back_up(&backup).unwrap();

    let backup = Backup::open(&backup).unwrap();
    let restore = |backup: Backup, name: &str| {
        let path = dir.path().join(name);
        backup.restore(&path).unwrap();
        let database = Arc::new(Database::open(path).unwrap());
        check(&mut database.connect().unwrap(), 0)
    };
    assert_eq!(restore(backup.clone(), "after"), Err("42P01".into()));
    assert_eq!(restore(backup.until(before).unwrap(), "before"), Ok(500));
}

/// Drivers keep prepared statements for as long as a connection lives.
#[tokio::test(flavor = "multi_thread")]
async fn prepared_statements_find_the_new_table() {
    let server = Server::start(3);
    let (one, two) = (server.connect().await, server.connect().await);
    let run = async |sql: &str| two.batch_execute(sql).await.unwrap();
    run("CREATE TABLE notes (id int PRIMARY KEY, n int DEFAULT 1); CREATE INDEX i ON notes (n)")
        .await;
    let insert = one.prepare("INSERT INTO notes (id) VALUES ($1)");
    let insert = insert.await.unwrap();
    let select = one.prepare("SELECT id, n FROM notes WHERE n = $1");
    let select = select.await.unwrap();
    let find = async |n: i32| {
        let rows = one.query(&select, &[&n]).await;
        rows.map(|rows| {
            rows.iter()
                .map(|r| (r.get(0), r.get(1)))
                .collect::<Vec<(i32, i32)>>()
        })
        .map_err(|e| state(&e))
    };
    one.execute(&insert, &[&5]).await.unwrap();
    assert_eq!(find(1).await, Ok(vec![(5, 1)]));
    // The plan used the index.
    run("DROP INDEX i").await;
    assert_eq!(find(1).await, Ok(vec![(5, 1)]));

    run("DROP TABLE notes").await;
    assert_eq!(find(1).await, Err("42P01".into()));
    let error = one.execute(&insert, &[&6]).await.unwrap_err();
    assert_eq!(state(&error), "42P01");

    // The columns have changed places.
    run("CREATE TABLE notes (n int DEFAULT 2, id int PRIMARY KEY)").await;
    one.execute(&insert, &[&7]).await.unwrap();
    assert_eq!(find(2).await, Ok(vec![(7, 2)]));

    // Now the driver would misread the rows.
    run("DROP TABLE notes; CREATE TABLE notes (id bigint PRIMARY KEY, n int DEFAULT 3)").await;
    assert_eq!(find(3).await, Err("0A000".into()));

    // A transaction that has begun to change the old table can't go on with the new one.
    one.batch_execute("BEGIN; INSERT INTO notes VALUES (1)")
        .await
        .unwrap();
    run("DROP TABLE notes; CREATE TABLE notes (id int PRIMARY KEY, n int DEFAULT 4)").await;
    let error = one.batch_execute("COMMIT").await.unwrap_err();
    assert_eq!(state(&error), "40001");
    assert_eq!(simple(&one, "SELECT * FROM notes").await.unwrap().1, 0);
}

/// Making a unique index waits for nobody, so the table can be emptied meanwhile, or the index dropped.
#[test]
fn a_unique_index_is_made_while_its_table_is_emptied() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 2).unwrap());
    let mut connection = database.connect().unwrap();
    connection.run("CREATE TABLE t (n int)").unwrap();
    let is_over = AtomicBool::new(false);
    let results = std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut connection = database.connect().unwrap();
            let fill = "INSERT INTO t SELECT * FROM generate_series(1, 500)";
            while !is_over.load(Ordering::Relaxed) {
                // The table can change between its two statements.
                let _ = run(&mut connection, &["TRUNCATE t".into()]);
                let _ = run(&mut connection, &[fill.into()]);
            }
        });
        let started = Instant::now();
        let results = (0..30).map(|_| {
            let made = connection.run("CREATE UNIQUE INDEX one ON t (n)");
            let made = made.map_err(|e| e.to_string());
            // The table can be emptied at this moment.
            let twice = loop {
                let insert = "INSERT INTO t VALUES (1000), (1000)";
                match run(&mut connection, &[insert.into()]) {
                    Err(code) if code == "40001" && started.elapsed() < Duration::from_secs(60) => {
                    }
                    result => break result,
                }
            };
            let dropped = connection.run("DROP INDEX one").map_err(|e| e.to_string());
            (made.map(drop), twice, dropped.map(drop))
        });
        let results: Vec<_> = results.collect();
        is_over.store(true, Ordering::Relaxed);
        (results, started.elapsed())
    });
    for result in results.0 {
        assert_eq!(result, (Ok(()), Err("23505".into()), Ok(())));
    }
    assert!(results.1 < Duration::from_secs(60), "{:?}", results.1);
}

/// `TRUNCATE` makes the table again as it is then, and not as it was before somebody else altered it.
#[test]
fn emptying_a_table_undoes_no_change_of_it() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 1).unwrap());
    let mut connection = database.connect().unwrap();
    connection.run("CREATE TABLE t (a int, b int)").unwrap();
    let is_over = AtomicBool::new(false);
    let wrong = std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                let mut connection = database.connect().unwrap();
                while !is_over.load(Ordering::Relaxed) {
                    let _ = run(&mut connection, &["TRUNCATE t".into()]);
                }
            });
        }
        // A panic here would leave the others running for ever.
        let (mut wrong, mut compared, mut errors) = (Vec::new(), 0, Vec::new());
        for n in 0..300 {
            let alter = format!("ALTER TABLE t ALTER COLUMN b SET DEFAULT {n}");
            // There can be so many others that it gives up.
            if let Err(code) = run(&mut connection, &[alter]) {
                errors.push(code);
                continue;
            }
            let insert = "INSERT INTO t (a) VALUES (1) RETURNING b";
            match connection.run(insert) {
                Ok(done) => {
                    compared += 1;
                    if done.rows[0][0] != Value::Int(n) {
                        wrong.push(n);
                    }
                }
                Err(e) => errors.push(e.code.to_string()),
            }
        }
        is_over.store(true, Ordering::Relaxed);
        errors.retain(|code| code != "40001");
        (wrong, compared, errors)
    });
    assert_eq!((wrong.0, wrong.2), (vec![], vec![]));
    assert!(wrong.1 > 50, "{}", wrong.1);
}

/// Transactions that make tables and fill them don't get in each other's way, though each table has a number that nobody
/// else may have.
#[test]
fn tables_are_made_and_filled_at_the_same_time() {
    let dir = tempfile::TempDir::new().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 3).unwrap());
    let failures = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for client in 0..6 {
            let (database, failures) = (&database, &failures);
            scope.spawn(move || {
                let mut connection = database.connect().unwrap();
                for round in 0..20 {
                    let name = format!("t{client}_{round}");
                    let make = [
                        "BEGIN".into(),
                        format!("CREATE TABLE {name} (id serial PRIMARY KEY, n int UNIQUE)"),
                        format!("CREATE TABLE {name}_b (id int REFERENCES {name}, n int)"),
                        format!("INSERT INTO {name} (n) SELECT * FROM generate_series(1, 5)"),
                        format!("INSERT INTO {name}_b SELECT id, {client} FROM {name}"),
                        "COMMIT".into(),
                    ];
                    while let Err(code) = run(&mut connection, &make) {
                        assert_eq!(code, "40001");
                        failures.fetch_add(1, Ordering::Relaxed);
                    }
                    let insert = format!("INSERT INTO {name} (n) VALUES (6) RETURNING id");
                    let id = connection.run(&insert).unwrap().rows;
                    assert_eq!(id, [[Value::Int(6)]]);
                    let sum = format!(
                        "SELECT count(*), sum(a.n), min(b.n), max(b.n) FROM {name} a JOIN {name}_b b USING (id)"
                    );
                    let sum = connection.run(&sum).unwrap().rows;
                    let wanted = [5, 15, client, client].map(Value::Int);
                    assert_eq!(sum, [wanted]);
                }
            });
        }
    });
    let failures = failures.into_inner();
    assert!(failures < 12, "{failures} of 120 had to run again");
}
