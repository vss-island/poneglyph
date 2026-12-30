//! Tables that are altered while others use them. What each statement answers is in `tests/slt/alters.slt`,
//! random changes are compared with Postgres in `tests/postgres/alters.rs`, and crashes in the middle of a change
//! are in `src/sim/drops.rs`.

mod common;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{LITTLE_MEMORY, Rng, Server, simple, state};
use poneglyph::{Backup, Connection, Database, Value};

const TABLES: usize = 2;

/// Runs statements up to the first error, and returns its code, or the rows of the last one.
fn run<S: AsRef<str>>(
    connection: &mut Connection,
    statements: &[S],
) -> Result<Vec<Vec<Value>>, String> {
    let mut rows = Vec::new();
    for sql in statements {
        match connection.run(sql.as_ref()) {
            Ok(result) => rows = result.rows,
            Err(e) => {
                let _ = connection.run("ROLLBACK");
                assert!(!e.code.starts_with("XX"), "{sql}: {e}", sql = sql.as_ref());
                return Err(e.code.to_string());
            }
        }
    }
    Ok(rows)
}

fn int(value: &Value) -> i64 {
    match value {
        Value::Int(n) => *n,
        other => panic!("{other:?}"),
    }
}

/// How many times the default of each table was changed, or somebody has begun to.
#[derive(Default)]
struct Defaults {
    confirmed: [AtomicI64; TABLES],
    begun: [AtomicI64; TABLES],
    changing: [Mutex<()>; TABLES],
}

impl Defaults {
    fn change(&self, connection: &mut Connection, n: usize) -> Result<(), String> {
        let _guard = self.changing[n].lock().unwrap();
        let new = self.begun[n].fetch_add(1, Ordering::SeqCst) + 1;
        loop {
            let sql = format!("ALTER TABLE t{n} ALTER made_by SET DEFAULT {new}");
            match run(connection, &[sql]) {
                Ok(_) => break,
                Err(code) => assert_eq!(code, "40001"),
            }
        }
        self.confirmed[n].store(new, Ordering::SeqCst);
        Ok(())
    }

    /// The tables swap their names, and the names keep their defaults. Nobody else sees a state in between.
    fn swap(&self, connection: &mut Connection) {
        let _guards = [0, 1].map(|n| self.changing[n].lock().unwrap());
        let new = [0, 1].map(|n| self.begun[n].fetch_add(1, Ordering::SeqCst) + 1);
        let sql = [
            "BEGIN".into(),
            "ALTER TABLE t0 RENAME TO t".into(),
            "ALTER TABLE t1 RENAME TO t0".into(),
            "ALTER TABLE t RENAME TO t1".into(),
            format!("ALTER TABLE t0 ALTER made_by SET DEFAULT {}", new[0]),
            format!("ALTER TABLE t1 ALTER made_by SET DEFAULT {}", new[1]),
            "COMMIT".into(),
        ];
        while let Err(code) = run(connection, &sql) {
            assert_eq!(code, "40001");
        }
        for (confirmed, new) in self.confirmed.iter().zip(new) {
            confirmed.store(new, Ordering::SeqCst);
        }
    }

    /// A row must have a default that the table had while it was inserted.
    fn insert(&self, connection: &mut Connection, n: usize, id: usize) -> Result<(), String> {
        let first = self.confirmed[n].load(Ordering::SeqCst);
        let sql = format!(
            "INSERT INTO t{n} (id, name) VALUES ({id}, 'name {id}'), ({0}, 'name {0}') RETURNING made_by",
            id + 1
        );
        let rows = run(connection, &[sql])?;
        let last = self.begun[n].load(Ordering::SeqCst);
        for row in rows {
            let found = int(&row[0]);
            assert!((first..=last).contains(&found), "{first} {found} {last}");
        }
        Ok(())
    }
}

/// Everything about a table, found by reading it all and by its indexes.
fn check(connection: &mut Connection, n: usize) -> Result<i64, String> {
    let sql = format!(
        "SELECT count(*), count(b.id) FROM t{n} a
         LEFT JOIN t{n} b ON b.made_by = a.made_by AND b.id = a.id"
    );
    let rows = run(connection, &[&sql])?;
    assert_eq!(rows[0][0], rows[0][1], "{sql}");
    let sql = format!("SELECT name FROM t{n} GROUP BY name HAVING count(*) > 1");
    assert_eq!(run(connection, &[&sql])?, [] as [Vec<Value>; 0], "{sql}");
    // Every row has the column, or none.
    let sql = format!("SELECT count(*), count(extra), min(extra), max(extra) FROM t{n}");
    if let Ok(rows) = run(connection, &[&sql]) {
        assert_eq!(rows[0][0], rows[0][1], "{sql}");
        assert_eq!(rows[0][2], rows[0][3], "{sql}");
    }
    Ok(int(&rows[0][0]))
}

/// What a client that knows nothing of the others does. It must be an answer that makes sense.
fn step(connection: &mut Connection, rng: &mut Rng, defaults: &Defaults) -> bool {
    let (n, id) = (rng.below(TABLES), rng.below(200));
    let one = |sql: String| vec![sql];
    let kind = rng.below(40);
    let sql = match kind {
        0 | 1 => return defaults.change(connection, n).is_ok(),
        2 | 3 => one(format!(
            "ALTER TABLE t{n} ADD COLUMN extra int NOT NULL DEFAULT {id} CHECK (extra = {id})"
        )),
        4 | 5 => one(format!("ALTER TABLE t{n} DROP COLUMN extra")),
        6 => one(format!("ALTER TABLE t{n} RENAME note TO remark")),
        7 => one(format!("ALTER TABLE t{n} RENAME remark TO note")),
        8 => one(format!(
            "CREATE INDEX IF NOT EXISTS i{n} ON t{n} (made_by, id)"
        )),
        9 => one(format!("DROP INDEX IF EXISTS i{n}")),
        10 => one(format!(
            "ALTER TABLE t{n} RENAME CONSTRAINT one{n} TO other{n}"
        )),
        11 => one(format!("ALTER INDEX other{n} RENAME TO one{n}")),
        12 => {
            defaults.swap(connection);
            return true;
        }
        13..=16 => one(format!(
            "UPDATE t{n} SET name = name || '+', note = 'changed' WHERE id = {id}"
        )),
        17..=19 => one(format!("DELETE FROM t{n} WHERE id = {id}")),
        20..=25 => {
            check(connection, n).unwrap();
            return false;
        }
        _ => {
            if let Err(code) = defaults.insert(connection, n, id) {
                assert!(["23505", "40001"].contains(&&*code), "{code}");
            }
            return false;
        }
    };
    match run(connection, &sql) {
        Ok(_) => kind < 12,
        Err(code) => {
            let known = ["40001", "42701", "42703", "42704", "42P01"];
            assert!(known.contains(&&*code), "{code}: {sql:?}");
            false
        }
    }
}

#[test]
fn tables_change_while_clients_use_them() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let open = |path: &Path| Arc::new(Database::open_with_memory(path, LITTLE_MEMORY).unwrap());
    let database = Arc::new(Database::create(&path, 4).unwrap());
    for n in 0..TABLES {
        let sql = format!(
            "CREATE TABLE t{n} (id int PRIMARY KEY, made_by int NOT NULL DEFAULT 0, note text,
             name text CONSTRAINT one{n} UNIQUE)"
        );
        run(&mut database.connect().unwrap(), &[sql]).unwrap();
    }
    drop(database);
    let defaults = Defaults::default();
    let altered = AtomicUsize::new(0);
    let contents = |database: &Arc<Database>| {
        let mut connection = database.connect().unwrap();
        (0..TABLES)
            .map(|n| {
                let count = check(&mut connection, n).unwrap();
                let columns = format!(
                    "SELECT column_name, is_nullable FROM information_schema.columns WHERE table_name = 't{n}'"
                );
                let columns = run(&mut connection, &[columns]).unwrap();
                let rows = run(&mut connection, &[format!("SELECT * FROM t{n} ORDER BY id")]);
                (count, columns, rows.unwrap())
            })
            .collect::<Vec<_>>()
    };
    for round in 0..5 * common::scale() {
        let database = open(&path);
        let is_over = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for client in 0..4 {
                let mut connection = database.connect().unwrap();
                let (is_over, altered, defaults) = (&is_over, &altered, &defaults);
                scope.spawn(move || {
                    let mut rng = Rng(common::first_seed() + round * 10 + client);
                    while !is_over.load(Ordering::Relaxed) {
                        let is_changed = step(&mut connection, &mut rng, defaults);
                        altered.fetch_add(is_changed as usize, Ordering::Relaxed);
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(600));
            is_over.store(true, Ordering::Relaxed);
        });
        let before = contents(&database);
        assert!(before.iter().any(|(count, ..)| *count > 0));
        drop(database);
        assert_eq!(contents(&open(&path)), before);
    }
    let altered = altered.into_inner();
    println!("{altered} changes of tables");
    assert!(altered > 50);

    let database = open(&path);
    database.back_up(dir.path().join("backup")).unwrap();
    let copy = dir.path().join("copy");
    let backup = Backup::open(dir.path().join("backup")).unwrap();
    backup.restore(&copy).unwrap();
    assert_eq!(contents(&open(&copy)), contents(&database));
}

/// Once a constraint is there, no row breaks it, whatever others were doing when it was added.
#[test]
fn a_new_constraint_holds_for_all_rows() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::create(dir.path().join("db"), 5).unwrap();
    let database = Arc::new(database);
    let mut connection = database.connect().unwrap();
    run(
        &mut connection,
        &[
            "CREATE TABLE p (id int PRIMARY KEY)",
            "CREATE TABLE c (id int PRIMARY KEY, p int, n int)",
            "INSERT INTO p VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)",
        ],
    )
    .unwrap();
    let is_over = AtomicBool::new(false);
    let (mut added, mut refused) = ([0; 3], [0; 3]);
    std::thread::scope(|scope| {
        for client in 0..6 {
            let mut connection = database.connect().unwrap();
            let is_over = &is_over;
            scope.spawn(move || {
                let mut rng = Rng(common::first_seed() + client);
                while !is_over.load(Ordering::Relaxed) {
                    // Few of them break a constraint, or none could ever be added.
                    let is_bad = rng.one_in(40);
                    let (id, p) = (rng.below(300), rng.below(10));
                    let p = if is_bad { 50 } else { p };
                    let n = match (is_bad, rng.one_in(2)) {
                        (true, true) => "NULL".into(),
                        (true, false) => "-1".into(),
                        _ => rng.below(100).to_string(),
                    };
                    let sql = match rng.below(10) {
                        0 | 1 => vec![format!("DELETE FROM c WHERE id = {id}")],
                        2 => vec![format!("UPDATE c SET n = {n} WHERE id = {id}")],
                        3 => vec![format!("DELETE FROM p WHERE id = {p}")],
                        4 | 5 => vec![format!("INSERT INTO p VALUES ({p}) ON CONFLICT DO NOTHING")],
                        // On several shards.
                        _ => {
                            let row = |id| format!("INSERT INTO c VALUES ({id}, {p}, {n})");
                            let rows = [row(id), row(id + 1000), row(id + 2000)];
                            let start = ["BEGIN".to_string()].into_iter();
                            start.chain(rows).chain(["COMMIT".into()]).collect()
                        }
                    };
                    if let Err(code) = run(&mut connection, &sql) {
                        let known = ["23502", "23503", "23505", "23514", "40001"];
                        assert!(known.contains(&&*code), "{code}: {sql:?}");
                    }
                }
            });
        }
        let kinds = [
            (
                "DELETE FROM c WHERE n < 0",
                "ADD CONSTRAINT new CHECK (n >= 0)",
                "DROP CONSTRAINT new",
                "SELECT count(*) FROM c WHERE n < 0",
            ),
            (
                "DELETE FROM c WHERE n IS NULL",
                "ALTER n SET NOT NULL",
                "ALTER n DROP NOT NULL",
                "SELECT count(*) FROM c WHERE n IS NULL",
            ),
            (
                "DELETE FROM c",
                "ADD CONSTRAINT new FOREIGN KEY (p) REFERENCES p",
                "DROP CONSTRAINT new",
                "SELECT count(*) FROM c LEFT JOIN p ON p.id = c.p WHERE p.id IS NULL",
            ),
        ];
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let rounds = 90 * common::scale() as usize;
            // On a busy machine, few of the foreign keys can be added, so there can be more rounds.
            for round in 0..10 * rounds {
                if round >= rounds && added.iter().all(|n| *n > 2) {
                    break;
                }
                let kind = round % 3;
                let (clean, add, drop, search) = kinds[kind];
                let _ = run(&mut connection, &[clean]);
                match run(&mut connection, &[format!("ALTER TABLE c {add}")]) {
                    Ok(_) => {
                        for _ in 0..5 {
                            let rows = run(&mut connection, &[search]).unwrap();
                            assert_eq!(int(&rows[0][0]), 0, "{add}");
                        }
                        added[kind] += 1;
                        run(&mut connection, &[format!("ALTER TABLE c {drop}")]).unwrap();
                    }
                    Err(code) => {
                        assert!(["23502", "23503", "23514"].contains(&&*code), "{code}");
                        refused[kind] += 1;
                    }
                }
                // Nothing of it is left.
                let columns = "SELECT count(*) FROM information_schema.columns
                               WHERE is_nullable = 'NO' AND table_name = 'c'";
                let rows = run(&mut connection, &[columns]).unwrap();
                assert_eq!(int(&rows[0][0]), 1);
            }
        }));
        is_over.store(true, Ordering::Relaxed);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
    println!("added {added:?}, refused {refused:?}");
    assert!(added.iter().all(|n| *n > 2), "{added:?}");
}

/// While a `UNIQUE` constraint is added, others go on writing. Then it knows the values of all rows, and no others.
#[test]
fn a_new_unique_constraint_knows_all_rows() {
    add_while_others_write("id int PRIMARY KEY", "UNIQUE");
}

#[test]
fn a_new_primary_key_knows_all_rows() {
    add_while_others_write("id int UNIQUE", "PRIMARY KEY");
}

fn add_while_others_write(id: &str, constraint: &str) {
    let is_key = constraint == "PRIMARY KEY";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let database = Arc::new(Database::create(&path, 5).unwrap());
    let mut connection = database.connect().unwrap();
    let rows = |start: u64| {
        let rows = (start..start + 1_000).map(|id| format!("({id}, {id})"));
        rows.collect::<Vec<_>>().join(", ")
    };
    let mut sql = vec![format!(
        "CREATE TABLE c ({id}, u int, n int NOT NULL DEFAULT 0)"
    )];
    sql.extend((0..3).map(|n| format!("INSERT INTO c (id, u) VALUES {}", rows(n * 1_000))));
    run(&mut connection, &sql).unwrap();
    let is_over = AtomicBool::new(false);
    let used = Mutex::new((0..3_000).collect::<BTreeSet<usize>>());
    let add = &*format!("ALTER TABLE c ADD CONSTRAINT one {constraint} (u)");
    let twice = "SELECT u FROM c WHERE u IS NOT NULL GROUP BY u HAVING count(*) > 1";
    let (mut added, mut refused, mut is_there) = (0, 0, false);
    std::thread::scope(|scope| {
        for client in 0..6 {
            let mut connection = database.connect().unwrap();
            let (is_over, used) = (&is_over, &used);
            scope.spawn(move || {
                let mut rng = Rng(common::first_seed() + client);
                while !is_over.load(Ordering::Relaxed) {
                    let id = rng.below(3_000);
                    // Few of them can be the same as others.
                    let u = match rng.one_in(300) {
                        true => rng.below(3_000),
                        false => 10_000 + rng.below(1_000_000_000),
                    };
                    used.lock().unwrap().insert(u);
                    let none = match is_key && !rng.one_in(300) {
                        true => u.to_string(),
                        false => "NULL".into(),
                    };
                    let one = |sql: String| vec![sql];
                    let sql = match rng.below(12) {
                        0 => one(format!("DELETE FROM c WHERE id = {id}")),
                        1 | 2 => one(format!("INSERT INTO c VALUES ({id}, {u})")),
                        3 | 4 => one(format!("UPDATE c SET u = {u} WHERE id = {id}")),
                        5 => one(format!("UPDATE c SET u = {none} WHERE id = {id}")),
                        // The value goes on to another row.
                        6 => vec![
                            "BEGIN".into(),
                            format!("UPDATE c SET u = {none} WHERE id = {id}"),
                            format!("INSERT INTO c VALUES ({}, {id})", id + 3_000),
                            "COMMIT".into(),
                        ],
                        7 => one(format!("UPDATE c SET id = {} WHERE id = {id}", id + 3_000)),
                        8 => one(format!("DELETE FROM c WHERE id = {}", id + 3_000)),
                        9 => one(format!(
                            "INSERT INTO c VALUES ({id}, {u}) ON CONFLICT DO NOTHING"
                        )),
                        // Everybody uses these all the time.
                        _ => one(format!("UPDATE c SET n = n + 1 WHERE id = {}", id % 3)),
                    };
                    if let Err(code) = run(&mut connection, &sql) {
                        let is_known = code == "23502" && is_key;
                        let is_known = is_known || ["23505", "40001"].contains(&&*code);
                        assert!(is_known, "{code}: {sql:?}");
                    }
                }
            });
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let rounds = 30 * common::scale();
            for round in 1..=rounds {
                if let Err(code) = run(&mut connection, &[add]) {
                    refused += 1;
                    if code == "23502" && is_key {
                        run(&mut connection, &["DELETE FROM c WHERE u IS NULL"]).unwrap();
                        continue;
                    }
                    assert_eq!(code, "23505");
                    let rows = run(&mut connection, &[twice]).unwrap();
                    for row in rows {
                        let sql = format!("DELETE FROM c WHERE u = {}", int(&row[0]));
                        let _ = run(&mut connection, &[sql]);
                    }
                    continue;
                }
                added += 1;
                assert!(run(&mut connection, &[twice]).unwrap().is_empty());
                if is_key {
                    let sql = "SELECT count(*) FROM c WHERE u IS NULL";
                    let rows = run(&mut connection, &[sql]).unwrap();
                    assert_eq!(int(&rows[0][0]), 0);
                }
                if round < rounds {
                    let sql = "ALTER TABLE c DROP CONSTRAINT one";
                    run(&mut connection, &[sql]).unwrap();
                    let sql = "ALTER TABLE c ALTER u DROP NOT NULL";
                    run(&mut connection, &[sql]).unwrap();
                } else {
                    is_there = true;
                }
            }
        }));
        is_over.store(true, Ordering::Relaxed);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
    println!("added {added} times, refused {refused} times");
    assert!(added > 5);
    if !is_there {
        // Nobody is in the way now.
        for row in run(&mut connection, &[twice]).unwrap() {
            let sql = format!("DELETE FROM c WHERE u = {}", int(&row[0]));
            run(&mut connection, &[sql]).unwrap();
        }
        if is_key {
            run(&mut connection, &["DELETE FROM c WHERE u IS NULL"]).unwrap();
        }
        run(&mut connection, &[add]).unwrap();
    }
    let rows = run(&mut connection, &["SELECT u FROM c WHERE u IS NOT NULL"]).unwrap();
    assert!(rows.len() > 500);
    let all: Vec<_> = rows.iter().map(|row| int(&row[0])).collect();
    for u in all.iter().step_by(7) {
        let sql = format!("INSERT INTO c VALUES (-1, {u})");
        assert_eq!(run(&mut connection, &[sql]).unwrap_err(), "23505");
    }
    // No value is taken by a row that is gone.
    run(&mut connection, &["DELETE FROM c"]).unwrap();
    let values = used.into_inner().unwrap();
    let values: Vec<_> = values.iter().map(|u| format!("({u}, {u})")).collect();
    for values in values.chunks(1_000) {
        let sql = format!("INSERT INTO c (id, u) VALUES {}", values.join(", "));
        run(&mut connection, &[sql]).unwrap();
    }
}

/// Somebody drops the wrong column, and gets it back from a backup that was made after that.
#[test]
fn a_backup_brings_a_dropped_column_back() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 3).unwrap());
    let mut connection = database.connect().unwrap();
    let rows = (0..500).map(|id| format!("({id}, {id} * 2)"));
    let rows = rows.collect::<Vec<_>>().join(", ");
    run(
        &mut connection,
        &[
            "CREATE TABLE t (id int PRIMARY KEY, a int)",
            "CREATE INDEX i ON t (a)",
            &format!("INSERT INTO t VALUES {rows}"),
        ],
    )
    .unwrap();
    let backup = dir.path().join("backup");
    let before = database.back_up(&backup).unwrap().as_of;
    run(
        &mut connection,
        &[
            "ALTER TABLE t DROP a, ADD b text DEFAULT 'new'",
            "CREATE INDEX i ON t (b)",
            "ALTER TABLE t RENAME TO u",
            "INSERT INTO u VALUES (500, 'newer')",
        ],
    )
    .unwrap();
    database.back_up(&backup).unwrap();

    let backup = Backup::open(&backup).unwrap();
    let restore = |backup: Backup, name: &str, sql: &str| {
        let path = dir.path().join(name);
        backup.restore(&path).unwrap();
        let database = Arc::new(Database::open(path).unwrap());
        let mut connection = database.connect().unwrap();
        run(&mut connection, &[sql])
    };
    let count = |n: i64| Ok(vec![vec![Value::Int(n)]]);
    let sql = "SELECT count(*) FROM u WHERE b = 'new'";
    assert_eq!(restore(backup.clone(), "after", sql), count(500));
    let earlier = backup.until(before).unwrap();
    let sql = "SELECT id FROM t WHERE a = 84";
    assert_eq!(restore(earlier.clone(), "before", sql), count(42));
    let sql = "SELECT count(a) FROM t";
    assert_eq!(restore(earlier, "all", sql), count(500));
}

/// Drivers keep prepared statements for as long as a connection lives.
#[tokio::test(flavor = "multi_thread")]
async fn prepared_statements_use_the_new_definition() {
    let server = Server::start(3);
    let (one, two) = (server.connect().await, server.connect().await);
    let run = async |sql: &str| two.batch_execute(sql).await.unwrap();
    run("CREATE TABLE t (id int PRIMARY KEY, a int, b int DEFAULT 1)").await;
    let insert = one.prepare("INSERT INTO t (id, a) VALUES ($1, $2)");
    let insert = insert.await.unwrap();
    let select = one.prepare("SELECT a FROM t WHERE id = $1").await.unwrap();
    let find = async |id: i32| {
        let row = one.query_one(&select, &[&id]).await;
        row.map(|row| row.get::<_, Option<i32>>(0))
            .map_err(|e| state(&e))
    };
    one.execute(&insert, &[&1, &10]).await.unwrap();
    // The columns stay where they are for the statements, whatever happens to others.
    run("ALTER TABLE t DROP b, ADD c int DEFAULT 5").await;
    one.execute(&insert, &[&2, &20]).await.unwrap();
    assert_eq!((find(1).await, find(2).await), (Ok(Some(10)), Ok(Some(20))));
    let rows = simple(&one, "SELECT * FROM t ORDER BY id").await.unwrap().0;
    assert_eq!(rows, [["1", "10", "5"], ["2", "20", "5"]]);

    // Another column has the name now.
    run("ALTER TABLE t RENAME a TO b").await;
    assert_eq!(find(1).await, Err("42703".into()));
    run("ALTER TABLE t RENAME c TO a").await;
    assert_eq!(find(1).await, Ok(Some(5)));
    one.execute(&insert, &[&3, &30]).await.unwrap();
    let rows = simple(&one, "SELECT * FROM t WHERE id = 3").await.unwrap();
    assert_eq!(rows.0, [["3", "NULL", "30"]]);

    // Now the driver would misread the rows.
    run("ALTER TABLE t ALTER a TYPE bigint").await;
    assert_eq!(find(1).await, Err("0A000".into()));

    // A transaction that has begun to change the old table can't go on with the new one.
    for (n, sql) in [
        "INSERT INTO t VALUES (4)",
        "UPDATE t SET b = 1 WHERE id = 1",
        "DELETE FROM t WHERE id = 1",
    ]
    .into_iter()
    .enumerate()
    {
        one.batch_execute(&format!("BEGIN; {sql}")).await.unwrap();
        run(&format!("ALTER TABLE t ALTER b SET DEFAULT {n}")).await;
        let error = one.batch_execute("COMMIT").await.unwrap_err();
        assert_eq!(state(&error), "40001", "{sql}");
    }
    let rows = simple(&one, "SELECT id FROM t ORDER BY id").await.unwrap();
    assert_eq!(rows.0, [["1"], ["2"], ["3"]]);
}
