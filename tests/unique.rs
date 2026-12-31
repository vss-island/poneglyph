//! `UNIQUE` constraints while clients change the same rows and the database stops. What one client gets is in
//! `tests/slt/unique.slt`, whose answers are those of Postgres.

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use common::{LITTLE_MEMORY, Rng};
use poneglyph::{Connection, Database, Value};

const IDS: usize = 30;
const NAMES: usize = 20;
const TABLES: &str = "
    CREATE TABLE users (id int PRIMARY KEY, name text UNIQUE, a int, n int NOT NULL, UNIQUE (n, a))";

/// Indexes that keep the same rows apart.
const WITH_EXPRESSIONS: &str = "
    CREATE TABLE users (id int PRIMARY KEY, name text, a int, n int NOT NULL);
    CREATE UNIQUE INDEX ON users (lower(name));
    CREATE UNIQUE INDEX ON users ((n + 1), a) WHERE a IS NOT NULL";

fn name(rng: &mut Rng) -> String {
    match rng.below(NAMES + 2) {
        n if n < NAMES => format!("'n{n}'"),
        _ => "NULL".into(),
    }
}

/// One statement or a transaction of several. `by_name` is the target of `ON CONFLICT` for names. Returns whether it changed anything.
fn change(connection: &mut Connection, rng: &mut Rng, by_name: &str) -> bool {
    let count = if rng.one_in(3) { 1 + rng.below(3) } else { 0 };
    let mut statements = Vec::new();
    for _ in 0..count.max(1) {
        let (id, other) = (rng.below(IDS), rng.below(IDS));
        let (name, new) = (name(rng), name(rng));
        let (a, n) = (rng.below(4), rng.below(6));
        let row = format!("({id}, {name}, {a}, {n})");
        let conflict = format!("ON CONFLICT ({by_name}) DO UPDATE SET");
        statements.push(match rng.below(11) {
            0 | 1 => format!("INSERT INTO users VALUES {row}"),
            2 => format!("INSERT INTO users VALUES {row} ON CONFLICT DO NOTHING"),
            3 => format!("INSERT INTO users VALUES {row} ON CONFLICT ({by_name}) DO NOTHING"),
            4 => format!("INSERT INTO users VALUES {row} {conflict} n = excluded.n"),
            5 => format!("INSERT INTO users VALUES {row} {conflict} name = {new}, a = NULL"),
            6 => format!("UPDATE users SET name = {new} WHERE id IN ({id}, {other})"),
            7 => format!("UPDATE users SET n = {n} WHERE name = {name}"),
            8 => format!("UPDATE users SET id = {other} WHERE id = {id}"),
            9 => format!("UPDATE users SET a = a + 1 WHERE id = {id}"),
            _ => format!("DELETE FROM users WHERE id = {id} OR name = {name}"),
        });
    }
    if count > 0 {
        statements.insert(0, "BEGIN".into());
        statements.push("COMMIT".into());
    }
    for sql in &statements {
        if let Err(e) = connection.run(sql) {
            let expected = ["23505", "40001", "21000"].contains(&&*e.code);
            assert!(expected, "{statements:?}: {e:?}");
            // This would have tried again for 10 seconds.
            let is_stuck = count == 0 && e.code == "40001";
            assert!(!is_stuck, "{statements:?}: {e:?}");
            connection.run("ROLLBACK").unwrap();
            return false;
        }
    }
    true
}

/// All rows. Fails if two of them have the same values, or if a constraint has others than the rows.
fn check(connection: &mut Connection) -> usize {
    let rows = connection
        .run("SELECT id, name, a, n FROM users")
        .unwrap()
        .rows;
    let mut names = BTreeSet::new();
    let mut pairs = BTreeSet::new();
    for row in &rows {
        if let Value::Text(name) = &row[1] {
            assert!(names.insert(name.clone()), "{name} is there twice");
        }
        if let (Value::Int(a), Value::Int(n)) = (&row[2], &row[3]) {
            assert!(pairs.insert((*a, *n)), "{a}, {n} is there twice");
        }
    }
    // A forgotten value would be in the way of a new row, and a missing one would let it in.
    let mut is_free = |values: String| {
        connection.run("BEGIN").unwrap();
        let insert = format!("INSERT INTO users VALUES (1000, {values}) ON CONFLICT DO NOTHING");
        let count = connection.run(&insert).unwrap().count;
        connection.run("ROLLBACK").unwrap();
        count == 1
    };
    for name in (0..NAMES).map(|n| format!("n{n}")) {
        let is_there = names.contains(&name);
        assert_eq!(is_free(format!("'{name}', NULL, 0")), !is_there, "{name}");
    }
    for (a, n) in (0..8).flat_map(|a| (0..6).map(move |n| (a, n))) {
        let is_there = pairs.contains(&(a, n));
        assert_eq!(is_free(format!("NULL, {a}, {n}")), !is_there, "{a}, {n}");
    }
    rows.len()
}

#[test]
fn values_stay_unique_whatever_happens() {
    values_stay_unique(TABLES, "name");
}

#[test]
fn values_of_expressions_stay_unique_too() {
    values_stay_unique(WITH_EXPRESSIONS, "lower(name)");
}

fn values_stay_unique(tables: &str, by_name: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    drop(Database::create(&path, 4).unwrap());
    let changes = AtomicUsize::new(0);
    for round in 0..8 {
        let database = Database::open_with_memory(&path, LITTLE_MEMORY).unwrap();
        let database = Arc::new(database);
        let mut connection = database.connect().unwrap();
        if round == 0 {
            connection.run(tables).unwrap();
        }
        check(&mut connection);
        let is_over = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for client in 0..6 {
                let mut connection = database.connect().unwrap();
                let (is_over, changes) = (&is_over, &changes);
                scope.spawn(move || {
                    let mut rng = Rng(round * 10 + client);
                    while !is_over.load(Ordering::Relaxed) {
                        let changed = change(&mut connection, &mut rng, by_name);
                        changes.fetch_add(changed.into(), Ordering::Relaxed);
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(400));
            is_over.store(true, Ordering::Relaxed);
        });
        let rows = check(&mut connection);
        println!("{rows} rows");
    }
    let changes = changes.into_inner();
    println!("{changes} changes");
    assert!(changes > 100);
}

/// Whoever is faster, the transaction that finds a value taken at its commit has to run again, because then
/// `ON CONFLICT` has something to do.
#[test]
fn a_value_that_somebody_takes_after_on_conflict_has_looked() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 4).unwrap());
    let [mut one, mut two] = [(); 2].map(|()| database.connect().unwrap());
    one.run(TABLES).unwrap();
    let conflicts = [
        ("", "23505"),
        ("ON CONFLICT DO NOTHING", "40001"),
        ("ON CONFLICT (name) DO NOTHING", "40001"),
        ("ON CONFLICT (name) DO UPDATE SET n = 9", "40001"),
    ];
    for (i, (conflict, code)) in conflicts.into_iter().enumerate() {
        let insert = |id: usize| format!("INSERT INTO users VALUES ({id}, 'n{i}', NULL, 0)");
        one.run("BEGIN").unwrap();
        let sql = format!("{} {conflict}", insert(2 * i));
        assert_eq!(one.run(&sql).unwrap().count, 1);
        two.run(&insert(2 * i + 1)).unwrap();
        assert_eq!(one.run("COMMIT").unwrap_err().code, code, "{conflict}");
    }
    // The same row, so that its key is taken as well.
    let conflicts = [
        ("", "23505"),
        ("ON CONFLICT DO NOTHING", "40001"),
        ("ON CONFLICT (id) DO NOTHING", "40001"),
        ("ON CONFLICT (id) DO UPDATE SET n = 9", "40001"),
        ("ON CONFLICT (name) DO NOTHING", "40001"),
        ("ON CONFLICT (name) DO UPDATE SET n = 9", "40001"),
    ];
    for id in 100..200 {
        for (i, (conflict, code)) in conflicts.into_iter().enumerate() {
            let id = 10 * id + i;
            let insert = format!("INSERT INTO users VALUES ({id}, 'n{id}', NULL, 0)");
            one.run("BEGIN").unwrap();
            assert_eq!(one.run(&format!("{insert} {conflict}")).unwrap().count, 1);
            two.run(&insert).unwrap();
            assert_eq!(one.run("COMMIT").unwrap_err().code, code, "{conflict}");
        }
    }
    // The transaction itself makes the name free, and running it again would change nothing.
    one.run("BEGIN").unwrap();
    one.run("DELETE FROM users WHERE id = 1").unwrap();
    let insert = "INSERT INTO users VALUES (1, 'n0', NULL, 0) ON CONFLICT DO NOTHING";
    assert_eq!(one.run(insert).unwrap().count, 1);
    one.run("INSERT INTO users VALUES (3, 'z', NULL, 0)")
        .unwrap();
    assert_eq!(one.run("COMMIT").unwrap_err().code, "23505");
    // Only the key is taken, and the statement isn't about that.
    one.run("BEGIN").unwrap();
    let conflict = "ON CONFLICT (name) DO NOTHING";
    one.run(&format!(
        "INSERT INTO users VALUES (9000, 'x', NULL, 0) {conflict}"
    ))
    .unwrap();
    two.run("INSERT INTO users VALUES (9000, 'y', NULL, 0)")
        .unwrap();
    assert_eq!(one.run("COMMIT").unwrap_err().code, "23505");
}

/// The key of the same row is taken too, but `ON CONFLICT` is about the name.
#[test]
fn many_insert_the_same_row() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 4).unwrap());
    database.connect().unwrap().run(TABLES).unwrap();
    let count = AtomicUsize::new(0);
    let start = std::sync::Barrier::new(8);
    let errors = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let mut connection = database.connect().unwrap();
            let (count, start, errors) = (&count, &start, &errors);
            scope.spawn(move || {
                for id in 0..200 {
                    start.wait();
                    let sql = format!(
                        "INSERT INTO users VALUES ({id}, 'n{id}', NULL, 0)
                         ON CONFLICT (name) DO NOTHING"
                    );
                    // A panic would leave the others waiting.
                    match connection.run(&sql) {
                        Ok(result) => {
                            count.fetch_add(result.count, Ordering::Relaxed);
                        }
                        Err(e) => errors.lock().unwrap().push(e),
                    }
                }
            });
        }
    });
    let errors = errors.into_inner().unwrap();
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(count.into_inner(), 200);
}

/// All of them try to get the same few names, and each name has one winner, whom all hear of.
#[test]
fn one_of_many_gets_a_name() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 4).unwrap());
    let mut connection = database.connect().unwrap();
    connection.run(TABLES).unwrap();
    let count = 200;
    for (round, conflict) in [
        "",
        "ON CONFLICT DO NOTHING",
        "ON CONFLICT (name) DO NOTHING",
    ]
    .into_iter()
    .enumerate()
    {
        let winners = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for client in 0..8 {
                let mut connection = database.connect().unwrap();
                let winners = &winners;
                scope.spawn(move || {
                    for i in 0..count {
                        let id = (round * 8 + client) * count + i;
                        let insert = format!(
                            "INSERT INTO users VALUES ({id}, 'r{round} {i}', NULL, 0) {conflict}"
                        );
                        match connection.run(&insert) {
                            Ok(result) => {
                                winners.fetch_add(result.count, Ordering::Relaxed);
                            }
                            Err(e) => {
                                assert!(conflict.is_empty() && e.code == "23505", "{e:?}");
                            }
                        }
                    }
                });
            }
        });
        assert_eq!(winners.into_inner(), count, "{conflict}");
    }
    // Everybody adds to the same rows, or makes them.
    std::thread::scope(|scope| {
        for client in 0..8 {
            let mut connection = database.connect().unwrap();
            scope.spawn(move || {
                for i in 0..100 {
                    let id = 100_000 + client * 100 + i;
                    let insert = format!(
                        "INSERT INTO users VALUES ({id}, 'sum {}', NULL, 1)
                         ON CONFLICT (name) DO UPDATE SET n = users.n + 1",
                        i % 5
                    );
                    assert_eq!(connection.run(&insert).unwrap().count, 1);
                }
            });
        }
    });
    let sums = "SELECT count(*), sum(n), min(n) FROM users WHERE name > 'sum'";
    let sums = connection.run(sums).unwrap().rows;
    assert_eq!(sums, [[Value::Int(5), Value::Int(800), Value::Int(160)]]);
}

/// All of them make the same tables, as the copies of an application do when they start.
#[test]
fn many_make_the_same_table_if_it_is_not_there() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 4).unwrap());
    let mut connection = database.connect().unwrap();
    for i in 0..50 {
        let clients = (0..4).map(|client| {
            let mut connection = database.connect().unwrap();
            std::thread::spawn(move || {
                let (create, columns) = ("CREATE TABLE IF NOT EXISTS", "name text UNIQUE");
                connection.run(&format!("{create} t{i} (id int PRIMARY KEY, {columns})"))?;
                connection.run(&format!("INSERT INTO t{i} VALUES ({client}, 'n{client}')"))
            })
        });
        for client in clients.collect::<Vec<_>>() {
            client.join().unwrap().unwrap();
        }
        let insert = format!("INSERT INTO t{i} VALUES (9, 'n0')");
        assert_eq!(connection.run(&insert).unwrap_err().code, "23505");
    }
    // This is about the constraint, and not about the table.
    let create = "CREATE TABLE IF NOT EXISTS u (id int PRIMARY KEY, a int CONSTRAINT t1 UNIQUE)";
    assert_eq!(connection.run(create).unwrap_err().code, "42P07");
}

/// The changes that a transaction leaves to the shards are limited, and the values that it frees must not need
/// what is left of that.
#[test]
fn a_transaction_with_many_changes_can_free_a_value() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 4).unwrap());
    let mut connection = database.connect().unwrap();
    connection.run(TABLES).unwrap();
    let create = "CREATE TABLE counts (id int PRIMARY KEY, n int)";
    connection.run(create).unwrap();
    let rows: Vec<_> = (0..4000).map(|id| format!("({id}, 0)")).collect();
    let insert = format!("INSERT INTO counts VALUES {}", rows.join(", "));
    connection.run(&insert).unwrap();
    let insert = "INSERT INTO users VALUES (1, 'a', 1, 1)";
    connection.run(insert).unwrap();
    connection.run("BEGIN").unwrap();
    for _ in 0..30 {
        connection.run("UPDATE counts SET n = n + 1").unwrap();
    }
    connection.run("DELETE FROM users").unwrap();
    connection.run("COMMIT").unwrap();
    connection.run(insert).unwrap();
    let sum = connection.run("SELECT sum(n) FROM counts").unwrap().rows;
    assert_eq!(sum, [[Value::Int(120_000)]]);
}

/// `ON CONFLICT` has to know what the statements before it have done to the values.
#[test]
fn on_conflict_sees_what_the_transaction_has_changed() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 4).unwrap());
    let mut connection = database.connect().unwrap();
    connection.run(TABLES).unwrap();
    let rows = "(1, 'a', 1, 1), (2, 'b', 2, 2), (3, 'c', 3, 3)";
    let insert = format!("INSERT INTO users VALUES {rows}");
    connection.run(&insert).unwrap();
    let nothing = "ON CONFLICT (name) DO NOTHING";
    let update = "ON CONFLICT (name) DO UPDATE SET n = users.n + 10";
    let statements = [
        ("BEGIN".into(), 0),
        // Left to the shard, and the name stays.
        ("UPDATE users SET n = 5 WHERE id = 1".into(), 1),
        (
            format!("INSERT INTO users VALUES (9, 'a', 9, 9) {nothing}"),
            0,
        ),
        ("UPDATE users SET name = 'd' WHERE id = 2".into(), 1),
        (
            format!("INSERT INTO users VALUES (9, 'd', 9, 9) {nothing}"),
            0,
        ),
        (
            format!("INSERT INTO users VALUES (4, 'b', 4, 4) {nothing}"),
            1,
        ),
        (
            format!("INSERT INTO users VALUES (9, 'b', 9, 9) {update}"),
            1,
        ),
        ("DELETE FROM users WHERE id = 3".into(), 1),
        (
            format!("INSERT INTO users VALUES (5, 'c', 5, 5) {update}"),
            1,
        ),
        ("UPDATE users SET id = 6 WHERE id = 1".into(), 1),
        (
            format!("INSERT INTO users VALUES (9, 'a', 9, 9) {update}"),
            1,
        ),
        ("COMMIT".into(), 0),
    ];
    for (sql, count) in statements {
        assert_eq!(connection.run(&sql).unwrap().count, count, "{sql}");
    }
    let rows = "SELECT id, name, n FROM users ORDER BY id";
    let rows = connection.run(rows).unwrap().rows;
    let row = |id, name: &str, n| [Value::Int(id), Value::Text(name.into()), Value::Int(n)];
    assert_eq!(
        rows,
        [
            row(2, "d", 2),
            row(4, "b", 14),
            row(5, "c", 5),
            row(6, "a", 15)
        ]
    );
    check(&mut connection);
}

/// Running it again would never help, so the error must not say that.
#[test]
fn a_key_that_is_taken_anyway_is_a_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 4).unwrap());
    let mut connection = database.connect().unwrap();
    connection.run(TABLES).unwrap();
    let insert = "INSERT INTO users VALUES (1, 'a', NULL, 0)";
    connection.run(insert).unwrap();
    for conflict in [
        "INSERT INTO users VALUES (2, 'a', NULL, 0) ON CONFLICT (name) DO NOTHING",
        "INSERT INTO users VALUES (2, 'a', NULL, 0) ON CONFLICT (name) DO UPDATE SET n = 3",
        "DELETE FROM users; INSERT INTO users VALUES (1, 'c', NULL, 0) ON CONFLICT DO NOTHING",
    ] {
        let duplicate = "INSERT INTO users VALUES (1, 'b', NULL, 0)";
        let error = connection.run(&format!("{duplicate}; {conflict}"));
        assert_eq!(error.unwrap_err().code, "23505", "{conflict}");
    }
}
