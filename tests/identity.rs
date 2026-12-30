//! Columns that number their rows, while many clients insert and the database stops. What one client gets is in
//! `tests/slt/identity.slt`, whose answers are those of Postgres.

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use common::Rng;
use poneglyph::{Connection, Database, Value};

fn number(connection: &mut Connection, sql: &str) -> i64 {
    match connection.query(sql, &[]).unwrap().rows[0][0] {
        Value::Int(n) => n,
        ref other => panic!("{sql}: {other:?}"),
    }
}

/// A row can only be missing or fail if a number comes twice.
#[test]
fn every_row_gets_a_number_of_its_own() {
    const CLIENTS: usize = 8;
    const ROUNDS: usize = 4;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut db = Database::create(&path, 3).unwrap();
    let mut found = BTreeSet::new();
    for round in 0..ROUNDS {
        let shared = Arc::new(db);
        if round == 0 {
            let sql = "CREATE TABLE t (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, client int, small serial)";
            shared.connect().unwrap().run(sql).unwrap();
        }
        let before = found.last().copied().unwrap_or(0);
        let clients = (0..CLIENTS).map(|client| {
            let db = shared.clone();
            std::thread::spawn(move || {
                let mut connection = db.connect().unwrap();
                let mut rng = Rng((round * CLIENTS + client) as u64);
                let mut found = Vec::new();
                for _ in 0..60 {
                    let most = if rng.one_in(10) { 200 } else { 3 };
                    let count = 1 + rng.below(most);
                    let rows = vec![format!("({client})"); count].join(", ");
                    let gives_up = rng.one_in(5);
                    if gives_up {
                        connection.run("BEGIN").unwrap();
                    }
                    let sql = format!("INSERT INTO t (client) VALUES {rows} RETURNING id");
                    let rows = connection.query(&sql, &[]).unwrap();
                    let numbers = rows.rows.iter().map(|row| match row[0] {
                        Value::Int(n) => n,
                        ref other => panic!("{other:?}"),
                    });
                    let numbers: Vec<_> = numbers.collect();
                    // Others can have numbers between these, but not in another order.
                    assert!(numbers.is_sorted());
                    assert!(numbers[0] > before, "{} after {before}", numbers[0]);
                    let last = number(&mut connection, "SELECT currval('t_id_seq')");
                    assert_eq!(numbers.last(), Some(&last));
                    if gives_up {
                        connection.run("ROLLBACK").unwrap();
                    } else {
                        found.extend(numbers);
                    }
                }
                found
            })
        });
        for client in clients.collect::<Vec<_>>() {
            for number in client.join().unwrap() {
                assert!(found.insert(number), "{number} came twice");
            }
        }
        let mut connection = shared.connect().unwrap();
        assert_eq!(
            number(&mut connection, "SELECT count(*) FROM t") as usize,
            found.len()
        );
        let several = "SELECT count(*) - count(DISTINCT small) FROM t";
        assert_eq!(number(&mut connection, several), 0);
        drop(connection);
        let Ok(old) = Arc::try_unwrap(shared) else {
            panic!("somebody still uses it");
        };
        drop(old);
        db = Database::open(&path).unwrap();
    }
}

/// What was left of the block isn't used any more.
#[test]
fn a_sequence_goes_on_after_setval_and_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Arc::new(Database::create(&path, 2).unwrap());
    let mut connection = db.connect().unwrap();
    connection
        .run("CREATE TABLE t (id serial PRIMARY KEY)")
        .unwrap();
    let next = "INSERT INTO t DEFAULT VALUES RETURNING id";
    assert_eq!(number(&mut connection, next), 1);
    connection.run("SELECT setval('t_id_seq', 1000)").unwrap();
    assert_eq!(number(&mut db.connect().unwrap(), next), 1001);
    connection
        .run("SELECT setval('t_id_seq', 5000, false)")
        .unwrap();
    drop(connection);
    drop(db);
    let db = Arc::new(Database::open(&path).unwrap());
    let mut connection = db.connect().unwrap();
    assert_eq!(number(&mut connection, next), 5000);
    // A sequence that a transaction has made and used goes on after what it has used.
    connection
        .run(
            "BEGIN; CREATE TABLE u (id serial PRIMARY KEY); INSERT INTO u DEFAULT VALUES; \
             INSERT INTO u DEFAULT VALUES; COMMIT",
        )
        .unwrap();
    drop(connection);
    drop(db);
    let db = Arc::new(Database::open(&path).unwrap());
    let next = "INSERT INTO u DEFAULT VALUES RETURNING id";
    assert_eq!(number(&mut db.connect().unwrap(), next), 3);
    // The same for one that was made by itself, and what others say about it.
    let mut connection = db.connect().unwrap();
    connection
        .run(
            "BEGIN; CREATE SEQUENCE s AS smallint INCREMENT BY 5; COMMENT ON SEQUENCE s IS 'by itself'; \
             CREATE TABLE v (id int DEFAULT nextval('s'), n int); COMMENT ON COLUMN v.n IS 'n'; \
             SELECT nextval('s'); ALTER SEQUENCE s RESTART WITH 50; INSERT INTO v (n) VALUES (1); COMMIT",
        )
        .unwrap();
    drop(connection);
    drop(db);
    let db = Arc::new(Database::open(&path).unwrap());
    let mut connection = db.connect().unwrap();
    let next = "INSERT INTO v (n) VALUES (2) RETURNING id";
    assert_eq!(number(&mut connection, next), 55);
    let shown =
        "SELECT count(*) FROM pg_description WHERE objoid IN ('s'::regclass, 'v'::regclass)";
    assert_eq!(number(&mut connection, shown), 2);
}

/// Each client makes its table and fills it in one transaction, while the others do the same. Then two can have used the
/// same number for their sequences, and one has to try again.
#[test]
fn sequences_that_transactions_make_do_not_mix() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path().join("db"), 2).unwrap());
    let clients = (0..6).map(|client| {
        let db = db.clone();
        std::thread::spawn(move || {
            let mut connection = db.connect().unwrap();
            for round in 0..15 {
                let table = format!("t_{client}_{round}");
                let count = 1 + (client * 5 + round) % 7;
                let rows = vec!["(DEFAULT)"; count].join(", ");
                let sql = format!(
                    "BEGIN; CREATE TABLE {table} (id serial PRIMARY KEY); INSERT INTO {table} VALUES {rows}; COMMIT"
                );
                while let Err(e) = connection.run(&sql) {
                    assert_eq!(e.code, "40001", "{e}");
                    connection.run("ROLLBACK").unwrap();
                }
                let sequence = format!("SELECT currval('{table}_id_seq')");
                assert_eq!(number(&mut connection, &sequence), count as i64);
                let next = format!("INSERT INTO {table} DEFAULT VALUES RETURNING id");
                assert_eq!(number(&mut connection, &next), count as i64 + 1);
                if round % 3 == 0 {
                    connection.run(&format!("DROP TABLE {table}")).unwrap();
                    let e = connection.run(&sequence).unwrap_err();
                    assert_eq!(e.code, "42P01");
                }
            }
        })
    });
    for client in clients.collect::<Vec<_>>() {
        client.join().unwrap();
    }
}
