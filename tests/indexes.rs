//! Indexes that are made and used while clients write. That they change no answer is also in
//! `tests/slt/indexes.slt` and `tests/random_sql.rs`.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use common::{LITTLE_MEMORY, Rng};
use poneglyph::{Backup, Connection, Database, SqlError, Value};

const OWNERS: usize = 50;
const ROWS: usize = 2_000;

const TABLES: &str = "
    CREATE TABLE owners (id int PRIMARY KEY);
    CREATE TABLE items (id int PRIMARY KEY, owner int REFERENCES owners, n int NOT NULL)";

/// Runs a query again while others change its rows faster than it reads them, which can happen on a busy machine, because
/// so little memory keeps few old rows.
fn run_until_slow_enough(connection: &mut Connection, sql: &str) -> Vec<Vec<Value>> {
    let start = Instant::now();
    loop {
        match connection.run(sql) {
            Ok(output) => return output.rows,
            Err(e) if e.code == "40001" && start.elapsed() < Duration::from_secs(30) => {}
            Err(e) => panic!("{sql}: {e:?}"),
        }
    }
}

/// Finds rows through an index, and by looking at every one, which `(…) IS TRUE` leads to. Both are in one
/// statement, so they are as of one time. Returns how many there were.
fn check(connection: &mut Connection, rng: &mut Rng) -> i64 {
    let (one, two) = (rng.below(OWNERS), rng.below(OWNERS));
    let filter = match rng.below(7) {
        // Those of the indexes on expressions and with WHERE.
        4 => format!("@owner + 1 = {one} AND @n < 7"),
        5 => format!("@n > 3 AND @owner = {one}"),
        6 => format!("@n > 6 AND @owner >= {one}"),
        0 => format!("@owner = {one}"),
        1 => format!("@owner IN ({one}, {two}) AND @n > 3"),
        2 => format!("@owner > {one} AND @owner <= {}", one + 2),
        _ => format!("@n >= {} AND @n < 9", 5 + rng.below(4)),
    };
    let [a, b] = ["a.", "b."].map(|table| filter.replace('@', table));
    let mut counts = Vec::new();
    for (left, right) in [
        (format!("({a}) IS TRUE"), b.clone()),
        (a, format!("({b}) IS TRUE")),
    ] {
        let sql = format!(
            "SELECT count(*), count(b.id) FROM items a
             LEFT JOIN items b ON (a.id = b.id AND a.n = b.n) IS TRUE AND {right} WHERE {left}"
        );
        let rows = run_until_slow_enough(connection, &sql);
        assert_eq!(rows[0][0], rows[0][1], "{sql}");
        counts.push(rows[0][0].clone());
    }
    match counts[0] {
        Value::Int(count) => count,
        ref other => panic!("{other:?}"),
    }
}

/// One random change. Another client can be faster.
fn change(connection: &mut Connection, rng: &mut Rng) {
    let id = rng.below(ROWS + 200);
    let owner = match rng.below(OWNERS + 1) {
        OWNERS => "NULL".into(),
        n => n.to_string(),
    };
    let other = rng.below(ROWS);
    let sql = match rng.below(6) {
        0 => format!("INSERT INTO items VALUES ({id}, {owner}, {})", rng.below(9)),
        1 => format!("DELETE FROM items WHERE id = {id}"),
        2 => format!("UPDATE items SET owner = {owner} WHERE id = {id}"),
        3 => format!(
            "UPDATE items SET owner = {owner} WHERE owner = {}",
            id % OWNERS
        ),
        // Two shards, mostly.
        4 => format!("UPDATE items SET n = n + 1 WHERE id IN ({id}, {other}) AND n < 9"),
        _ => format!("UPDATE items SET n = n - 1 WHERE id IN ({id}, {other}) AND n > 0"),
    };
    let result: Result<_, SqlError> = connection.run(&sql);
    if let Err(e) = result {
        assert!(["23505", "40001"].contains(&&*e.code), "{sql}: {e:?}");
    }
}

fn fill(connection: &mut Connection) {
    connection.run(TABLES).unwrap();
    for owner in 0..OWNERS {
        let sql = format!("INSERT INTO owners VALUES ({owner})");
        connection.run(&sql).unwrap();
    }
    for start in (0..ROWS).step_by(200) {
        let rows = (start..start + 200).map(|id| format!("({id}, {}, {})", id % OWNERS, id % 9));
        let rows = rows.collect::<Vec<_>>().join(", ");
        let sql = format!("INSERT INTO items VALUES {rows}");
        connection.run(&sql).unwrap();
    }
}

/// The indexes appear in the middle of all this, and the database stops before, while and after they are
/// filled.
#[test]
fn indexes_have_all_rows_while_these_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    drop(Database::create(&path, 4).unwrap());
    let open =
        |path: &std::path::Path| Arc::new(Database::open_with_memory(path, LITTLE_MEMORY).unwrap());
    let found = AtomicUsize::new(0);
    for round in 0..6 {
        let database = open(&path);
        if round == 0 {
            fill(&mut database.connect().unwrap());
        }
        let is_over = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for client in 0..4 {
                let mut connection = database.connect().unwrap();
                let (is_over, found) = (&is_over, &found);
                scope.spawn(move || {
                    let mut rng = Rng(round * 10 + client);
                    while !is_over.load(Ordering::Relaxed) {
                        change(&mut connection, &mut rng);
                        if rng.one_in(10) {
                            let count = check(&mut connection, &mut rng);
                            found.fetch_add(count as usize, Ordering::Relaxed);
                        }
                    }
                });
            }
            let mut connection = database.connect().unwrap();
            std::thread::sleep(Duration::from_millis(100));
            match round {
                1 => drop(connection.run("CREATE INDEX ON items (owner, n)").unwrap()),
                // The database stops at once.
                3 => {
                    let new = "CREATE INDEX ON items (n); CREATE INDEX ON items ((owner + 1), n)";
                    connection.run(new).unwrap();
                }
                4 => drop(
                    connection
                        .run("CREATE INDEX partial ON items (owner) WHERE n > 3")
                        .unwrap(),
                ),
                _ => {}
            }
            if round != 3 {
                std::thread::sleep(Duration::from_millis(400));
            }
            is_over.store(true, Ordering::Relaxed);
        });
    }
    let found = found.into_inner();
    println!("{found} rows found");
    assert!(found > 1_000);

    // A backup has the indexes too, and their entries are made again.
    let backup = dir.path().join("backup");
    let database = open(&path);
    database.back_up(&backup).unwrap();
    let copy = dir.path().join("copy");
    Backup::open(&backup).unwrap().restore(&copy).unwrap();
    let sql = "SELECT * FROM items ORDER BY id";
    let mut answers = Vec::new();
    for database in [database, open(&copy)] {
        let mut connection = database.connect().unwrap();
        answers.push(connection.run(sql).unwrap().rows);
        let mut rng = Rng(7);
        for _ in 0..50 {
            check(&mut connection, &mut rng);
        }
        let again = connection.run("CREATE INDEX items_owner_n_idx ON items (n)");
        assert_eq!(again.unwrap_err().code, "42P07");
    }
    assert_eq!(answers[0], answers[1]);
}

/// Without an index, a deletion looks at the whole table that refers to its own.
#[test]
fn an_index_makes_deletions_and_queries_fast() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 3).unwrap());
    let mut connection = database.connect().unwrap();
    fill(&mut connection);
    let rows = (0..60_000).map(|i| format!("({}, {}, 5)", ROWS + i, i % (OWNERS - 1)));
    for part in rows.collect::<Vec<_>>().chunks(5_000) {
        let sql = format!("INSERT INTO items VALUES {}", part.join(", "));
        connection.run(&sql).unwrap();
    }
    let last = OWNERS - 1;
    let count = format!("SELECT count(*) FROM items WHERE owner = {last}");
    let refused = format!("DELETE FROM owners WHERE id = {last}");
    let mut time = || {
        let times = (0..10).map(|_| {
            let start = Instant::now();
            let rows = connection.run(&count).unwrap().rows;
            assert_eq!(rows, [[Value::Int(ROWS.div_ceil(OWNERS) as i64)]]);
            let error = connection.run(&refused).unwrap_err();
            assert_eq!(error.code, "23503");
            start.elapsed()
        });
        times.min().unwrap()
    };
    let before = time();
    database
        .connect()
        .unwrap()
        .run("CREATE INDEX ON items (owner)")
        .unwrap();
    let start = Instant::now();
    loop {
        let after = time();
        if after * 5 < before {
            println!("{before:?} without an index, {after:?} with one");
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "{before:?}, {after:?}"
        );
    }
}
