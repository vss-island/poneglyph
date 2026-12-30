//! Enums that change while others use them. What each statement answers is in `tests/slt/enums.slt`.

use std::sync::Arc;

use poneglyph::{Connection, Database};

fn texts(connection: &mut Connection, sql: &str) -> Vec<String> {
    let rows = connection
        .run(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .rows;
    let values = rows.into_iter().flatten();
    values.map(|value| value.to_string()).collect()
}

fn code(connection: &mut Connection, sql: &str) -> String {
    connection.run(sql).expect_err(sql).code.to_string()
}

/// Two clients, and which error the second to commit gets. None of them may leave a table with a type that isn't there or
/// has other labels.
#[test]
fn whoever_uses_an_old_type_has_to_try_again() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 3).unwrap());
    let (mut a, mut b) = (database.connect().unwrap(), database.connect().unwrap());
    let uses = [
        "CREATE TABLE t (id int PRIMARY KEY, s state)",
        "CREATE TABLE t (id int PRIMARY KEY, s state[])",
        "CREATE TABLE t AS SELECT 'new'::state AS s",
        "CREATE VIEW t AS SELECT 'new'::state AS s FROM other",
        "CREATE VIEW t AS SELECT 'new'::state::text AS s",
        "ALTER TABLE other ADD COLUMN s state",
    ];
    a.run("CREATE TABLE other (id int PRIMARY KEY)").unwrap();
    for used in uses {
        for change in [
            "DROP TYPE state",
            "ALTER TYPE state ADD VALUE 'old'",
            "ALTER TYPE state RENAME TO status",
        ] {
            a.run("CREATE TYPE state AS ENUM ('new')").unwrap();
            a.run("BEGIN").unwrap();
            a.run(used).unwrap();
            b.run(change).unwrap();
            assert_eq!(code(&mut a, "COMMIT"), "40001", "{used}, {change}");
            for sql in ["DROP TYPE IF EXISTS state", "DROP TYPE IF EXISTS status"] {
                a.run(sql).unwrap();
            }
        }
    }
    // The other way round.
    a.run("CREATE TYPE state AS ENUM ('new')").unwrap();
    b.run("BEGIN").unwrap();
    b.run("DROP TYPE state").unwrap();
    a.run(uses[0]).unwrap();
    assert_eq!(code(&mut b, "COMMIT"), "40001");
    assert_eq!(
        texts(&mut a, "INSERT INTO t VALUES (1, 'new') RETURNING s"),
        ["new"]
    );
    // Rows for the old labels.
    b.run("BEGIN").unwrap();
    b.run("INSERT INTO t VALUES (2, 'new')").unwrap();
    a.run("ALTER TYPE state ADD VALUE 'old' BEFORE 'new'")
        .unwrap();
    assert_eq!(code(&mut b, "COMMIT"), "40001");
    // Two with one name.
    a.run("BEGIN").unwrap();
    a.run("CREATE TYPE twice AS ENUM ('a')").unwrap();
    b.run("CREATE TYPE twice AS ENUM ('b')").unwrap();
    assert_eq!(code(&mut a, "COMMIT"), "42710");
}

/// The number of a new table isn't known before the commit, and a type mustn't depend on it.
#[test]
fn a_new_type_stays_the_same_if_others_make_tables_meanwhile() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let database = Arc::new(Database::create(&path, 3).unwrap());
    let (mut a, mut b) = (database.connect().unwrap(), database.connect().unwrap());
    a.run("BEGIN").unwrap();
    a.run("CREATE TYPE state AS ENUM ('new', 'done')").unwrap();
    a.run("CREATE TABLE t (id int PRIMARY KEY, s state NOT NULL)")
        .unwrap();
    b.run("CREATE TABLE other (id int PRIMARY KEY)").unwrap();
    a.run("COMMIT").unwrap();
    a.run("INSERT INTO t VALUES (1, 'done'), (2, 'new')")
        .unwrap();
    a.run("ALTER TYPE state ADD VALUE 'waiting' BEFORE 'done'")
        .unwrap();
    a.run("ALTER TYPE state RENAME VALUE 'done' TO 'over'")
        .unwrap();
    b.run("INSERT INTO t VALUES (3, 'waiting')").unwrap();
    let sql = "SELECT s FROM t WHERE s >= 'new'::state ORDER BY s DESC";
    assert_eq!(texts(&mut b, sql), ["over", "waiting", "new"]);
    drop((a, b, database));
    let database = Arc::new(Database::open(&path).unwrap());
    let mut a = database.connect().unwrap();
    assert_eq!(texts(&mut a, sql), ["over", "waiting", "new"]);
    assert_eq!(code(&mut a, "DROP TYPE state"), "2BP01");
    a.run("ALTER TABLE t DROP COLUMN s").unwrap();
    a.run("DROP TYPE state").unwrap();
    drop((a, database));
    // The rows still have its values.
    let database = Arc::new(Database::open(&path).unwrap());
    let mut a = database.connect().unwrap();
    assert_eq!(a.run("SELECT * FROM t ORDER BY id").unwrap().rows.len(), 3);
    a.run("CREATE TYPE state AS ENUM ('x')").unwrap();
    a.run("ALTER TABLE t ADD COLUMN s state DEFAULT 'x'")
        .unwrap();
    assert_eq!(texts(&mut a, "SELECT s FROM t"), ["x"; 3]);
}

/// A plan that was made with the old labels knows the new ones.
#[test]
fn prepared_statements_know_new_labels() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 3).unwrap());
    let mut a = database.connect().unwrap();
    a.run("CREATE TYPE state AS ENUM ('new')").unwrap();
    a.run("CREATE TABLE t (id int PRIMARY KEY, s state)")
        .unwrap();
    a.run("PREPARE add AS INSERT INTO t VALUES ($1, $2)")
        .unwrap();
    a.run("PREPARE has(state) AS SELECT id FROM t WHERE s = $1")
        .unwrap();
    a.run("EXECUTE add(1, 'new')").unwrap();
    assert_eq!(code(&mut a, "EXECUTE add(2, 'old')"), "22P02");
    a.run("ALTER TYPE state ADD VALUE 'old'").unwrap();
    a.run("EXECUTE add(2, 'old')").unwrap();
    assert_eq!(texts(&mut a, "EXECUTE has('old')"), ["2"]);
    a.run("ALTER TYPE state RENAME VALUE 'old' TO 'older'")
        .unwrap();
    assert_eq!(texts(&mut a, "EXECUTE has('older')"), ["2"]);
    assert_eq!(code(&mut a, "EXECUTE has('old')"), "22P02");
}

/// Between two labels there is room for 16 others, if each goes before the last one.
#[test]
fn labels_find_their_places() {
    let dir = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 1).unwrap());
    let mut a = database.connect().unwrap();
    a.run("CREATE TYPE n AS ENUM ('0', 'end')").unwrap();
    let mut expected = vec!["0".to_string()];
    for n in 1..=16 {
        a.run(&format!("ALTER TYPE n ADD VALUE '{n}' BEFORE 'end'"))
            .unwrap();
        expected.push(n.to_string());
    }
    expected.push("end".into());
    assert_eq!(
        code(&mut a, "ALTER TYPE n ADD VALUE '17' BEFORE 'end'"),
        "54000"
    );
    for n in 0..5 {
        a.run(&format!("ALTER TYPE n ADD VALUE 'last {n}'"))
            .unwrap();
        a.run(&format!(
            "ALTER TYPE n ADD VALUE 'first {n}' BEFORE '{}'",
            expected[0]
        ))
        .unwrap();
        expected.push(format!("last {n}"));
        expected.insert(0, format!("first {n}"));
    }
    assert_eq!(
        texts(&mut a, "SELECT unnest(enum_range(NULL::n))"),
        expected
    );
    let labels = |count: usize| {
        let labels = (0..count).map(|n| format!("'{n}'"));
        labels.collect::<Vec<_>>().join(", ")
    };
    a.run(&format!("CREATE TYPE most AS ENUM ({})", labels(1_000)))
        .unwrap();
    assert_eq!(code(&mut a, "ALTER TYPE most ADD VALUE 'more'"), "54000");
    let sql = format!("CREATE TYPE more AS ENUM ({})", labels(1_001));
    assert_eq!(code(&mut a, &sql), "54000");
}
