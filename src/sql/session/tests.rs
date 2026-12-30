//! The states of a transaction, and the writes that it keeps until the end.

use futures::executor::block_on;

use super::super::memory::Meter;
use super::super::testing::{line, shop};
use super::*;
use crate::ledger::Ledger;

struct Client {
    session: Session,
    _dir: Option<tempfile::TempDir>,
}

impl Client {
    /// With a table `t` that has the rows 1 to 3.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::create(dir.path(), 2).unwrap());
        let mut client = Self {
            session: Session::new(db),
            _dir: Some(dir),
        };
        client.ok("CREATE TABLE t (id int PRIMARY KEY, n int)");
        client.ok("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
        client
    }

    fn other(&self) -> Self {
        Self {
            session: Session::new(self.session.db.clone()),
            _dir: None,
        }
    }

    /// Runs a script. Returns what the last statement answered, or the code of the error.
    fn run(&mut self, sql: &str) -> Result<String, String> {
        let (outcomes, error) = block_on(self.session.run_script(sql));
        match error {
            Some(e) => Err(e.code.into()),
            None => Ok(match outcomes.last().unwrap() {
                Outcome::Rows { rows, .. } => {
                    rows.iter().map(|r| line(r)).collect::<Vec<_>>().join(", ")
                }
                Outcome::Done(tag) => tag.to_string(),
                Outcome::Changed { tag, count } => format!("{tag} {count}"),
                Outcome::Empty => "nothing".into(),
            }),
        }
    }

    fn ok(&mut self, sql: &str) -> String {
        self.run(sql).unwrap_or_else(|code| panic!("{sql}: {code}"))
    }

    /// Makes only the first step of an ALTER TABLE, as if the server had stopped then.
    fn begin_to_alter(&mut self, sql: &str) {
        let prepared = self.session.prepare(sql, &[]).unwrap();
        let Some(Plan::Alter(alter)) = &prepared.plan else {
            panic!("{sql}");
        };
        let mut open = Open::new(true);
        let (_, unchecked) = open.alter_table(&self.session.db, alter).unwrap();
        assert_eq!(unchecked.unwrap().constraints.len(), 1);
        self.session.transaction = Some(open);
        block_on(self.session.commit()).unwrap();
    }

    fn rows(&mut self) -> String {
        self.ok("SELECT id, n FROM t ORDER BY id")
    }

    fn open(&self) -> &Open {
        self.session.transaction.as_ref().unwrap()
    }
}

#[test]
fn each_statement_leads_to_the_next_state() {
    use Status::*;
    let good = "SELECT 1";
    let bad = "SELECT 1 / 0";
    let aborted = Err(code::FAILED_TRANSACTION.to_string());
    let by_zero = Err(code::DIVISION_BY_ZERO.to_string());
    let done = |tag: &str| Ok(tag.to_string());
    for (from, sql, answer, to) in [
        (Idle, good, done("1"), Idle),
        (Idle, bad, by_zero.clone(), Idle),
        (Idle, "", done("nothing"), Idle),
        (Idle, "BEGIN", done("BEGIN"), InTransaction),
        (Idle, "COMMIT", done("COMMIT"), Idle),
        (Idle, "ROLLBACK", done("ROLLBACK"), Idle),
        (InTransaction, good, done("1"), InTransaction),
        (InTransaction, bad, by_zero, Failed),
        (InTransaction, "SELEC", Err(code::SYNTAX.into()), Failed),
        (InTransaction, "BEGIN", done("BEGIN"), InTransaction),
        (InTransaction, "COMMIT", done("COMMIT"), Idle),
        (InTransaction, "ROLLBACK", done("ROLLBACK"), Idle),
        (Failed, good, aborted.clone(), Failed),
        (Failed, "BEGIN", aborted.clone(), Failed),
        (Failed, "SHOW timezone", aborted, Failed),
        (Failed, "", done("nothing"), Failed),
        // The answer has to say that nothing was committed.
        (Failed, "COMMIT", done("ROLLBACK"), Idle),
        (Failed, "ROLLBACK", done("ROLLBACK"), Idle),
    ] {
        let mut client = Client::new();
        match from {
            Idle => {}
            InTransaction => drop(client.ok("BEGIN")),
            Failed => {
                client.ok("BEGIN; INSERT INTO t VALUES (9, 9)");
                client.run(bad).unwrap_err();
            }
        }
        assert_eq!(client.session.status(), from);
        assert_eq!(client.run(sql), answer, "{sql} when {from:?}");
        assert_eq!(client.session.status(), to, "{sql} when {from:?}");
        if to == Idle {
            assert_eq!(client.rows(), "1 10, 2 20, 3 30", "{sql} when {from:?}");
        }
    }
}

#[test]
fn a_script_is_one_transaction_unless_it_says_otherwise() {
    for (script, after, status) in [
        (
            "DELETE FROM t WHERE id = 1; SELECT 1 / 0",
            "1 10, 2 20, 3 30",
            Status::Idle,
        ),
        (
            "DELETE FROM t WHERE id = 1; COMMIT; SELECT 1 / 0",
            "2 20, 3 30",
            Status::Idle,
        ),
        (
            "DELETE FROM t WHERE id = 1; BEGIN; DELETE FROM t; ROLLBACK",
            "1 10, 2 20, 3 30",
            Status::Idle,
        ),
        (
            "BEGIN; DELETE FROM t WHERE id = 1; COMMIT; DELETE FROM t WHERE id = 2",
            "3 30",
            Status::Idle,
        ),
        (
            "DELETE FROM t; ROLLBACK; DELETE FROM t WHERE id = 3",
            "1 10, 2 20",
            Status::Idle,
        ),
        // A mistake in the text itself is noticed before anything runs.
        (
            "DELETE FROM t; COMMIT; SELEC",
            "1 10, 2 20, 3 30",
            Status::Idle,
        ),
        ("DELETE FROM t; BEGIN", "", Status::InTransaction),
    ] {
        let mut client = Client::new();
        let _ = client.run(script);
        assert_eq!(client.session.status(), status, "{script}");
        assert_eq!(client.rows(), after, "{script}");
    }
}

/// However often a transaction changes a row, the shards hear of it once, and what they should find.
#[test]
fn changes_of_one_row_become_one_write() {
    let mut client = Client::new();
    client.ok("BEGIN; UPDATE t SET n = 11 WHERE id = 1; UPDATE t SET n = n + 1 WHERE id = 1");
    let [Write::Update { steps, .. }] = &*client.open().writes.writes else {
        panic!("{:?}", client.open().writes);
    };
    assert_eq!(steps, &[0, 1].map(StepNumber::new));
    // Now the client has seen the row, so it must still be the same one at the commit.
    assert_eq!(client.rows(), "1 12, 2 20, 3 30");
    let [
        Write::ChangeRow {
            expected, value, ..
        },
    ] = &*client.open().writes.writes
    else {
        panic!("{:?}", client.open().writes);
    };
    assert!(expected.is_some() && value.is_some());
    let expected = *expected;
    client
        .ok("DELETE FROM t WHERE id = 1; INSERT INTO t VALUES (1, 5); DELETE FROM t WHERE id = 1");
    let [
        Write::ChangeRow {
            expected: later,
            value,
            ..
        },
    ] = &*client.open().writes.writes
    else {
        panic!("{:?}", client.open().writes);
    };
    assert_eq!((later, value), (&expected, &None));
    assert_eq!(client.rows(), "2 20, 3 30");
    client.ok("COMMIT");
    assert_eq!(client.rows(), "2 20, 3 30");

    // A new row that is deleted again still must not have been there.
    client.ok("BEGIN; INSERT INTO t VALUES (7, 7); DELETE FROM t WHERE id = 7");
    let [
        Write::ChangeRow {
            expected: None,
            value: None,
            ..
        },
    ] = &*client.open().writes.writes
    else {
        panic!("{:?}", client.open().writes);
    };
    client.other().ok("INSERT INTO t VALUES (7, 70)");
    assert_eq!(client.run("COMMIT"), Err(code::UNIQUE.into()));
    assert_eq!(client.rows(), "2 20, 3 30, 7 70");
}

#[test]
fn keys_can_change_places_in_one_statement() {
    let mut client = Client::new();
    client.ok("UPDATE t SET id = 4 - id");
    assert_eq!(client.rows(), "1 30, 2 20, 3 10");
    client.ok("BEGIN; UPDATE t SET id = id + 1; UPDATE t SET id = id - 1");
    assert_eq!(client.rows(), "1 30, 2 20, 3 10");
    client.ok("COMMIT");
    assert_eq!(client.rows(), "1 30, 2 20, 3 10");
    assert_eq!(client.run("UPDATE t SET id = 5"), Err(code::UNIQUE.into()));
    assert_eq!(
        client.run("UPDATE t SET id = 3 WHERE id = 1"),
        Err(code::UNIQUE.into())
    );
    assert_eq!(client.rows(), "1 30, 2 20, 3 10");
}

#[test]
fn a_duplicate_is_found_as_soon_as_it_can_be() {
    let mut client = Client::new();
    let duplicate = Err(code::UNIQUE.to_string());
    assert_eq!(client.run("INSERT INTO t VALUES (4, 0), (4, 0)"), duplicate);
    client.ok("BEGIN; INSERT INTO t VALUES (4, 0)");
    assert_eq!(client.run("INSERT INTO t VALUES (4, 0)"), duplicate);
    client.ok("ROLLBACK");
    // Rows of others are only seen at the end.
    client.ok("BEGIN; INSERT INTO t VALUES (1, 0)");
    assert_eq!(client.run("COMMIT"), duplicate);
    assert_eq!(client.session.status(), Status::Idle);
    assert_eq!(client.rows(), "1 10, 2 20, 3 30");
}

#[test]
fn rows_that_exist_are_skipped_only_if_asked() {
    let mut client = Client::new();
    let skip = "ON CONFLICT DO NOTHING";
    let insert = format!("INSERT INTO t VALUES (3, 0), (4, 40) {skip}");
    assert_eq!(client.ok(&format!("{insert} RETURNING id")), "4");
    assert_eq!(client.ok(&insert), "INSERT 0 0");
    client.ok("BEGIN; INSERT INTO t VALUES (5, 50)");
    // The transaction knows its own rows, but not yet whether there is a 6.
    let more = format!("INSERT INTO t VALUES (5, 0), (6, 60) {skip}");
    assert_eq!(client.ok(&more), "INSERT 0 1");
    let unsupported = Err(code::UNSUPPORTED.to_string());
    assert_eq!(client.run("SELECT n FROM t"), unsupported);
    client.ok("ROLLBACK; BEGIN");
    assert_eq!(client.run(&format!("{insert} RETURNING id")), unsupported);
    client.ok("ROLLBACK");
    assert_eq!(client.rows(), "1 10, 2 20, 3 30, 4 40");
}

/// The shards hear of a row to insert or change once, with what to do in both cases.
#[test]
fn a_row_can_be_inserted_or_changed() {
    let mut client = Client::new();
    let add = |id, n| {
        format!(
            "INSERT INTO t VALUES ({id}, {n}) ON CONFLICT (id) DO UPDATE SET n = t.n + excluded.n"
        )
    };
    client.ok(&format!("BEGIN; {}; {}", add(7, 1), add(1, 1)));
    client.ok(&format!(
        "{}; UPDATE t SET n = n * 2 WHERE id = 7",
        add(7, 2)
    ));
    let writes = &client.open().writes.writes;
    let [
        Write::Update {
            steps,
            otherwise: Some(new),
            ..
        },
        Write::Update {
            otherwise: Some(one),
            ..
        },
    ] = &**writes
    else {
        panic!("{writes:?}");
    };
    assert_eq!(steps.len(), 3);
    let row = |n| encode_row(&[Value::Int(7), Value::Int(n)]);
    assert_eq!(*new, row(6));
    assert_eq!(*one, encode_row(&[Value::Int(1), Value::Int(1)]));
    // What comes out is different now that others have done the same first.
    let mut other = client.other();
    other.ok(&format!("{}; DELETE FROM t WHERE id = 1", add(7, 70)));
    client.ok("COMMIT");
    assert_eq!(client.rows(), "1 1, 2 20, 3 30, 7 146");

    // A transaction that has seen its new row needs it to be new.
    client.ok(&format!("BEGIN; {}; SELECT * FROM t", add(8, 1)));
    let writes = &client.open().writes.writes;
    let [
        Write::ChangeRow {
            expected: None,
            value: Some(_),
            ..
        },
    ] = &**writes
    else {
        panic!("{writes:?}");
    };
    other.ok(&add(8, 1));
    assert_eq!(client.run("COMMIT"), Err(code::SERIALIZATION.into()));
    // By itself, the statement just tries again.
    assert_eq!(client.ok(&format!("{} RETURNING n", add(8, 1))), "2");
}

/// What a statement has made of the result of a subquery must be right at the commit too.
#[test]
fn a_row_that_a_subquery_has_read_must_stay() {
    for statement in [
        "INSERT INTO t VALUES ((SELECT n FROM t WHERE id = 1), 0)",
        "INSERT INTO t VALUES (9, 0) ON CONFLICT (id) DO UPDATE SET n = (SELECT n FROM t WHERE id = 1)",
        "UPDATE t SET n = n + (SELECT n FROM t WHERE id = 1) WHERE id = 2",
        "UPDATE t SET n = n + (SELECT n FROM t WHERE id = 1) WHERE id = 1",
        "DELETE FROM t WHERE id = 1 AND n IN (SELECT n FROM t)",
        "SELECT (SELECT n FROM t WHERE id = 1)",
        "SELECT * FROM (SELECT n FROM t WHERE id = 1) x",
        "SELECT (SELECT max(n) FROM t x WHERE x.id < t.id) FROM t WHERE id > 1",
        "UPDATE t SET n = (SELECT n FROM t x WHERE x.id = t.id - 1) WHERE id = 2",
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM t x WHERE x.id = t.id - 1 AND n > 0) AND id = 2",
        "INSERT INTO t SELECT 9, n FROM t WHERE id = 1",
        "INSERT INTO t SELECT id + 7, n FROM t ON CONFLICT DO NOTHING",
        "INSERT INTO t SELECT id, 5 FROM t ON CONFLICT (id) DO UPDATE SET n = excluded.n",
        "WITH x AS (SELECT n FROM t) SELECT a.n FROM x a, x b",
        "WITH x AS MATERIALIZED (SELECT n FROM t) INSERT INTO t VALUES (9, (SELECT max(n) FROM x))",
        "WITH x AS MATERIALIZED (SELECT n FROM t) UPDATE t SET n = (SELECT max(n) FROM x) WHERE id = 2",
    ] {
        let mut client = Client::new();
        let mut other = client.other();
        client.ok("BEGIN; UPDATE t SET n = n + 1 WHERE id = 1");
        client.ok(statement);
        other.ok("UPDATE t SET n = 100 WHERE id = 1");
        assert_eq!(client.run("COMMIT"), Err("40001".into()), "{statement}");
        // By itself, the change of the row fits whatever comes before it.
        client.ok("BEGIN; UPDATE t SET n = n + 1 WHERE id = 1");
        other.ok("UPDATE t SET n = 200 WHERE id = 1");
        client.ok("COMMIT");
        assert_eq!(client.ok("SELECT n FROM t WHERE id = 1"), "201");
    }
}

/// The shards can't work out such a change again, so it is only right for the row that the statement has seen.
#[test]
fn a_change_with_a_subquery_for_each_row_needs_the_same_row() {
    for statement in [
        "UPDATE t SET n = n + (SELECT max(id) FROM t x WHERE x.id = t.id) WHERE id = 1",
        "DELETE FROM t WHERE id = 1 AND EXISTS (SELECT 1 FROM t x WHERE x.id = t.id + 1)",
    ] {
        let mut client = Client::new();
        client.ok("BEGIN");
        client.ok(statement);
        client.other().ok("UPDATE t SET n = 100 WHERE id = 1");
        assert_eq!(client.run("COMMIT"), Err("40001".into()), "{statement}");
        client.ok(statement);
    }
}

/// For a few rows, a subquery runs for each by itself. For more, it reads its tables only once.
#[test]
fn a_subquery_for_each_row_has_the_same_result_for_many_rows() {
    const ROWS: usize = 40;
    let mut client = Client::new();
    client.ok("CREATE TABLE a (id int PRIMARY KEY, x int, y numeric)");
    client.ok("CREATE TABLE b (id int PRIMARY KEY, x int, y numeric, z text)");
    for id in 0..ROWS {
        let x = match id % 9 {
            0 => "NULL".into(),
            n => (n * id % 31).to_string(),
        };
        let y = ["1", "1.0", "2.50", "NULL", "-3"][id % 5];
        client.ok(&format!("INSERT INTO a VALUES ({id}, {x}, {y})"));
        client.ok(&format!(
            "INSERT INTO b VALUES ({id}, {x}, {y}, 'z{}')",
            id % 4
        ));
    }
    for within in [
        // With `=`, and what is left to do for each row.
        "SELECT count(*) FROM b WHERE b.x = a.x",
        "SELECT sum(b.y) FROM b WHERE b.x = a.x AND b.y = a.y",
        "SELECT a.y + count(*) FROM b WHERE b.x = a.x HAVING count(*) <> a.id % 3",
        "SELECT count(*) FROM b WHERE b.x = a.x AND b.id < a.id",
        "SELECT z FROM b WHERE b.x = a.x ORDER BY id DESC LIMIT 1",
        "SELECT z FROM b WHERE b.x = a.x ORDER BY b.id = a.id DESC, id LIMIT 1 OFFSET 1",
        "SELECT max(z) FROM b WHERE a.id = b.id + 1 GROUP BY y",
        "SELECT count(*) FROM b JOIN t ON t.id = b.id WHERE b.x = a.x",
        "SELECT count(*) FROM (SELECT * FROM b WHERE id > 5) b WHERE b.x = a.x",
        // Several rows, which is an error only for some.
        "SELECT z FROM b WHERE b.x = a.x",
        "SELECT 1 / (b.id - 20) FROM b WHERE b.id = a.id",
        "SELECT b.id FROM b WHERE b.id = 10 / (a.id - 20)",
        // Where the primary key finds the rows of each one faster.
        "SELECT z FROM b WHERE b.id <= a.id - 2 ORDER BY id DESC LIMIT 1",
        "SELECT sum(y) FROM b WHERE b.id BETWEEN a.id - 2 AND a.x",
        // Without any `=`, or where it can't be separated.
        "SELECT count(*) FROM b WHERE b.id < a.id",
        "SELECT max(z) FROM b WHERE a.x > 20",
        "SELECT count(*) FROM b JOIN t ON t.id = b.id AND b.x < a.x",
        "SELECT count(*) FROM (SELECT * FROM b WHERE b.x = a.x) b",
        "SELECT count(*) FROM b WHERE b.x = a.x AND EXISTS (SELECT 1 FROM t WHERE t.id = b.id)",
        "SELECT count(*) FROM b WHERE b.x = a.x AND b.id > (SELECT min(id) FROM t WHERE id < a.id)",
        // With names for queries, which need the row or don't.
        "WITH w AS (SELECT * FROM b WHERE id > 5) SELECT count(*) FROM w JOIN w v ON w.id = v.id WHERE w.x = a.x",
        "WITH w AS (SELECT * FROM b WHERE b.x = a.x) SELECT count(*) FROM w JOIN w v ON w.id < v.id",
        "WITH w AS (SELECT * FROM b), v AS (SELECT * FROM w WHERE w.x = a.x) SELECT count(*) FROM v, v u, w WHERE w.id = 1",
        "WITH w AS (SELECT a.id n) SELECT count(*) FROM b WHERE b.x = a.x AND EXISTS (SELECT 1 FROM w, w v WHERE w.n > b.id)",
    ] {
        for what in [
            format!("({within})"),
            format!("EXISTS ({within})"),
            format!("'z1' IN (SELECT q::text FROM ({within}) q (q))"),
            format!("('z' || a.id % 4) IN (SELECT z FROM b WHERE b.x = a.x AND EXISTS ({within}))"),
        ] {
            let each: Vec<_> = (0..ROWS)
                .map(|id| client.run(&format!("SELECT {what} FROM a WHERE id = {id}")))
                .collect();
            let all = client.run(&format!("SELECT {what} FROM a ORDER BY id"));
            match each.iter().find(|result| result.is_err()) {
                Some(error) => assert_eq!(&all, error, "{what}"),
                None => {
                    let each: Vec<_> = each.into_iter().map(Result::unwrap).collect();
                    assert_eq!(all, Ok(each.join(", ")), "{what}");
                }
            }
        }
    }
}

/// Every place that names a long text gets a copy of it. Too many would end the whole process.
#[test]
fn a_long_value_of_the_row_around_a_subquery_counts_wherever_it_is() {
    let mut client = Client::new();
    client.ok("CREATE TABLE a (id int PRIMARY KEY, s text)");
    let text = "x".repeat(512 << 10);
    for id in 0..5 {
        client.ok(&format!("INSERT INTO a VALUES ({id}, '{text}')"));
    }
    for (count, result) in [(10, Ok("0".to_string())), (5_000, Err("53200".into()))] {
        let list = vec!["a.s"; count].join(", ");
        for (rows, condition) in [("id = 0", ""), ("true", ""), ("true", "t.id = a.id AND ")] {
            let within = format!("SELECT count(*) FROM t WHERE {condition}'y' IN ({list})");
            let sql = format!("SELECT max(n) FROM (SELECT ({within}) n FROM a WHERE {rows}) x");
            assert_eq!(client.run(&sql), result, "{count} {rows}");
        }
    }
}

/// It isn't shown if nobody needs the value, but it is kept until then.
#[test]
fn the_long_messages_of_failed_subqueries_count() {
    let mut client = Client::new();
    client.ok("CREATE TABLE a (id int PRIMARY KEY)");
    let rows: Vec<_> = (0..200).map(|id| format!("({id})")).collect();
    client.ok(&format!("INSERT INTO a VALUES {}", rows.join(", ")));
    // 8 MiB.
    let long = (0..19).fold("SELECT 'xxxxxxxxxxxxxxxx' s".to_string(), |query, _| {
        format!("SELECT x.s || x.s s FROM ({query}) x")
    });
    let within = format!("SELECT (x.s || a.id)::int FROM ({long}) x");
    for (rows, result) in [(5, Ok("5".to_string())), (200, Err("53200".into()))] {
        let sql = format!(
            "SELECT count(*) FROM a WHERE id < {rows} AND CASE WHEN id < 0 THEN ({within}) = 1 ELSE true END"
        );
        assert_eq!(client.run(&sql), result, "{rows}");
    }
}

/// So a chain of them takes no more stack space than the parser allows.
#[test]
fn many_queries_can_read_each_other() {
    let mut client = Client::new();
    for (from, result) in [("x{}", "1"), ("x{} a, x{} b", "1")] {
        let mut sql = "WITH x0 AS (SELECT 1 AS n)".to_string();
        for i in 1..98 {
            let from = from.replace("{}", &(i - 1).to_string());
            let first = from.split(' ').nth(1).map_or("n", |_| "a.n");
            sql += &format!(", x{i} AS (SELECT {first} FROM {from})");
        }
        assert_eq!(client.ok(&format!("{sql} SELECT n FROM x97")), result);
        // Also if nobody reads the last one.
        assert_eq!(client.ok(&format!("{sql} SELECT 5")), "5");
    }
}

/// It counts as long as somebody can read it.
#[test]
fn the_rows_of_a_query_with_a_name_count_once() {
    let mut client = Client::new();
    client.ok("CREATE TABLE a (id int PRIMARY KEY, s text)");
    let text = "x".repeat(1 << 19);
    for id in 0..20 {
        client.ok(&format!("INSERT INTO a VALUES ({id}, '{text}')"));
    }
    // 10 MiB for each, of 100 MiB.
    let db = client.session.db.clone();
    let _taken = db.join_memory.reserve(924 << 20).unwrap();
    let with = |count: usize| {
        let names: Vec<_> = (0..count)
            .map(|i| format!("x{i} AS MATERIALIZED (SELECT s FROM a)"))
            .collect();
        let last = count - 1;
        format!(
            "WITH {} SELECT (SELECT count(*) FROM x0) + (SELECT count(*) FROM x0) + (SELECT count(*) FROM x{last})",
            names.join(", ")
        )
    };
    assert_eq!(client.ok(&with(2)), "60");
    let all = |count: usize| {
        let reads: Vec<_> = (0..count)
            .map(|i| format!("(SELECT count(*) FROM x{i})"))
            .collect();
        let sql = with(count);
        format!("{} + {}", sql, reads.join(" + "))
    };
    assert_eq!(client.run(&all(20)), Err("53200".into()));
    // Nothing of it counts any more.
    assert_eq!(client.ok(&with(2)), "60");
}

/// A short statement can name a large table many times.
#[test]
fn the_rows_of_a_union_count() {
    let mut client = Client::new();
    client.ok("CREATE TABLE a (id int PRIMARY KEY, s text)");
    let text = "x".repeat(1 << 19);
    for id in 0..20 {
        client.ok(&format!("INSERT INTO a VALUES ({id}, '{text}')"));
    }
    // 10 MiB for each query, of 100 MiB.
    let db = client.session.db.clone();
    let taken = db.join_memory.reserve(924 << 20).unwrap();
    let union = |count: usize| vec!["SELECT id, s FROM a"; count].join(" UNION ALL ");
    client.ok(&union(3));
    assert_eq!(client.run(&union(20)), Err("53200".into()));
    // Only the rows of the result stay.
    let first = format!("{} ORDER BY id LIMIT 1", union(20));
    assert_eq!(client.ok(&first), format!("0 {text}"));
    let other =
        |op| format!("SELECT count(*) FROM (SELECT id, s FROM a {op} SELECT id, s FROM a) x");
    assert_eq!(client.ok(&other("INTERSECT ALL")), "20");
    let rest = db.join_memory.reserve(85 << 20).unwrap();
    assert_eq!(client.run(&other("EXCEPT ALL")), Err("53200".into()));
    drop((taken, rest));
    // After a failure, another shard can take a moment longer to stop.
    let started = std::time::Instant::now();
    while db.join_memory.reserve(1024 << 20).is_err() {
        assert!(started.elapsed().as_secs() < 30, "something still counts");
        std::thread::yield_now();
    }
}

#[test]
fn a_query_cannot_insert_more_than_a_transaction_can_have() {
    let mut client = Client::new();
    client.ok("CREATE TABLE a (id int PRIMARY KEY, s text)");
    let text = "x".repeat(1 << 15);
    client.ok(&format!(
        "INSERT INTO a VALUES (0, '{text}'), (1, '{text}'), (2, '{text}'), (3, '{text}')"
    ));
    let copy = "INSERT INTO a SELECT 100 * (1 + a.id) + 10 * b.id + c.id, a.s FROM a, a b, a c";
    assert_eq!(client.run(copy), Err("54000".into()));
    assert_eq!(client.ok("SELECT count(*) FROM a"), "4");
    client.ok(&format!("{copy} WHERE b.id = 0 AND c.id = 0"));
    assert_eq!(client.ok("SELECT count(*) FROM a"), "8");
}

/// What `ON CONFLICT` doesn't write needs no room in the transaction. But there has to be memory for it.
#[test]
fn rows_that_are_there_can_be_larger_than_a_transaction() {
    let mut client = Client::new();
    client.ok("CREATE TABLE a (id int PRIMARY KEY, x int UNIQUE, n int, s text)");
    let text = "x".repeat(1 << 18);
    let rows: Vec<_> = (0..4).map(|id| format!("({id}, {id}, 0, 'a')")).collect();
    client.ok(&format!("INSERT INTO a VALUES {}", rows.join(", ")));
    let rows: Vec<_> = (0..4)
        .map(|id| format!("({id}, {id}, 0, '{text}')"))
        .collect();
    for new in [
        format!("VALUES {}", rows.join(", ")),
        format!("SELECT id, x, 0, '{text}' FROM a"),
    ] {
        let taken = client.session.db.join_memory.reserve(1023 << 20).unwrap();
        for (action, n) in [("NOTHING", 0), ("UPDATE SET n = a.n + 1", 1)] {
            let on = if n == 0 { "" } else { "(id)" };
            let insert = format!("INSERT INTO a {new} ON CONFLICT {on} DO {action}");
            assert_eq!(client.run(&insert), Err("53200".into()));
        }
        drop(taken);
        for (action, n) in [("NOTHING", 0), ("UPDATE SET n = a.n + 1", 1)] {
            let on = if n == 0 { "" } else { "(id)" };
            client.ok(&format!("INSERT INTO a {new} ON CONFLICT {on} DO {action}"));
            assert_eq!(client.ok("SELECT max(n), max(s) FROM a"), format!("{n} a"));
        }
        client.ok("UPDATE a SET n = 0");
        let too_large =
            format!("INSERT INTO a {new} ON CONFLICT (id) DO UPDATE SET s = excluded.s");
        assert_eq!(client.run(&too_large), Err("54000".into()));
    }
}

/// The query stops after a number of rows, which must not look like all of them.
#[test]
fn a_query_that_finds_too_many_rows_inserts_none() {
    let mut client = Client::new();
    client.ok("CREATE TABLE a (id int PRIMARY KEY, x int UNIQUE)");
    let rows: Vec<_> = (0..40).map(|id| format!("({id}, {id})")).collect();
    client.ok(&format!("INSERT INTO a VALUES {}", rows.join(", ")));
    let from = "FROM a, a b, a c WHERE a.id >= 0";
    for on in ["DO NOTHING", "(id) DO UPDATE SET x = 0 WHERE false"] {
        let insert =
            |more: &str| format!("INSERT INTO a SELECT a.id, a.x {from} {more} ON CONFLICT {on}");
        assert_eq!(client.run(&insert("")), Err("54000".into()));
        client.ok(&insert("AND c.id < 30"));
    }
}

#[test]
fn a_subquery_reads_only_what_can_be_read() {
    let mut client = Client::new();
    client.ok("CREATE TABLE u (id int PRIMARY KEY)");
    client.ok("BEGIN; INSERT INTO t VALUES (1, 1) ON CONFLICT DO NOTHING");
    for statement in [
        "INSERT INTO u VALUES ((SELECT max(id) FROM t))",
        "DELETE FROM u WHERE id IN (SELECT id FROM t)",
        "SELECT (SELECT max(id) FROM t)",
        "SELECT * FROM (SELECT 1 WHERE EXISTS (SELECT id FROM t)) x",
        "INSERT INTO u SELECT id FROM t",
        "SELECT 1 UNION SELECT id FROM t",
        "SELECT rank() OVER (ORDER BY id) FROM t",
        "WITH x AS (SELECT id FROM t) SELECT 1 FROM x, x y",
        "WITH x AS (SELECT id FROM t) INSERT INTO u SELECT x.id FROM x, x y",
        "WITH x AS (SELECT id FROM t) DELETE FROM u WHERE id IN (SELECT x.id FROM x, x y)",
    ] {
        let prepared = client.session.prepare(statement, &[]).unwrap();
        let result = block_on(client.session.run(&prepared, &[]));
        assert_eq!(result.unwrap_err().code, code::UNSUPPORTED, "{statement}");
    }
}

#[test]
fn a_read_only_transaction_writes_nothing() {
    let refused = Err(code::READ_ONLY.to_string());
    for write in [
        "INSERT INTO t VALUES (4, 0)",
        "UPDATE t SET n = 0",
        "DELETE FROM t WHERE false",
        "CREATE TABLE u (id int PRIMARY KEY)",
    ] {
        let mut client = Client::new();
        client.ok("BEGIN READ ONLY; SELECT 1");
        assert_eq!(client.run(write), refused, "{write}");
        client.ok("ROLLBACK; BEGIN; SET TRANSACTION READ ONLY");
        assert_eq!(client.run(write), refused, "{write}");
        client.ok("ROLLBACK");
        // It only counts for that transaction.
        client.ok(write);
    }
    let mut client = Client::new();
    client.ok("BEGIN READ ONLY");
    let writable = "SET TRANSACTION READ WRITE";
    assert_eq!(client.run(writable), Err(code::ACTIVE_TRANSACTION.into()));
}

#[test]
fn a_new_table_is_there_after_the_commit() {
    let mut client = Client::new();
    let mut other = client.other();
    let exists = Err(code::DUPLICATE_TABLE.to_string());
    client.ok("BEGIN; CREATE TABLE u (id int PRIMARY KEY)");
    assert_eq!(client.run("CREATE TABLE u (id int PRIMARY KEY)"), exists);
    client.ok("ROLLBACK; BEGIN; CREATE TABLE u (id int PRIMARY KEY)");
    client.ok("CREATE TABLE IF NOT EXISTS u (id int PRIMARY KEY)");
    // Nobody else can see it yet.
    client.ok("SELECT 1 FROM u");
    assert_eq!(other.run("SELECT 1 FROM u"), Err(code::NO_TABLE.into()));
    client.ok("ROLLBACK");
    assert_eq!(client.run("SELECT 1 FROM u"), Err(code::NO_TABLE.into()));
    other.ok("BEGIN; CREATE TABLE u (id int PRIMARY KEY)");
    client.ok("CREATE TABLE u (id int PRIMARY KEY); INSERT INTO u VALUES (1)");
    assert_eq!(other.run("COMMIT"), exists);
    assert_eq!(other.ok("SELECT id FROM u"), "1");
}

#[test]
fn the_time_stands_still_in_a_transaction() {
    let mut client = Client::new();
    client.ok("BEGIN");
    let first = client.ok("SELECT now()");
    std::thread::sleep(Duration::from_millis(2));
    assert_eq!(client.ok("SELECT now()"), first);
    client.ok("COMMIT");
    assert_ne!(client.ok("SELECT now()"), first);
}

#[test]
fn a_statement_says_what_it_needs_and_returns() {
    let mut client = Client::new();
    let mut prepare = |sql: &str, types: &[Option<Type>]| {
        let prepared = client.session.prepare(sql, types)?;
        let columns = prepared.columns().map(|columns| {
            let columns = columns.into_iter().map(|c| (c.name, c.ty));
            columns.collect::<Vec<_>>()
        });
        Ok::<_, SqlError>((prepared.params.clone(), columns))
    };
    let column = |name: &str, ty| Some(vec![(name.to_string(), ty)]);
    for (sql, params, columns) in [
        (
            "SELECT n FROM t WHERE id = $1",
            vec![Type::Int4],
            column("n", Type::Int4),
        ),
        ("INSERT INTO t VALUES ($1, 2)", vec![Type::Int4], None),
        (
            "DELETE FROM t RETURNING id",
            vec![],
            column("id", Type::Int4),
        ),
        ("UPDATE t SET n = $1", vec![Type::Int4], None),
        ("SHOW timezone", vec![], column("timezone", Type::Text)),
        // One that isn't used is text.
        (
            "SELECT $2::int AS a",
            vec![Type::Text, Type::Int4],
            column("a", Type::Int4),
        ),
        ("BEGIN", vec![], None),
        ("", vec![], None),
    ] {
        assert_eq!(prepare(sql, &[]).unwrap(), (params, columns), "{sql}");
    }
    let known = prepare("SELECT $1", &[Some(Type::Bool)]).unwrap();
    assert_eq!(known, (vec![Type::Bool], column("?column?", Type::Bool)));
    let several = prepare("SELECT 1; SELECT 2", &[]).unwrap_err();
    assert_eq!(several.code, code::SYNTAX);
    let backup = prepare("BACKUP TO '/a'", &[]).unwrap().1.unwrap();
    assert_eq!(backup.len(), 3);
    assert_eq!(client.run("SELECT $1"), Err(code::NO_PARAMETER.into()));
}

/// The rows of an INSERT, with parameters and the limits of the columns.
#[test]
fn new_rows_are_checked_against_their_columns() {
    let shop = shop();
    let rows = |sql: &str, params: &[Value]| {
        let insert = super::super::testing::insert(sql, &shop);
        let rows = insert::rows(
            &insert,
            params,
            &Value::Timestamptz(5),
            Vec::new(),
            &Answers::default(),
            &mut Meter::default().reserve(0).unwrap(),
        );
        rows.map(|rows| rows.iter().map(|r| line(&r.values)).collect::<Vec<_>>())
            .map_err(|e| e.code.to_string())
    };
    let id = "00000000-0000-0000-0000-000000000001";
    let person = |name: &str| {
        rows(
            &format!("INSERT INTO people VALUES ('{id}', '{name}')"),
            &[],
        )
    };
    let at = Value::Timestamptz(5);
    assert_eq!(
        person("Alice").unwrap(),
        [format!("{id} Alice {at} false").replace("false", &Value::Bool(false).to_string())]
    );
    // Only spaces can be cut off.
    assert_eq!(person("Alice  "), person("Alice"));
    assert_eq!(person("Alice B"), Err(code::TOO_LONG.into()));
    let two = [Value::Int(7), Value::Null];
    assert_eq!(
        rows("INSERT INTO items VALUES ($1, 'a', 1, $1)", &two).unwrap(),
        ["7 a 1 7"]
    );
    let missing = rows("INSERT INTO items VALUES ($1, 'a', 1, $2)", &two);
    assert_eq!(missing, Err(code::NOT_NULL.into()));
    let key = rows("INSERT INTO items VALUES ($2, 'a', 1, $1)", &two);
    assert_eq!(key, Err(code::NOT_NULL.into()));
}

/// Reading a few rows of one shard must leave its thread to other clients. This kind of runtime has only
/// one, and `block_in_place` panics there.
#[test]
fn a_small_select_does_not_block_the_thread() {
    let mut client = Client::new();
    client.ok("CREATE TABLE lines (page int, line int, n int, PRIMARY KEY (page, line))");
    client.ok("INSERT INTO lines VALUES (1, 1, 7), (1, 2, 5), (1, 3, 6)");
    client.ok("CREATE INDEX ON lines (page, n)");
    client.ok("BEGIN; INSERT INTO lines VALUES (1, 4, 4)");
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    let runtime = runtime.unwrap();
    for (sql, expected) in [
        ("SELECT n FROM t WHERE id = 2", vec!["20"]),
        ("SELECT n FROM t WHERE id = 4", vec![]),
        ("SELECT n FROM t WHERE id = 2 LIMIT 0", vec![]),
        (
            "SELECT n FROM lines WHERE page = 1 ORDER BY n LIMIT 2 OFFSET 1",
            vec!["5", "6"],
        ),
        ("SELECT sum(n) FROM lines WHERE page = 1", vec!["22"]),
        (
            "SELECT line FROM lines WHERE page = 1 AND n < 6",
            vec!["4", "2"],
        ),
    ] {
        let (outcomes, error) = runtime.block_on(client.session.run_script(sql));
        assert!(error.is_none(), "{sql}: {error:?}");
        let Some(Outcome::Rows { rows, .. }) = outcomes.last() else {
            panic!("{sql} returned no rows");
        };
        let rows: Vec<_> = rows.iter().map(|r| line(r)).collect();
        assert_eq!(rows, expected, "{sql}");
    }
}

#[test]
fn a_select_with_many_rows_of_one_shard_is_complete() {
    let mut client = Client::new();
    client.ok("CREATE TABLE lines (page int, line int, n int, PRIMARY KEY (page, line))");
    let rows = |from: i32| (from..from + 1_500).map(|i| format!("(1, {i}, {})", -i));
    let insert = |from| {
        let rows = rows(from).collect::<Vec<_>>().join(", ");
        format!("INSERT INTO lines VALUES {rows}")
    };
    client.ok(&insert(0));
    let sql = "SELECT line FROM lines WHERE page = 1 ORDER BY n";
    let expected = |count: i32| (0..count).rev().map(|i| i.to_string()).collect::<Vec<_>>();
    assert_eq!(client.ok(sql), expected(1_500).join(", "));
    // Now with as many of its own.
    client.ok("BEGIN");
    client.ok(&insert(1_500));
    assert_eq!(client.ok(sql), expected(3_000).join(", "));
}

/// These read one shard, but could take their thread too long. On a runtime with one thread,
/// `block_in_place` panics, which shows that they use it.
#[test]
fn a_select_with_much_work_gets_a_thread_of_its_own() {
    let list = (1..=100).map(|i| i.to_string()).collect::<Vec<_>>();
    let list = list.join(", ");
    let in_lists =
        format!("SELECT n FROM lines WHERE page = 1 AND line IN ({list}) AND n IN ({list})");
    let by_index =
        format!("SELECT a FROM indexed WHERE page = 1 AND a IN ({list}) AND b IN ({list})");
    let large = format!("INSERT INTO texts VALUES (1, 1, '{}')", "x".repeat(100_000));
    let many = (0..101)
        .map(|i| format!("(1, {i}, '')"))
        .collect::<Vec<_>>();
    let many = format!("INSERT INTO texts VALUES {}", many.join(", "));
    let count = "SELECT count(*) FROM texts WHERE page = 1 AND line >= 0";
    for (own, sql, expected) in [
        ("SELECT 1", in_lists.as_str(), "7"),
        ("SELECT 1", by_index.as_str(), "7"),
        (&large, count, "1"),
        (&many, count, "101"),
    ] {
        let mut client = Client::new();
        client.ok("CREATE TABLE lines (page int, line int, n int, PRIMARY KEY (page, line, n))");
        client.ok("CREATE TABLE texts (page int, line int, s text, PRIMARY KEY (page, line))");
        client.ok("CREATE TABLE indexed (page int, id int, a int, b int, PRIMARY KEY (page, id))");
        client.ok("CREATE INDEX ON indexed (page, a, b)");
        client.ok("INSERT INTO lines VALUES (1, 1, 7)");
        client.ok("INSERT INTO indexed VALUES (1, 1, 7, 8)");
        client.ok("BEGIN");
        client.ok(own);
        assert_eq!(client.ok(sql), expected);
        let runtime = tokio::runtime::Builder::new_current_thread().build();
        let runtime = runtime.unwrap();
        let run = || runtime.block_on(client.session.run_script(sql));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run));
        assert!(result.is_err(), "{own:.30}: {sql:.60}");
    }
}

/// After a restart, a shard doesn't know what needed its rows before. If its clock was ahead of the others, that
/// must not look like something that came after the deletion.
#[test]
fn a_restart_does_not_get_in_the_way_of_deletions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    drop(Database::create(&path, 4).unwrap());
    // With so little memory, the shards don't read their logs from the beginning.
    let open = || Arc::new(Database::open_with_memory(&path, 1).unwrap());
    let run = |session: &mut Session, sql: &str| block_on(session.run_script(sql)).1;
    let db = open();
    let mut session = Session::new(db.clone());
    let sql = "CREATE TABLE items (id int PRIMARY KEY)";
    assert!(run(&mut session, sql).is_none());
    let hour = Duration::from_secs(3_600);
    for id in 0..20 {
        // Each of these brings the clock of only one shard further ahead.
        db.ledger
            .saw(db.ledger.snapshot().unwrap().saturating_add(hour));
        let sql = format!("INSERT INTO items VALUES ({id})");
        assert!(run(&mut session, &sql).is_none());
    }
    drop((session, db));

    let mut session = Session::new(open());
    for id in 0..20 {
        if id == 10 {
            // This loads the tables again.
            let sql = "CREATE TABLE more (id int PRIMARY KEY)";
            assert!(run(&mut session, sql).is_none());
        }
        let sql = format!("BEGIN; DELETE FROM items WHERE id = {id}; COMMIT");
        let error = run(&mut session, &sql);
        assert!(error.is_none(), "{id}: {error:?}");
    }
}

/// The same if a shard is away, whose clock nobody can know then.
#[test]
fn a_lost_shard_does_not_get_in_the_way_of_deletions_from_others() {
    for has_other_nodes in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let db = Arc::new(Database::create(&path, 4).unwrap());
        let mut session = Session::new(db.clone());
        let run = |session: &mut Session, sql: &str| block_on(session.run_script(sql)).1;
        let sql = "CREATE TABLE items (id int PRIMARY KEY)";
        assert!(run(&mut session, sql).is_none());
        let items = db.catalog().table("items").unwrap().clone();
        let shard = |id: &i64| {
            items
                .row_key(&[Value::Int(*id)])
                .shard(db.ledger.shard_count())
        };
        let ids: Vec<_> = (0..).filter(|id| shard(id).0 == 1).take(20).collect();
        let lost = crate::types::ShardId(2);
        drop((session, db));
        // With so little memory, the shards don't read their logs from the beginning.
        let db = Arc::new(Database::open_with_memory(&path, 1).unwrap());
        let mut session = Session::new(db.clone());
        let hour = Duration::from_secs(3_600);
        for id in &ids {
            // This brings the clock of only one shard further ahead.
            db.ledger
                .saw(db.ledger.snapshot().unwrap().saturating_add(hour));
            let sql = format!("INSERT INTO items VALUES ({id})");
            assert!(run(&mut session, &sql).is_none());
        }
        drop((session, db));

        let ledger = Ledger::open_with_memory(&path, 1).unwrap();
        let question = crate::question::Tables { until: None };
        ledger
            .actors
            .places()
            .ask(lost, question, |_| panic!("a bug"));
        while !ledger.has_failed(lost) {
            std::thread::yield_now();
        }
        let db = Arc::new(Database::new(ledger, has_other_nodes).unwrap());
        let mut session = Session::new(db);
        let sql = format!("BEGIN; DELETE FROM items WHERE id = {}; COMMIT", ids[0]);
        // With other nodes, the first try can fail.
        let errors: Vec<_> = (0..2).map(|_| run(&mut session, &sql)).collect();
        assert!(errors[1].is_none(), "{has_other_nodes}: {errors:?}");
        assert!(has_other_nodes || errors[0].is_none(), "{errors:?}");
    }
}

/// Shards can have clocks that are ahead of others. A row that is made after somebody has looked for such rows
/// must still get a later time, also in a table that is new.
#[test]
fn a_new_table_has_no_rows_from_before_a_search() {
    for has_other_nodes in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let open = |ledger| Arc::new(Database::new(ledger, has_other_nodes).unwrap());
        let db = open(Ledger::create(&path, 4).unwrap());
        let mut session = Session::new(db.clone());
        let run = |session: &mut Session, sql: &str| block_on(session.run_script(sql)).1;
        let sql = "CREATE TABLE parents (id int PRIMARY KEY)";
        assert!(run(&mut session, sql).is_none());
        let parents = db.catalog().table("parents").unwrap().clone();
        let key = |id| parents.row_key(&[Value::Int(id)]);
        let shard = |id: &i64| key(*id).shard(db.ledger.shard_count()).0;
        let ahead = (0..).find(|id| shard(id) == 3).unwrap();
        // The child has the same key, so it is on the same shard.
        let parent = (0..).find(|id| shard(id) == 1).unwrap();
        let sql = format!("INSERT INTO parents VALUES ({parent})");
        assert!(run(&mut session, &sql).is_none());
        // Only the clock of this shard is an hour ahead after the restart.
        let hour = Duration::from_secs(3_600);
        db.ledger
            .saw(db.ledger.snapshot().unwrap().saturating_add(hour));
        let sql = format!("INSERT INTO parents VALUES ({ahead})");
        assert!(run(&mut session, &sql).is_none());
        drop((session, db));

        let db = open(Ledger::open(&path).unwrap());
        let mut session = Session::new(db.clone());
        let (until, catalog) = db.time_and_catalog().unwrap();
        assert_eq!(catalog.referrers("parents").count(), 0);
        let sql = format!(
            "CREATE TABLE children (id int PRIMARY KEY REFERENCES parents); \
             INSERT INTO children VALUES ({parent})"
        );
        assert!(run(&mut session, &sql).is_none());
        // Making the row once more says when it was made.
        let again = Write::InsertRow {
            key: key(parent),
            value: encode_row(&[Value::Int(parent)]),
        };
        let again = Transaction {
            writes: vec![again],
            ..Transaction::new()
        };
        let receipt = block_on(db.ledger.commit(again)).unwrap();
        let expected = Some(receipt.duplicates[0].posted_at);
        let deletion = Transaction {
            writes: vec![Write::ChangeRow {
                key: key(parent),
                expected,
                value: None,
            }],
            unreferenced: [(parents.number, until)].into(),
            ..Transaction::new()
        };
        let result = block_on(db.ledger.commit(deletion));
        assert!(
            matches!(result, Err(Error::Rejected(Reject::Referenced(0)))),
            "{has_other_nodes}: {result:?}"
        );
    }
}

/// Otherwise the foreign key would be about the key of another table than the one that is there.
#[test]
fn a_new_table_does_not_refer_to_one_that_somebody_else_made() {
    let mut a = Client::new();
    let mut b = a.other();
    a.ok("BEGIN; CREATE TABLE IF NOT EXISTS firms (id int PRIMARY KEY)");
    a.ok("CREATE TABLE staff (id int PRIMARY KEY, firm int REFERENCES firms)");
    b.ok("CREATE TABLE firms (country int, id int, PRIMARY KEY (country, id))");
    assert_eq!(a.run("COMMIT"), Err(code::DUPLICATE_TABLE.into()));
    assert_eq!(a.run("SELECT * FROM staff"), Err(code::NO_TABLE.into()));
}

/// Clients only try again if the code says that others were in the way.
#[test]
fn a_table_that_changes_before_the_commit_is_not_missing() {
    let mut a = Client::new();
    let mut b = a.other();
    a.ok("CREATE TABLE firms (id int PRIMARY KEY, n int, CONSTRAINT one UNIQUE (n))");
    a.ok("INSERT INTO firms VALUES (1, 1)");
    // The COMMIT looks for the value.
    a.ok("BEGIN; UPDATE firms SET n = NULL WHERE id = 1; INSERT INTO firms VALUES (2, 1)");
    b.ok("ALTER TABLE firms DROP CONSTRAINT one");
    assert_eq!(a.run("COMMIT"), Err(code::SERIALIZATION.into()));
    // This name is really missing, also after others have changed something.
    a.ok("BEGIN");
    assert_eq!(a.run("SELECT 'nope'::regclass"), Err(code::NO_TABLE.into()));
    a.ok("ROLLBACK");
}

/// The first row that it writes is for the table as it was, and the second one has a column more.
#[test]
fn a_transaction_with_rows_for_two_definitions_has_to_start_again() {
    let mut a = Client::new();
    let mut b = a.other();
    a.ok("CREATE TABLE firms (id int PRIMARY KEY, n int UNIQUE)");
    a.ok("INSERT INTO firms VALUES (1, 1)");
    a.ok("BEGIN; UPDATE firms SET n = 2 WHERE id = 1");
    b.ok("ALTER TABLE firms ADD COLUMN more int");
    a.ok("INSERT INTO firms VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET n = 9");
    assert_eq!(a.run("COMMIT"), Err(code::SERIALIZATION.into()));
}

/// A transaction from before the constraint can write a row just after a deletion has searched for such rows. The
/// shards don't know that this row needs the deleted one.
#[test]
fn a_foreign_key_is_not_valid_while_older_deletions_can_come() {
    for (refers_to, sql) in [
        ("p", "CREATE TABLE p (id int PRIMARY KEY, n int)"),
        ("c", ""),
    ] {
        let mut a = Client::new();
        a.ok("CREATE TABLE c (id int PRIMARY KEY, p int)");
        if !sql.is_empty() {
            a.ok(sql);
        }
        a.ok(&format!("INSERT INTO {refers_to} VALUES (7)"));
        a.ok(&format!(
            "ALTER TABLE c ADD CONSTRAINT f FOREIGN KEY (p) REFERENCES {refers_to} NOT VALID"
        ));
        let mut b = a.other();
        b.ok(&format!("BEGIN; DELETE FROM {refers_to} WHERE id = 7"));
        // This is how it arrives: without a word about the row that it refers to.
        let db = a.session.db.clone();
        let table = db.catalog().table("c").unwrap().clone();
        let row = [Value::Int(1), Value::Int(7)];
        let old = Transaction {
            writes: vec![Write::InsertRow {
                key: table.row_key(&row),
                value: encode_row(&row),
            }],
            versions: [(table.number, table.version)].into(),
            ..Transaction::new()
        };
        block_on(db.ledger.commit(old)).unwrap();
        a.ok("ALTER TABLE c VALIDATE CONSTRAINT f");
        assert_eq!(b.run("COMMIT"), Err(code::SERIALIZATION.into()));
        let sql = format!("DELETE FROM {refers_to} WHERE id = 7");
        assert_eq!(b.run(&sql), Err(code::REFERENCE.into()));
    }
}

/// The server can stop after the new definition is there, and before anybody has looked at the old rows.
#[test]
fn a_constraint_that_nobody_has_checked_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let client = |db| Client {
        session: Session::new(Arc::new(db)),
        _dir: None,
    };
    let mut a = client(Database::create(&path, 2).unwrap());
    a.ok("CREATE TABLE p (id int PRIMARY KEY)");
    a.ok("CREATE TABLE c (id int PRIMARY KEY, p int, n int)");
    a.ok("INSERT INTO c VALUES (1, 5, NULL), (2, NULL, -1)");
    for sql in [
        "ALTER TABLE c ALTER n SET NOT NULL",
        "ALTER TABLE c ADD CONSTRAINT above CHECK (n > 0)",
        "ALTER TABLE c ADD CONSTRAINT f FOREIGN KEY (p) REFERENCES p",
    ] {
        a.begin_to_alter(sql);
    }
    drop(a);

    let mut a = client(Database::open(&path).unwrap());
    let nullable = "SELECT is_nullable FROM information_schema.columns \
                    WHERE table_name = 'c' AND column_name = 'n'";
    assert_eq!(a.ok(nullable), "YES");
    for (sql, error) in [
        ("INSERT INTO c VALUES (3, NULL, NULL)", code::NOT_NULL),
        ("INSERT INTO c VALUES (3, NULL, 0)", code::CHECK),
        ("INSERT INTO c VALUES (3, 5, 1)", code::REFERENCE),
        ("ALTER TABLE c VALIDATE CONSTRAINT above", code::CHECK),
        ("ALTER TABLE c VALIDATE CONSTRAINT f", code::REFERENCE),
    ] {
        assert_eq!(a.run(sql), Err(error.into()), "{sql}");
    }
    a.ok("DELETE FROM c");
    a.ok("INSERT INTO c VALUES (1, NULL, 1)");
    a.ok("ALTER TABLE c VALIDATE CONSTRAINT above, VALIDATE CONSTRAINT f, ALTER n SET NOT NULL");
    assert_eq!(a.ok(nullable), "NO");
}

/// As long as some rows can be without their entries, whoever changes a row has to find out whether it has one.
#[test]
fn a_unique_constraint_that_is_not_filled_can_be_used_and_filled_later() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let client = |db| Client {
        session: Session::new(Arc::new(db)),
        _dir: None,
    };
    let mut a = client(Database::create(&path, 3).unwrap());
    a.ok("CREATE TABLE c (id int PRIMARY KEY, u int)");
    a.ok("INSERT INTO c VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7)");
    a.begin_to_alter("ALTER TABLE c ADD CONSTRAINT one UNIQUE (u)");
    drop(a);

    let mut a = client(Database::open(&path).unwrap());
    let not_unique = Err(code::UNIQUE.to_string());
    a.ok("INSERT INTO c VALUES (11, 11), (12, 12), (13, 13), (14, 14)");
    assert_eq!(a.run("INSERT INTO c VALUES (20, 11)"), not_unique);
    // It isn't there yet for this.
    assert_eq!(
        a.run("INSERT INTO c VALUES (20, 11) ON CONFLICT (u) DO NOTHING"),
        Err(code::BAD_REFERENCE.into())
    );
    assert_eq!(
        a.ok("INSERT INTO c VALUES (20, 11) ON CONFLICT DO NOTHING"),
        "INSERT 0 0"
    );
    // Nobody knows yet that there are others with these values.
    a.ok("INSERT INTO c VALUES (21, 1), (22, 2), (23, 3)");
    assert_eq!(a.run("ALTER TABLE c VALIDATE CONSTRAINT one"), not_unique);
    // These have no entry, or that of another row.
    a.ok("DELETE FROM c WHERE id = 1");
    assert_eq!(a.run("INSERT INTO c VALUES (30, 1)"), not_unique);
    a.ok("UPDATE c SET u = NULL WHERE id = 2");
    assert_eq!(a.run("INSERT INTO c VALUES (30, 2)"), not_unique);
    a.ok("UPDATE c SET u = 104 WHERE id = 4");
    a.ok("INSERT INTO c VALUES (24, 4)");
    a.ok("UPDATE c SET id = 105 WHERE id = 5");
    assert_eq!(a.run("INSERT INTO c VALUES (30, 5)"), not_unique);
    assert_eq!(a.run("UPDATE c SET id = 103 WHERE id = 3"), not_unique);
    a.ok("DELETE FROM c WHERE id = 23");
    // These have one.
    a.ok("DELETE FROM c WHERE id = 11");
    a.ok("INSERT INTO c VALUES (31, 11)");
    a.ok("UPDATE c SET id = 112 WHERE id = 12");
    assert_eq!(a.run("INSERT INTO c VALUES (30, 12)"), not_unique);
    a.ok("UPDATE c SET u = 113 WHERE id = 13");
    a.ok("INSERT INTO c VALUES (30, 13)");

    a.ok("ALTER TABLE c VALIDATE CONSTRAINT one");
    let values = a.ok("SELECT u FROM c WHERE u IS NOT NULL");
    for u in values.split(", ") {
        assert_eq!(
            a.run(&format!("INSERT INTO c VALUES (50, {u})")),
            not_unique
        );
        let sql = format!("INSERT INTO c VALUES (50, {u}) ON CONFLICT (u) DO NOTHING");
        assert_eq!(a.ok(&sql), "INSERT 0 0");
    }
    a.ok("DELETE FROM c");
    for u in 0..200 {
        a.ok(&format!("INSERT INTO c VALUES ({u}, {u})"));
    }
}

/// Somebody changes a row and has looked whether it has an entry. Before that is committed, the row gets one.
#[test]
fn an_entry_that_is_made_meanwhile_is_noticed() {
    for (sql, others) in [
        ("DELETE FROM t WHERE id = 1", ""),
        ("UPDATE t SET n = 11 WHERE id = 1", ""),
        ("UPDATE t SET id = 4 WHERE id = 1", ""),
        // Another row has the value, until it gives way.
        ("DELETE FROM t WHERE id = 1", "INSERT INTO t VALUES (9, 10)"),
    ] {
        let mut a = Client::new();
        let mut b = a.other();
        a.begin_to_alter("ALTER TABLE t ADD CONSTRAINT one UNIQUE (n)");
        if !others.is_empty() {
            a.ok(others);
        }
        b.ok(&format!("BEGIN; {sql}"));
        let mut open = b.session.transaction.take().unwrap();
        open.keep_unique_values(&b.session.db).unwrap();
        open.name_versions();
        a.ok("DELETE FROM t WHERE id = 9");
        let constraint = Constraint::Unique {
            name: "one".into(),
            index: None,
        };
        let table = a.session.db.catalog().table("t").unwrap().number;
        assert!(block_on(a.session.fill_unique(table, &constraint)).unwrap());
        let e = block_on(b.session.db.ledger.commit(open.writes)).unwrap_err();
        let is_noticed = matches!(
            e,
            Error::Rejected(Reject::AlreadyExists(_) | Reject::RowChanged(_))
        );
        assert!(is_noticed, "{sql}: {e:?}");
        // Without BEGIN, it is tried again.
        b.ok(sql);
        a.ok("ALTER TABLE t VALIDATE CONSTRAINT one");
        a.ok("DELETE FROM t");
        a.ok("INSERT INTO t VALUES (1, 10), (2, 11), (3, 20), (4, 30)");
    }
}

/// Two old rows can have the same value, and one transaction can change both of them.
#[test]
fn an_entry_goes_with_its_row_also_if_others_had_the_value() {
    for sql in [
        "DELETE FROM t WHERE n = 10",
        "UPDATE t SET n = NULL WHERE n = 10",
        "BEGIN; DELETE FROM t WHERE id = 9; DELETE FROM t WHERE id = 1; COMMIT",
        "BEGIN; DELETE FROM t WHERE id = 1; DELETE FROM t WHERE id = 9; COMMIT",
        "BEGIN; DELETE FROM t WHERE id = 9; DELETE FROM t WHERE id = 0; DELETE FROM t WHERE id = 1; COMMIT",
        // One of them stays, or a new one gets the value.
        "BEGIN; UPDATE t SET id = 11 WHERE id = 1; DELETE FROM t WHERE id = 9; COMMIT",
        "BEGIN; UPDATE t SET id = 19 WHERE id = 9; DELETE FROM t WHERE id = 1; COMMIT",
        "BEGIN; DELETE FROM t WHERE id = 1; DELETE FROM t WHERE id = 9; INSERT INTO t VALUES (5, 10); COMMIT",
        "BEGIN; UPDATE t SET n = 10 WHERE id = 1; DELETE FROM t WHERE id = 9; COMMIT",
        "BEGIN; UPDATE t SET n = 10 WHERE id = 9; DELETE FROM t WHERE id = 1; COMMIT",
        "BEGIN; SELECT * FROM t WHERE id = 1 FOR UPDATE; UPDATE t SET n = 10 WHERE id = 1; DELETE FROM t WHERE id = 9; COMMIT",
    ] {
        for has_entry in [1, 9] {
            let mut a = Client::new();
            a.ok("INSERT INTO t VALUES (9, 10)");
            a.begin_to_alter("ALTER TABLE t ADD CONSTRAINT one UNIQUE (n)");
            // Only this one gets an entry.
            a.ok(&format!("UPDATE t SET n = 77 WHERE id = {has_entry}"));
            a.ok(&format!("UPDATE t SET n = 10 WHERE id = {has_entry}"));
            a.ok(sql);
            a.ok("ALTER TABLE t VALIDATE CONSTRAINT one");
            let left = a.ok("SELECT count(*) FROM t WHERE n = 10");
            let again = a.run("INSERT INTO t VALUES (50, 10)");
            assert_eq!(
                again.is_ok(),
                left == "0",
                "{sql}, {has_entry}: {left} left"
            );
        }
    }
}

/// Random changes by transactions while some rows have no entry. Every entry is that of a row, and in the end every row
/// has one.
#[test]
fn entries_are_right_while_a_constraint_is_not_filled() {
    let scale = std::env::var("PONEGLYPH_TEST_SCALE").map_or(1, |n| n.parse::<u64>().unwrap());
    for seed in 0..60 * scale {
        let mut state = seed * 7919 + 1;
        let mut below = move |n: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % n
        };
        let mut a = Client::new();
        a.ok("DELETE FROM t");
        let rows = (0..8).map(|id: u64| format!("({id}, {})", below(5)));
        let rows: Vec<_> = rows.collect();
        a.ok(&format!("INSERT INTO t VALUES {}", rows.join(", ")));
        a.begin_to_alter("ALTER TABLE t ADD CONSTRAINT one UNIQUE (n)");
        let mut done = Vec::new();
        for _ in 0..15 {
            let count = 1 + below(4);
            let mut sql = String::from("BEGIN; ");
            for _ in 0..count {
                let (id, other, n) = (below(8), below(8), below(5));
                sql += &match below(8) {
                    0 => format!("DELETE FROM t WHERE id = {id}; "),
                    1 => format!("DELETE FROM t WHERE n = {n}; "),
                    2 => format!("UPDATE t SET n = {n} WHERE id = {id}; "),
                    3 => format!("UPDATE t SET n = NULL WHERE n = {n}; "),
                    4 => format!("INSERT INTO t VALUES ({id}, {n}) ON CONFLICT DO NOTHING; "),
                    5 => format!("UPDATE t SET id = {} WHERE id = {id}; ", other + 8),
                    6 => format!("SELECT * FROM t WHERE id = {id} FOR UPDATE; "),
                    _ => format!("INSERT INTO t VALUES ({id}, {n}); "),
                };
            }
            sql += "COMMIT";
            let result = a.run(&sql);
            if let Err(code) = &result {
                a.ok("ROLLBACK");
                // Nobody else is there, so running it again would not help.
                assert_eq!(code, code::UNIQUE, "seed {seed}: {sql}");
            }
            done.push(format!("{sql}: {result:?}"));
            let is_right = entries(&a).iter().all(|(n, id)| {
                a.ok(&format!(
                    "SELECT count(*) FROM t WHERE id = {id} AND n = {n}"
                )) == "1"
            });
            assert!(
                is_right,
                "seed {seed}: {:?} after\n{}",
                entries(&a),
                done.join("\n")
            );
        }
        let twice = "SELECT n FROM t WHERE n IS NOT NULL GROUP BY n HAVING count(*) > 1";
        let twice = a.ok(twice);
        let result = a.run("ALTER TABLE t VALIDATE CONSTRAINT one");
        match twice.is_empty() {
            true => result.unwrap(),
            false => result.unwrap_err(),
        };
        if twice.is_empty() {
            let rows = a.ok("SELECT n, id FROM t WHERE n IS NOT NULL ORDER BY n");
            let all = entries(&a);
            let all: Vec<_> = all.iter().map(|(n, id)| format!("{n} {id}")).collect();
            assert_eq!(rows, all.join(", "), "seed {seed}");
        }
    }
}

/// The values that the first `UNIQUE` constraint of the table has entries for, each with the key of its row.
fn entries(client: &Client) -> Vec<(String, String)> {
    let db = &client.session.db;
    let catalog = db.catalog();
    let (_, unique) = catalog.table("t").unwrap().uniques().next().unwrap();
    let values = (0..30).map(|n| vec![Value::Int(n)]).collect();
    let nothing = OwnRows::default();
    let found = select::rows_with_keys(db, &unique.entries, values, &nothing).unwrap();
    let text = |value: &Value| match value {
        Value::Int(n) => n.to_string(),
        other => unreachable!("{other:?}"),
    };
    let mut found: Vec<_> = found
        .iter()
        .map(|row| (text(&row[0]), text(&row[1])))
        .collect();
    found.sort();
    found
}

/// Somebody gives the names of two constraints to each other, after one has got its entries.
#[test]
fn a_constraint_is_known_by_its_index_and_not_by_its_name() {
    for is_met in [true, false] {
        let mut a = Client::new();
        a.ok("ALTER TABLE t ADD m int");
        a.ok("UPDATE t SET m = 5");
        a.begin_to_alter("ALTER TABLE t ADD CONSTRAINT one UNIQUE (n)");
        a.begin_to_alter("ALTER TABLE t ADD CONSTRAINT two UNIQUE (m)");
        let table = a.session.db.catalog().table("t").unwrap().clone();
        let constraint = Constraint::Unique {
            name: "one".into(),
            index: None,
        };
        let unchecked = Unchecked {
            table: table.number,
            constraints: vec![(constraint, true)],
        };
        let unchecked = unchecked.with_indexes(&table);
        let constraint = unchecked.constraints[0].0.clone();
        assert!(block_on(a.session.fill_unique(table.number, &constraint)).unwrap());
        for (name, to) in [("one", "other"), ("two", "one"), ("other", "two")] {
            a.ok(&format!("ALTER TABLE t RENAME CONSTRAINT {name} TO {to}"));
        }
        let constraints = [constraint];
        let settled = a.session.settle(table.number, None, &constraints, is_met);
        assert!(block_on(settled).unwrap());
        let catalog = a.session.db.catalog();
        let uniques = catalog.table("t").unwrap().uniques();
        let found: Vec<_> = uniques
            .map(|(index, unique)| (&*unique.name, index.columns[0], unique.is_filled))
            .collect();
        match is_met {
            true => assert_eq!(found, [("two", 1, true), ("one", 2, false)]),
            false => assert_eq!(found, [("one", 2, false)]),
        }
    }
}

/// In Postgres, nobody else could change these rows after the `UPDATE`.
#[test]
fn what_was_read_after_a_savepoint_is_still_so_after_going_back() {
    let mut client = Client::new();
    let mut other = client.other();
    for (read, expected) in [
        ("SELECT n FROM t WHERE id = 1", Err("40001".into())),
        (
            "UPDATE t SET n = n WHERE id = 1 RETURNING n",
            Err("40001".into()),
        ),
        // Nobody has seen anything, so both additions count.
        ("UPDATE t SET n = n + 5 WHERE id = 2", Ok("COMMIT".into())),
        ("SELECT nope", Ok("COMMIT".into())),
    ] {
        client.ok("UPDATE t SET n = 10");
        client.ok("BEGIN; UPDATE t SET n = n + 1 WHERE id = 1; SAVEPOINT a");
        // Also after going back twice, and to an earlier savepoint than the last one.
        client.ok("SAVEPOINT b");
        let _ = client.run(read);
        client.ok("ROLLBACK TO b; ROLLBACK TO b; ROLLBACK TO a");
        other.ok("UPDATE t SET n = n + 100 WHERE id = 1");
        assert_eq!(client.run("COMMIT"), expected, "{read}");
        let n = if expected.is_ok() { "111" } else { "110" };
        assert_eq!(client.ok("SELECT n FROM t WHERE id = 1"), n, "{read}");
    }
}

/// If `ON CONFLICT` found nothing, but somebody else was faster, it helps to run the transaction again. The check after
/// a savepoint has to say so too.
#[test]
fn a_race_that_on_conflict_loses_can_be_run_again() {
    let mut client = Client::new();
    let mut other = client.other();
    client.ok("CREATE TABLE u (id int PRIMARY KEY, n int UNIQUE)");
    for (on, taken) in [("n", "(8, 1)"), ("id", "(1, 9)")] {
        let insert = format!("INSERT INTO u VALUES (1, 1) ON CONFLICT ({on})");
        client.ok(&format!("BEGIN; SAVEPOINT a; {insert} DO NOTHING"));
        other.ok(&format!("INSERT INTO u VALUES {taken}"));
        let update = "UPDATE u SET n = 2 WHERE id = 1; UPDATE u SET n = 1 WHERE id = 1";
        assert_eq!(client.run(update), Err("40001".into()), "{on}");
        // An INSERT that expects the row to be new isn't right the next time either.
        client.ok("ROLLBACK TO a");
        let insert = "INSERT INTO u VALUES (1, 1)";
        assert_eq!(client.run(insert), Err("23505".into()), "{on}");
        client.ok("ROLLBACK; DELETE FROM u");
    }
}

/// There can be thousands of savepoints, and a row can have hundreds of kilobytes.
#[test]
fn savepoints_share_the_values_of_rows() {
    let mut client = Client::new();
    client.ok("BEGIN; INSERT INTO t VALUES (4, 40); UPDATE t SET n = 0; SAVEPOINT a");
    let open = client.open();
    let saved = &open.savepoints[0].1;
    assert_eq!(open.sources.len(), 4);
    for (source, saved) in open.sources.iter().zip(&saved.sources) {
        let (Source::Row(_, values), Source::Row(_, saved)) = (source, saved) else {
            panic!("these are rows");
        };
        assert!(Arc::ptr_eq(values, saved));
    }
}

/// What a script says about each statement.
fn answers(client: &mut Client, sql: &str) -> Result<Vec<String>, String> {
    let (outcomes, error) = block_on(client.session.run_script(sql));
    let answers = outcomes.iter().map(|outcome| match outcome {
        Outcome::Changed { tag, count } => format!("{tag} {count}"),
        Outcome::Rows { rows, .. } => format!("{rows:?}"),
        other => format!("{other:?}"),
    });
    match error {
        Some(e) => Err(e.code.into()),
        None => Ok(answers.collect()),
    }
}

/// An UPDATE that names its rows isn't read first if it can run again. Nobody must notice that.
#[test]
fn an_update_without_a_look_has_the_same_result() {
    let mut client = Client::new();
    client.ok("CREATE TABLE u (id int PRIMARY KEY, n int CHECK (n >= 0), s text)");
    client.ok("INSERT INTO u VALUES (1, 1, 'a'), (2, 2, 'b')");
    let start = "UPDATE t SET n = CASE id WHEN 1 THEN 10 WHEN 2 THEN 20 ELSE 30 END; \
                 UPDATE u SET n = id";
    let check = |code: &str| Err(code.to_string());
    for (sql, expected, rows) in [
        // By itself.
        (
            "UPDATE t SET n = n + 1 WHERE id = 1",
            Ok(vec!["UPDATE 1"]),
            "1 11, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = n + 1 WHERE id = 9",
            Ok(vec!["UPDATE 0"]),
            "1 10, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = n + 1 WHERE id = NULL",
            Ok(vec!["UPDATE 0"]),
            "1 10, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = 0 WHERE id = 1 AND id = 2",
            Ok(vec!["UPDATE 0"]),
            "1 10, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = 0 WHERE id = 1 AND n > 10",
            Ok(vec!["UPDATE 0"]),
            "1 10, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = 0 WHERE id IN (1, 2, 2, 9)",
            Ok(vec!["UPDATE 2"]),
            "1 0, 2 0, 3 30",
        ),
        (
            "UPDATE t SET n = 0 WHERE id = 1 OR n = 30",
            Ok(vec!["UPDATE 2"]),
            "1 0, 2 20, 3 0",
        ),
        (
            "UPDATE t SET n = 1 / 0 WHERE id = 1",
            check(code::DIVISION_BY_ZERO),
            "1 10, 2 20, 3 30",
        ),
        // The same row twice. The second one sees what the first one did.
        (
            "UPDATE t SET n = n + 1 WHERE id = 1; UPDATE t SET n = n * 2 WHERE id = 1 AND n = 11",
            Ok(vec!["UPDATE 1", "UPDATE 1"]),
            "1 22, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = n + 1 WHERE id = 1; UPDATE t SET n = n * 2 WHERE id = 1 AND n = 10",
            Ok(vec!["UPDATE 1", "UPDATE 0"]),
            "1 11, 2 20, 3 30",
        ),
        // A wrong guess leaves the rest as it is.
        (
            "UPDATE t SET n = 5 WHERE id = 2; UPDATE t SET n = 5 WHERE id = 9; INSERT INTO t VALUES (4, 4)",
            Ok(vec!["UPDATE 1", "UPDATE 0", "INSERT 0 1"]),
            "1 10, 2 5, 3 30, 4 4",
        ),
        // Other statements about the same rows.
        (
            "INSERT INTO t VALUES (4, 4); UPDATE t SET n = 5 WHERE id = 4",
            Ok(vec!["INSERT 0 1", "UPDATE 1"]),
            "1 10, 2 20, 3 30, 4 5",
        ),
        (
            "UPDATE t SET n = 5 WHERE id = 4; INSERT INTO t VALUES (4, 4)",
            Ok(vec!["UPDATE 0", "INSERT 0 1"]),
            "1 10, 2 20, 3 30, 4 4",
        ),
        (
            "UPDATE t SET n = 5 WHERE id = 1; INSERT INTO t VALUES (1, 4)",
            check(code::UNIQUE),
            "1 10, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = 5 WHERE id = 1; INSERT INTO t VALUES (1, 4) ON CONFLICT DO NOTHING",
            Ok(vec!["UPDATE 1", "INSERT 0 0"]),
            "1 5, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = 5 WHERE id = 1; \
             INSERT INTO t VALUES (1, 4) ON CONFLICT (id) DO UPDATE SET n = t.n + excluded.n",
            Ok(vec!["UPDATE 1", "INSERT 0 1"]),
            "1 9, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = 5 WHERE id = 1; UPDATE t SET n = n + 1 WHERE n = 5",
            Ok(vec!["UPDATE 1", "UPDATE 1"]),
            "1 6, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = 5 WHERE id = 1; UPDATE t SET id = 7 WHERE id = 1",
            Ok(vec!["UPDATE 1", "UPDATE 1"]),
            "2 20, 3 30, 7 5",
        ),
        (
            "UPDATE t SET n = 5 WHERE id = 1; UPDATE t SET n = n + 1 WHERE id = 1 RETURNING n",
            Ok(vec!["UPDATE 1", "[[Int(6)]]"]),
            "1 6, 2 20, 3 30",
        ),
        // The error is that of the statement, and nothing of the script stays.
        (
            "UPDATE t SET n = 5 WHERE id = 1; UPDATE u SET n = n - 2 WHERE id = 1",
            check(code::CHECK),
            "1 10, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = 5 WHERE id = 1; UPDATE u SET n = n - 2, s = 'x' WHERE id = 2",
            Ok(vec!["UPDATE 1", "UPDATE 1"]),
            "1 5, 2 20, 3 30",
        ),
        (
            "UPDATE t SET n = 5 WHERE id = 1; INSERT INTO t VALUES (NULL, 1)",
            check("23502"),
            "1 10, 2 20, 3 30",
        ),
    ] {
        let expected = expected.map(|list| list.into_iter().map(String::from).collect::<Vec<_>>());
        // From the third time on, the plan is an old one.
        for _ in 0..4 {
            client.ok("DELETE FROM t WHERE id > 3");
            client.ok("INSERT INTO t VALUES (1, 0) ON CONFLICT DO NOTHING");
            client.ok(start);
            assert_eq!(answers(&mut client, sql), expected, "{sql}");
            assert_eq!(client.session.status(), Status::Idle);
            assert_eq!(client.rows(), rows, "{sql}");
        }
    }
}

#[test]
fn only_what_can_run_again_is_not_read_first() {
    let mut client = Client::new();
    let change = |client: &mut Client, sql: &str| {
        let prepared = client.session.prepare(sql, &[]).unwrap();
        let Some(Plan::Change(change)) = prepared.plan().cloned() else {
            panic!("{sql}");
        };
        let mut open = Open::new(true);
        open.change_unread(&change, &[], &Value::from_time(now()))
    };
    let update = "UPDATE t SET n = n + 1 WHERE id";
    assert_eq!(change(&mut client, &format!("{update} IN (1, 3)")), Some(2));
    // Nobody looks whether it is there.
    assert_eq!(change(&mut client, &format!("{update} = 9")), Some(1));
    for sql in [
        format!("{update} > 1"),
        format!("{update} = 1 RETURNING n"),
        format!("{update} = (SELECT 1)"),
        "UPDATE t SET n = 1".into(),
        "UPDATE t SET id = 5 WHERE id = 1".into(),
        "DELETE FROM t WHERE id = 1".into(),
    ] {
        assert_eq!(change(&mut client, &sql), None, "{sql}");
    }
    let many: Vec<_> = (0..=MAX_UNREAD).map(|n| n.to_string()).collect();
    let many = |count: usize| format!("{update} IN ({})", many[..count].join(", "));
    assert_eq!(change(&mut client, &many(MAX_UNREAD + 1)), None);
    client.ok("CREATE TABLE l (id int PRIMARY KEY, n int, s text)");
    let long = |count| many(count).replace(" t ", " l ");
    assert_eq!(
        change(&mut client, &long(MAX_UNREAD_LONG)),
        Some(MAX_UNREAD_LONG)
    );
    assert_eq!(change(&mut client, &long(MAX_UNREAD_LONG + 1)), None);
    client.ok("CREATE TABLE w (id int PRIMARY KEY, n int UNIQUE, m int)");
    assert_eq!(change(&mut client, "UPDATE w SET m = 1 WHERE id = 1"), None);
    // In a transaction the client hears the number at once, so it has to be right.
    client.ok("BEGIN");
    assert_eq!(client.ok("UPDATE t SET n = 1 WHERE id = 9"), "UPDATE 0");
}

/// A plan that is kept must not outlive what it was made for.
#[test]
fn known_texts_notice_other_tables() {
    let mut client = Client::new();
    let mut other = client.other();
    for id in 11..15 {
        client.ok(&format!("INSERT INTO t VALUES ({id}, 1)"));
        assert_eq!(
            client.ok(&format!("SELECT * FROM t WHERE id = {id}")),
            format!("{id} 1")
        );
    }
    other.ok("ALTER TABLE t ADD COLUMN m int DEFAULT 7");
    for id in 11..15 {
        assert_eq!(
            client.ok(&format!("SELECT * FROM t WHERE id = {id}")),
            format!("{id} 1 7")
        );
    }
    assert_eq!(
        client.run("INSERT INTO t VALUES (20, 'x')"),
        Err(code::INVALID_TEXT.into())
    );
    other.ok("DROP TABLE t; CREATE TABLE t (id text PRIMARY KEY)");
    for _ in 0..4 {
        client.run("SELECT * FROM t WHERE id = 11").unwrap_err();
        assert_eq!(client.ok("SELECT * FROM t WHERE id = '11'"), "");
    }
    // A table that was missing the first times.
    for _ in 0..4 {
        assert_eq!(
            client.run("SELECT a FROM late WHERE a = 1"),
            Err(code::NO_TABLE.into())
        );
    }
    other.ok("CREATE TABLE late (a int PRIMARY KEY); INSERT INTO late VALUES (1)");
    for _ in 0..4 {
        assert_eq!(client.ok("SELECT a FROM late WHERE a = 1"), "1");
    }
    // One that only the transaction has.
    client.ok("BEGIN; CREATE TABLE mine (a int PRIMARY KEY)");
    for n in 0..4 {
        client.ok(&format!("INSERT INTO mine VALUES ({n})"));
    }
    client.ok("ROLLBACK");
    assert_eq!(
        client.run("INSERT INTO mine VALUES (9)"),
        Err(code::NO_TABLE.into())
    );
}
