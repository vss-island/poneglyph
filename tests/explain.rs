//! `EXPLAIN`, which has to show what a query would do.

mod common;

use common::{Server, simple};
use tokio_postgres::Client;

async fn lines(client: &Client, sql: &str) -> Vec<String> {
    match simple(client, sql).await {
        Ok((rows, _)) => rows.into_iter().flatten().collect(),
        Err(e) => {
            let e = e.as_db_error().unwrap();
            vec![format!("error {} {}", e.code().code(), e.message())]
        }
    }
}

async fn start() -> (Server, Client) {
    let server = Server::start(4);
    let client = server.connect().await;
    let tables = "
        CREATE TABLE a (id bigint PRIMARY KEY, owner text, n int);
        CREATE TABLE p (acc bigint REFERENCES a, no int, amount numeric, at timestamptz DEFAULT now(),
            PRIMARY KEY (acc, no));
        CREATE INDEX p_at ON p (at);
        CREATE INDEX a_owner ON a (owner, n);
        CREATE TABLE e (id bigint PRIMARY KEY, email text, state text, n int);
        CREATE INDEX e_lower ON e (lower(email));
        CREATE INDEX e_open ON e (n) WHERE state = 'open';
        CREATE INDEX e_next ON e ((n + 1)) WHERE n + 1 > 5;
        INSERT INTO a SELECT i, 'o' || i % 10, i FROM generate_series(1, 100) i;
        PREPARE one_of AS SELECT * FROM a WHERE id = $1";
    client.batch_execute(tables).await.unwrap();
    (server, client)
}

#[tokio::test(flavor = "multi_thread")]
async fn plans_look_as_they_should() {
    let (_server, client) = start().await;
    let cases = include_str!("explain/plans.txt").split("\n\n").skip(1);
    for case in cases {
        let (sql, plan) = case.split_once('\n').unwrap();
        let expected: Vec<_> = plan.lines().collect();
        assert_eq!(lines(&client, sql).await, expected, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_analyze_runs_a_statement() {
    let (_server, client) = start().await;
    let count = async || lines(&client, "SELECT count(*) FROM a").await;
    lines(&client, "EXPLAIN DELETE FROM a WHERE n <= 10").await;
    assert_eq!(count().await, ["100"]);
    let plan = lines(&client, "EXPLAIN ANALYZE DELETE FROM a WHERE n <= 10").await;
    assert_eq!(plan[0], "Delete on a (actual rows=10)");
    let time = plan.last().unwrap();
    assert!(
        time.starts_with("Execution Time: ") && time.ends_with(" ms"),
        "{time}"
    );
    assert_eq!(count().await, ["90"]);

    // It is part of a transaction, like the statement itself.
    client.batch_execute("BEGIN").await.unwrap();
    lines(&client, "EXPLAIN ANALYZE INSERT INTO a VALUES (500)").await;
    assert_eq!(count().await, ["91"]);
    client.batch_execute("ROLLBACK").await.unwrap();
    assert_eq!(count().await, ["90"]);
    let plan = lines(&client, "EXPLAIN (ANALYZE, COSTS OFF) EXECUTE one_of(50)").await;
    assert_eq!(plan[0], "Index Scan using a_pkey on a (actual rows=1)");
    // The argument is only computed once.
    client
        .batch_execute("PREPARE add AS INSERT INTO a (id) VALUES ($1)")
        .await
        .unwrap();
    let sql = "EXPLAIN ANALYZE EXECUTE add($1::bigint + 1)";
    client.query(sql, &[&1000_i64]).await.unwrap();
    let last = lines(&client, "SELECT max(id) FROM a").await;
    assert_eq!(last, ["1001"]);
    let plan = lines(&client, "EXPLAIN ANALYZE INSERT INTO a VALUES (50)").await;
    assert!(plan[0].starts_with("error 23505"), "{plan:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn it_has_no_parameters_to_guess() {
    let (_server, client) = start().await;
    // As a prepared statement of the protocol, with a value for the parameter.
    let sql = "EXPLAIN SELECT * FROM a WHERE id = $1";
    let rows = client.query(sql, &[&5_i64]).await.unwrap();
    let plan: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    assert_eq!(
        plan[..2],
        ["Index Scan using a_pkey on a", "  Index Cond: id = 5"]
    );
    assert_eq!(rows[0].columns()[0].name(), "QUERY PLAN");
}
