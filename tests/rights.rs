//! Rights that change while others use them, and every way to send a statement. What each statement answers is in
//! `tests/slt/poneglyph/rights.slt` and the scripts beside it.

mod common;

use common::{Server, simple, state};
use tokio_postgres::{Client, Error, NoTls};

async fn connect(server: &Server, user: &str) -> Client {
    let config = format!("host=127.0.0.1 port={} user={user}", server.address.port());
    let (client, connection) = tokio_postgres::connect(&config, NoTls).await.unwrap();
    tokio::spawn(connection);
    client
}

async fn run(client: &Client, sql: &str) {
    client.batch_execute(sql).await.unwrap();
}

/// Plans and templates of statements are shared by all clients, so what one may do must not let another in.
#[tokio::test(flavor = "multi_thread")]
async fn no_statement_gets_around_the_rights() {
    let server = Server::start(3);
    let first = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b int); CREATE INDEX ON t (b);
               INSERT INTO t SELECT g, g FROM generate_series(1, 100) g; CREATE USER ann";
    run(&first, sql).await;
    let ann = connect(&server, "ann").await;
    for sql in [
        "SELECT * FROM t WHERE a = 1",
        "SELECT * FROM t WHERE b = 1",
        "SELECT a + 1 FROM t WHERE a = 1",
        "SELECT b FROM t WHERE a = 2 FOR UPDATE",
        "INSERT INTO t VALUES (1, 1) ON CONFLICT DO NOTHING",
        "UPDATE t SET b = b WHERE a = 1",
        "UPDATE t SET b = b + 1 WHERE a = 1",
        "DELETE FROM t WHERE a = 1000",
        "SELECT count(*) FROM t",
        "SELECT 1 WHERE EXISTS (SELECT FROM t)",
        "SELECT (SELECT max(a) FROM t)",
        "WITH q AS (SELECT * FROM t) SELECT 1",
        "SELECT 1 UNION SELECT a FROM t",
        "TABLE t",
        "EXPLAIN SELECT * FROM t",
        "COPY t TO STDOUT",
        "DECLARE c CURSOR WITH HOLD FOR SELECT * FROM t",
        "CREATE INDEX ON t (a)",
        "TRUNCATE t",
        "LOCK TABLE t IN ACCESS SHARE MODE",
    ] {
        let is_copy = sql.starts_with("COPY");
        for (client, may) in [(&first, true), (&first, true), (&ann, false), (&ann, false)] {
            if sql.starts_with("DECLARE") && may {
                run(client, "CLOSE ALL").await;
            }
            let mut results: Vec<Result<(), Error>> = Vec::new();
            if !is_copy {
                let sql = match sql {
                    "LOCK TABLE t IN ACCESS SHARE MODE" => {
                        "BEGIN; LOCK TABLE t IN ACCESS SHARE MODE; COMMIT"
                    }
                    sql => sql,
                };
                results.push(simple(client, sql).await.map(|_| ()));
                run(client, "ROLLBACK").await;
            }
            if !sql.starts_with("DECLARE") && !sql.starts_with("LOCK") {
                let prepared = client.prepare(sql).await;
                results.push(match prepared {
                    Ok(prepared) if is_copy => client.copy_out(&prepared).await.map(|_| ()),
                    Ok(prepared) => client.query(&prepared, &[]).await.map(|_| ()),
                    Err(e) => Err(e),
                });
            }
            for result in results {
                match may {
                    true => result.unwrap(),
                    false => assert_eq!(state(&result.expect_err(sql)), "42501", "{sql}"),
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_revoke_counts_for_statements_that_are_prepared() {
    let server = Server::start(3);
    let first = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY); CREATE USER ann;
               CREATE ROLE readers; GRANT SELECT ON t TO readers; CREATE ROLE owners;
               INSERT INTO t VALUES (1)";
    run(&first, sql).await;
    let ann = connect(&server, "ann").await;
    let read = ann.prepare("SELECT a FROM t WHERE a = 1").await.unwrap();
    for (give, take) in [
        ("GRANT SELECT ON t TO ann", "REVOKE SELECT ON t FROM ann"),
        ("GRANT SELECT ON t TO PUBLIC", "REVOKE ALL ON t FROM PUBLIC"),
        ("GRANT readers TO ann", "REVOKE readers FROM ann"),
        ("ALTER USER ann SUPERUSER", "ALTER USER ann NOSUPERUSER"),
        (
            "ALTER TABLE t OWNER TO ann",
            "ALTER TABLE t OWNER TO owners",
        ),
        ("GRANT owners TO ann", "ALTER TABLE t OWNER TO CURRENT_USER"),
        (
            "GRANT readers TO ann",
            "REVOKE USAGE ON SCHEMA public FROM PUBLIC",
        ),
    ] {
        let error = ann.query(&read, &[]).await.expect_err(give);
        assert_eq!(state(&error), "42501", "{give}");
        run(&first, give).await;
        ann.query_one(&read, &[]).await.expect(give);
        // Also in a transaction that has already read it.
        run(&ann, "BEGIN").await;
        ann.query_one(&read, &[]).await.expect(give);
        run(&first, take).await;
        let error = ann.query(&read, &[]).await.expect_err(take);
        assert_eq!(state(&error), "42501", "{take}");
        run(&ann, "ROLLBACK").await;
    }
}
