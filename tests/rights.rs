//! Rights that change while others use them, and every way to send a statement. What each statement answers is in
//! `tests/slt/poneglyph/rights.slt` and the scripts beside it.

mod common;

use common::{Server, simple, state};
use futures::SinkExt;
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
        // Who may not look into a schema doesn't find it on the search path, like in Postgres.
        let expected = if take.contains("SCHEMA") {
            "42P01"
        } else {
            "42501"
        };
        assert_eq!(state(&error), expected, "{take}");
        run(&ann, "ROLLBACK").await;
    }
}

/// Whoever may read only a view must not learn from an error what the view leaves out.
#[tokio::test(flavor = "multi_thread")]
async fn errors_show_nothing_that_a_view_leaves_out() {
    let server = Server::start(3);
    let first = server.connect().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY, own text, v text); CREATE TABLE ids (id int PRIMARY KEY);
               CREATE USER ann; GRANT SELECT ON ids TO ann";
    run(&first, sql).await;
    let sql =
        "INSERT INTO t VALUES (1, 'bob', 'secret'), (2, 'ann', 'mine'), (3, 'bob', 'secret 2');
               INSERT INTO ids VALUES (1), (2), (3)";
    run(&first, sql).await;
    let ann = connect(&server, "ann").await;
    run(&ann, "SET x.ann = 'on'").await;
    for (index, query) in [
        "SELECT * FROM t WHERE own = 'ann'",
        "SELECT * FROM t WHERE EXISTS (SELECT FROM ids WHERE ids.id = t.id AND ids.id = 2)",
        "SELECT t.* FROM t JOIN ids ON t.id = ids.id AND own = 'ann'",
        "SELECT t.* FROM t JOIN ids ON t.id = ids.id WHERE own || ids.id = 'ann2'",
        "SELECT * FROM (SELECT *, upper(own) AS big FROM t) q WHERE big = 'ANN'",
        "SELECT id, own, v FROM t GROUP BY id, own, v HAVING max(own) = 'ann'",
        "SELECT id, own, v FROM t EXCEPT SELECT id, own, v FROM t WHERE own = 'bob'",
        "SELECT id, own, v FROM t INTERSECT SELECT id, own, v FROM t WHERE own = 'ann'",
        "SELECT * FROM (SELECT *, max(own) OVER (PARTITION BY id, v) AS m FROM t) q WHERE m = 'ann'",
        "SELECT * FROM (SELECT id, own, v FROM t WHERE own = 'ann' UNION SELECT 4, 'ann', '5') q",
        "SELECT * FROM t WHERE current_setting('x.' || own, true) = 'on'",
        "SELECT * FROM t WHERE v > '' AND current_setting('x.' || own, true) = 'on' AND id > 0",
    ]
    .into_iter()
    .enumerate()
    {
        let sql = format!("CREATE VIEW v{index} AS {query}; GRANT SELECT ON v{index} TO ann");
        run(&first, &sql).await;
        for asked in [
            "SELECT 1 FROM v WHERE v::int = 1",
            "SELECT 1 FROM v WHERE id = 1 AND v::int = 1",
            "SELECT 1 FROM v WHERE v::int = 1 AND id IN (1, 3)",
            "SELECT 1 FROM (SELECT * FROM v) q WHERE q.v::int = 1",
            "SELECT 1 FROM v JOIN ids ON v.id = ids.id AND v.v::int = 1",
            "SELECT 1 FROM ids WHERE EXISTS (SELECT FROM v WHERE v.id = ids.id AND v.v::int = 1)",
            "SELECT 1 FROM ids LEFT JOIN v ON v.id = ids.id AND v.v::int = 1",
        ] {
            let sql = asked.replace("FROM v", &format!("FROM v{index} v"));
            let sql = sql.replace("JOIN v ", &format!("JOIN v{index} v "));
            if let Err(e) = simple(&ann, &sql).await {
                let message = e.as_db_error().unwrap().message().to_string();
                assert!(message.contains("\"mine\""), "{query}: {sql}: {message}");
            }
        }
        // It still finds what is there.
        let count = format!("SELECT 1 FROM v{index} WHERE id = 2 AND v = 'mine'");
        assert_eq!(ann.query(&count, &[]).await.unwrap().len(), 1, "{query}");
    }
}

/// Errors name a row by its key, but not for somebody who may change the table and not read it.
#[tokio::test(flavor = "multi_thread")]
async fn errors_show_keys_only_to_those_who_may_read_them() {
    let server = Server::start(3);
    let first = server.connect().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY, a int, b int, UNIQUE (a, b));
               CREATE TABLE r (id int PRIMARY KEY, t int REFERENCES t);
               CREATE USER ann; GRANT UPDATE, DELETE, INSERT ON t, r TO ann";
    run(&first, sql).await;
    let sql = "INSERT INTO t VALUES (71, 1, 81), (72, 2, 81); INSERT INTO r VALUES (1, 71)";
    run(&first, sql).await;
    let ann = connect(&server, "ann").await;
    run(&first, "CREATE USER eve; GRANT ALL ON t, r TO eve").await;
    let eve = connect(&server, "eve").await;
    let statements = [
        ("UPDATE t SET a = 5", "23505", "(a, b)=(", "5, 81"),
        ("UPDATE t SET id = 5", "23505", "(id)=(", "5"),
        ("DELETE FROM t", "23503", "(id)=(", "71"),
        ("UPDATE r SET t = 99", "23503", "(id)=(", "99"),
    ];
    for begin in ["", "BEGIN; SAVEPOINT s; "] {
        for (sql, state, start, values) in statements {
            for (client, shown) in [(&first, values), (&eve, values), (&ann, "…")] {
                let error = simple(client, &format!("{begin}{sql}")).await;
                let error = error.expect_err(sql);
                run(client, "ROLLBACK").await;
                let error = error.as_db_error().unwrap();
                assert_eq!(error.code().code(), state, "{sql}");
                let named = format!("{start}{shown})");
                assert!(error.message().contains(&named), "{sql}: {error}");
            }
        }
    }
    // Two transactions change the same row.
    run(&ann, "BEGIN; UPDATE t SET b = 5").await;
    run(&first, "UPDATE t SET b = b + 1").await;
    let error = simple(&ann, "COMMIT").await.expect_err("it has changed");
    let error = error.as_db_error().unwrap();
    assert!(!error.message().contains('7'), "{error}");
}

/// A `COPY` that commits from time to time tells its errors on another way.
#[tokio::test(flavor = "multi_thread")]
async fn errors_of_copy_in_parts_show_no_keys() {
    let server = Server::start(3);
    let first = server.connect().await;
    let sql = "CREATE TABLE t (id int GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, a int);
               CREATE USER ann; GRANT INSERT ON t TO ann";
    run(&first, sql).await;
    run(&first, "INSERT INTO t VALUES (1, 5)").await;
    let ann = connect(&server, "ann").await;
    for (client, shown) in [(&ann, "(id)=(…)"), (&first, "(id)=(1)")] {
        run(&first, "SELECT setval('t_id_seq', 1, false)").await;
        run(client, "SET poneglyph.copy_in_parts = on").await;
        let sink = client.copy_in::<_, &[u8]>("COPY t (a) FROM STDIN").await;
        let mut sink = Box::pin(sink.unwrap());
        sink.send(b"7\n").await.unwrap();
        let error = sink.as_mut().finish().await.expect_err("the row is there");
        let error = error.as_db_error().unwrap();
        assert!(error.message().contains(shown), "{error}");
    }
}

/// Without a transaction, only the commit finds out whether the rows of a COPY are there already.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_needs_rights_and_shows_no_keys() {
    let server = Server::start(3);
    let first = server.connect().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY); CREATE USER ann; INSERT INTO t VALUES (1)";
    run(&first, sql).await;
    // The client library can't use a connection any more after the server refuses to start a COPY.
    let refused = connect(&server, "ann").await;
    let denied = refused.copy_in::<_, &[u8]>("COPY t FROM STDIN").await;
    assert_eq!(state(&denied.err().expect("no right")), "42501");
    run(&first, "GRANT INSERT ON t TO ann").await;
    let ann = connect(&server, "ann").await;
    for (client, shows) in [(&ann, false), (&first, true)] {
        for (rows, key) in [("7\n1\n", "(1)"), ("8\n8\n", "(8)")] {
            let sink = client.copy_in::<_, &[u8]>("COPY t FROM STDIN").await;
            let mut sink = Box::pin(sink.unwrap());
            sink.send(rows.as_bytes()).await.unwrap();
            let error = sink.as_mut().finish().await.expect_err(rows);
            let error = error.as_db_error().unwrap();
            assert_eq!(error.code().code(), "23505");
            let expected = if shows { key } else { "(…)" };
            assert!(error.message().contains(expected), "{error}");
        }
        for sql in [
            "INSERT INTO t VALUES (7), (1)",
            "INSERT INTO t VALUES (1), (1)",
        ] {
            let error = simple(client, sql).await.expect_err(sql);
            let error = error.as_db_error().unwrap();
            let expected = if shows { "(1)" } else { "(…)" };
            assert!(error.message().contains(expected), "{error}");
        }
    }
}

/// A transaction that makes a table keeps its own list of tables, but not its rights.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_revoked_is_gone_in_open_transactions() {
    let server = Server::start(1);
    let first = server.connect().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY); CREATE VIEW v AS SELECT * FROM t;
               CREATE SEQUENCE s; CREATE ROLE readers; CREATE USER ann; CREATE USER boss SUPERUSER;
               GRANT CREATE ON SCHEMA public TO ann";
    run(&first, sql).await;
    let (ann, boss) = (
        connect(&server, "ann").await,
        connect(&server, "boss").await,
    );
    let cases = [
        ("GRANT SELECT ON t TO ann", "SELECT * FROM t"),
        ("GRANT SELECT ON v TO ann", "SELECT * FROM v"),
        ("GRANT USAGE ON SEQUENCE s TO ann", "SELECT nextval('s')"),
        ("GRANT INSERT (id) ON t TO ann", "INSERT INTO t VALUES (1)"),
        ("GRANT readers TO ann", "SELECT * FROM t"),
    ];
    run(&first, "GRANT SELECT ON t TO readers").await;
    for (grant, sql) in cases {
        let revoke = grant.replace("GRANT", "REVOKE").replace(" TO ", " FROM ");
        run(&first, grant).await;
        run(&ann, "BEGIN; CREATE TABLE own (id int PRIMARY KEY)").await;
        run(&ann, &format!("SAVEPOINT a; {sql}; ROLLBACK TO a")).await;
        run(&first, &revoke).await;
        let error = simple(&ann, sql).await.expect_err(sql);
        assert_eq!(state(&error), "42501", "{sql}");
        // What is its own stays so.
        run(&ann, "ROLLBACK TO a; INSERT INTO own VALUES (1)").await;
        run(&ann, "ROLLBACK").await;
    }
    let sql =
        "BEGIN; CREATE ROLE new; CREATE TABLE own (id int PRIMARY KEY); GRANT SELECT ON own TO new;
               SET LOCAL ROLE new; SELECT * FROM own; RESET ROLE; SAVEPOINT a";
    run(&boss, sql).await;
    run(&first, "ALTER USER boss NOSUPERUSER").await;
    for sql in ["SELECT * FROM t", "DROP TABLE t", "CREATE ROLE other"] {
        let error = simple(&boss, sql).await.expect_err(sql);
        assert_eq!(state(&error), "42501", "{sql}");
        run(&boss, "ROLLBACK TO a").await;
    }
    run(&boss, "ROLLBACK").await;
    run(&first, "CREATE TABLE u (id int PRIMARY KEY)").await;
    // What it has changed about the same user or table can't be committed any more, and must not count either.
    let cases = [
        (
            "ALTER USER boss PASSWORD 'new'",
            "ALTER USER boss NOSUPERUSER",
        ),
        ("ALTER USER boss CREATEDB", "ALTER USER boss NOSUPERUSER"),
        ("ALTER TABLE t ADD n int", "ALTER USER boss NOSUPERUSER"),
        (
            "GRANT SELECT ON v TO boss",
            "REVOKE SELECT ON v FROM boss; ALTER USER boss NOSUPERUSER",
        ),
        ("DROP VIEW v", "ALTER USER boss NOSUPERUSER"),
    ];
    for (own, theirs) in cases {
        run(&first, "ALTER USER boss SUPERUSER NOCREATEDB").await;
        run(
            &boss,
            &format!("BEGIN; SAVEPOINT a; {own}; SELECT * FROM u"),
        )
        .await;
        run(&first, theirs).await;
        for sql in ["SELECT * FROM u", "CREATE ROLE other"] {
            let error = simple(&boss, sql).await.expect_err(sql);
            let expected = if sql.starts_with("SELECT") {
                "40001"
            } else {
                "25P02"
            };
            assert_eq!(state(&error), expected, "{own}: {sql}");
        }
        // Without its own change, it can go on, with the rights that it has now.
        run(&boss, "ROLLBACK TO a; SELECT 1").await;
        let error = simple(&boss, "SELECT * FROM u").await.expect_err(own);
        assert_eq!(state(&error), "42501", "{own}");
        run(&boss, "ROLLBACK").await;
    }
}

/// The same for what comes next in a transaction that has made a table, and is no statement about rows.
#[tokio::test(flavor = "multi_thread")]
async fn open_transactions_follow_the_newest_rights() {
    let server = Server::start(1);
    let first = server.connect().await;
    let sql = "CREATE TABLE secret (id int PRIMARY KEY); CREATE ROLE reader; CREATE USER ann;
               CREATE USER maker SUPERUSER; GRANT CREATE ON SCHEMA public TO ann";
    run(&first, sql).await;
    let ann = connect(&server, "ann").await;
    let begin = "BEGIN; CREATE TABLE own (id int PRIMARY KEY)";
    let makes = [
        "CREATE TABLE b (id int PRIMARY KEY)",
        "CREATE TABLE b AS SELECT 1 AS n",
        "CREATE VIEW b AS SELECT 1 AS n",
        "CREATE SEQUENCE b",
        "CREATE TYPE b AS ENUM ('x')",
        "CREATE INDEX b ON own (id)",
    ];
    for sql in makes {
        run(&ann, begin).await;
        run(&first, "REVOKE CREATE ON SCHEMA public FROM ann").await;
        let error = simple(&ann, sql).await.expect_err(sql);
        assert_eq!(state(&error), "42501", "{sql}");
        run(&ann, "ROLLBACK").await;
        run(&first, "GRANT CREATE ON SCHEMA public TO ann").await;
    }
    run(&first, "GRANT reader TO ann").await;
    run(&ann, begin).await;
    run(&first, "REVOKE reader FROM ann").await;
    let error = simple(&ann, "SET ROLE reader").await.expect_err("SET ROLE");
    assert_eq!(state(&error), "42501");
    run(&ann, "ROLLBACK").await;

    let defaults = "ALTER DEFAULT PRIVILEGES FOR ROLE ann";
    run(
        &first,
        &format!("{defaults} GRANT SELECT ON TABLES TO reader"),
    )
    .await;
    run(&ann, begin).await;
    let sql = format!("{defaults} REVOKE SELECT ON TABLES FROM reader");
    run(&first, &sql).await;
    run(&ann, "CREATE TABLE b (id int PRIMARY KEY); COMMIT").await;
    let can_read = |role: &str, table: &str| {
        format!("SELECT has_table_privilege('{role}', '{table}', 'SELECT')")
    };
    for (table, expected) in [("own", true), ("b", false)] {
        let row = first.query_one(&can_read("reader", table), &[]).await;
        assert_eq!(row.unwrap().get::<_, bool>(0), expected, "{table}");
    }

    // Both new roles have the same number until the commit.
    let maker = connect(&server, "maker").await;
    run(&maker, "BEGIN; CREATE ROLE local").await;
    let sql = "CREATE ROLE remote; GRANT SELECT ON secret TO remote; GRANT remote TO ann";
    run(&first, sql).await;
    let row = maker.query_one(&can_read("local", "secret"), &[]).await;
    assert!(!row.unwrap().get::<_, bool>(0));
    run(&maker, "SET LOCAL ROLE local").await;
    let error = simple(&maker, "SELECT * FROM secret").await;
    assert_eq!(state(&error.expect_err("SELECT")), "42501");
    run(&maker, "ROLLBACK").await;

    // SET ROLE keeps the number for later.
    run(&maker, "BEGIN; CREATE ROLE own_role; SET ROLE own_role").await;
    run(&first, "CREATE ROLE other").await;
    let error = simple(&maker, "COMMIT").await.expect_err("COMMIT");
    assert_eq!(state(&error), "40001");
    run(
        &maker,
        "BEGIN; CREATE ROLE own_role; SET ROLE own_role; COMMIT",
    )
    .await;
    let who = maker.query_one("SELECT current_user::text", &[]).await;
    assert_eq!(who.unwrap().get::<_, String>(0), "own_role");
    run(&maker, "RESET ROLE").await;
    let sql = "CREATE USER member CREATEROLE; REVOKE CREATE ON SCHEMA public FROM PUBLIC";
    run(&first, sql).await;
    let member = connect(&server, "member").await;
    let sql = "BEGIN; CREATE ROLE gone; GRANT gone TO member WITH SET TRUE; SET ROLE gone;
               SET LOCAL ROLE NONE; DROP ROLE gone; COMMIT";
    run(&member, sql).await;
    run(&first, "CREATE ROLE replacement SUPERUSER").await;
    let error = simple(&member, "SELECT * FROM secret").await;
    assert_eq!(state(&error.expect_err("SELECT")), "42501");

    // Two owners that the transaction can't know are not the same one.
    let sql = "CREATE VIEW shown AS SELECT * FROM secret; GRANT SELECT ON shown TO ann";
    run(&first, sql).await;
    run(&ann, begin.replace("own", "scratch").as_str()).await;
    run(&ann, "SELECT * FROM shown").await;
    let sql = "CREATE ROLE both; GRANT CREATE ON SCHEMA public TO both;
               ALTER TABLE secret OWNER TO both; ALTER VIEW shown OWNER TO both";
    run(&first, sql).await;
    run(&ann, "SELECT * FROM shown").await;
    let sql = "CREATE ROLE one; CREATE ROLE two; GRANT CREATE ON SCHEMA public TO one, two;
               ALTER TABLE secret OWNER TO one; ALTER VIEW shown OWNER TO two";
    run(&first, sql).await;
    for client in [&ann, &connect(&server, "ann").await] {
        let error = simple(client, "SELECT * FROM shown").await;
        assert_eq!(state(&error.expect_err("SELECT")), "42501");
    }
}

/// `SET ROLE` chooses a role, and not whoever has its name later.
#[tokio::test(flavor = "multi_thread")]
async fn a_chosen_role_stays_the_same() {
    let server = Server::start(1);
    let first = server.connect().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY); CREATE ROLE reader; CREATE USER ann;
               GRANT reader TO ann; GRANT SELECT ON t TO reader";
    run(&first, sql).await;
    let ann = connect(&server, "ann").await;
    run(&ann, "SET ROLE reader").await;
    let sql = "ALTER ROLE reader RENAME TO retired; CREATE ROLE reader SUPERUSER";
    run(&first, sql).await;
    for sql in [
        "SET LOCAL ROLE NONE",
        "BEGIN; SET LOCAL ROLE NONE; COMMIT",
        "BEGIN; SET ROLE NONE; ROLLBACK",
        "BEGIN; SAVEPOINT s; SET ROLE ann; ROLLBACK TO s; COMMIT",
        "RESET ALL",
    ] {
        run(&ann, sql).await;
        let who = ann.query_one("SELECT current_user::text", &[]).await;
        assert_eq!(who.unwrap().get::<_, String>(0), "retired", "{sql}");
        run(&ann, "SELECT * FROM t").await;
        let error = simple(&ann, "DROP TABLE t").await.expect_err(sql);
        assert_eq!(state(&error), "42501", "{sql}");
    }
    // The same for the other one, which also says what SET ROLE may choose.
    run(&first, "CREATE ROLE other").await;
    let second = server.connect().await;
    run(&second, "SET SESSION AUTHORIZATION other").await;
    let sql = "ALTER ROLE other RENAME TO another; CREATE ROLE other SUPERUSER";
    run(&first, sql).await;
    let who = second.query_one("SELECT session_user::text", &[]).await;
    assert_eq!(who.unwrap().get::<_, String>(0), "another");
    let error = simple(&second, "SET ROLE reader").await;
    assert_eq!(state(&error.expect_err("it is no member")), "42501");
}

/// Whoever gets the old name of a user can't end what that one does.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_same_user_ends_a_connection() {
    let server = Server::start(1);
    let first = server.connect().await;
    run(&first, "CREATE USER ann").await;
    let old = connect(&server, "ann").await;
    let number = old.query_one("SELECT pg_backend_pid()::int", &[]).await;
    let number: i32 = number.unwrap().get(0);
    run(&first, "ALTER USER ann RENAME TO eve; CREATE USER ann").await;
    let new = connect(&server, "ann").await;
    let sql = format!("SELECT pg_terminate_backend({number})");
    let error = simple(&new, &sql).await.expect_err("it is another user");
    assert_eq!(state(&error), "42501");
    run(&connect(&server, "eve").await, &sql).await;
}

/// A client stays the same user if that gets another name, and doesn't become the next one with the old name.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_follows_its_user() {
    let server = Server::start(1);
    let first = server.connect().await;
    let sql = "CREATE TABLE t (id int PRIMARY KEY); CREATE USER ann; GRANT SELECT ON t TO ann";
    run(&first, sql).await;
    let ann = connect(&server, "ann").await;
    let who = "SELECT current_user || ' ' || session_user";
    let name =
        async |client: &Client| -> String { client.query_one(who, &[]).await.unwrap().get(0) };
    assert_eq!(name(&ann).await, "ann ann");
    run(
        &first,
        "ALTER USER ann RENAME TO eve; CREATE USER ann SUPERUSER",
    )
    .await;
    assert_eq!(name(&ann).await, "eve eve");
    run(&ann, "SELECT * FROM t").await;
    for sql in [
        "DROP TABLE t",
        "SET ROLE ann",
        "SET SESSION AUTHORIZATION ann",
    ] {
        let error = simple(&ann, sql).await.expect_err(sql);
        assert_eq!(state(&error), "42501", "{sql}");
    }
    // Nor is one that is made after it was dropped the same.
    run(&first, "REVOKE ALL ON t FROM eve; DROP USER eve").await;
    run(&first, "CREATE USER eve SUPERUSER").await;
    let error = simple(&ann, "SELECT * FROM t")
        .await
        .expect_err("it is gone");
    assert_eq!(state(&error), "42501");
}
