//! `pg_advisory_lock` and the like, with several clients.

mod common;

use std::time::{Duration, Instant};

use common::{Server, simple, state};
use tokio::time::{sleep, timeout};
use tokio_postgres::Client;

/// Much more than anything here takes.
const SOON: Duration = Duration::from_secs(20);
/// Enough for a statement to begin to wait.
const A_MOMENT: Duration = Duration::from_millis(200);

async fn run(client: &Client, sql: &str) {
    let result = timeout(SOON, client.batch_execute(sql)).await;
    result.expect(sql).expect(sql);
}

async fn fails(client: &Client, sql: &str) -> String {
    let result = timeout(SOON, client.batch_execute(sql)).await;
    state(&result.expect(sql).expect_err(sql))
}

/// Whether nobody else has the lock with this number.
async fn is_free(client: &Client, number: i64) -> bool {
    let sql = format!("SELECT pg_try_advisory_lock({number})");
    let (rows, _) = simple(client, &sql).await.unwrap();
    let is_free = rows[0][0] == "t";
    if is_free {
        run(client, &format!("SELECT pg_advisory_unlock({number})")).await;
    }
    is_free
}

/// Runs `first` while `waits` can't go on, and checks that it goes on afterwards.
async fn wakes(waiting: &Client, waits: &str, other: &Client, first: &str) {
    let wait = run(waiting, waits);
    let mut wait = std::pin::pin!(wait);
    let early = timeout(A_MOMENT, &mut wait).await;
    assert!(early.is_err(), "{waits} doesn't wait");
    run(other, first).await;
    wait.await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lock_makes_others_wait_until_it_is_given_back() {
    let server = Server::start(2);
    let (a, b, c) = tokio::join!(server.connect(), server.connect(), server.connect());
    run(&a, "SELECT pg_advisory_lock(1); SELECT pg_advisory_lock(1)").await;
    assert!(is_free(&a, 1).await && !is_free(&b, 1).await && is_free(&b, 2).await);
    // Two numbers are another lock.
    run(
        &b,
        "SELECT pg_advisory_lock(0, 1); SELECT pg_advisory_unlock(0, 1)",
    )
    .await;
    let unlock = "SELECT pg_advisory_unlock(1)";
    run(&a, unlock).await;
    wakes(&b, "SELECT pg_advisory_lock(1)", &a, unlock).await;
    assert!(!is_free(&a, 1).await);
    // Neither an error nor a rollback gives back a lock of the session.
    run(&b, "BEGIN; SELECT pg_advisory_lock(2)").await;
    assert_eq!(fails(&b, "SELECT 1 / 0").await, "22012");
    run(&b, "ROLLBACK").await;
    assert!(!is_free(&a, 2).await);
    wakes(&a, "SELECT pg_advisory_lock(2)", &b, "DISCARD ALL").await;
    assert!(is_free(&b, 1).await);
    // The end of the connection does.
    let end = async {
        sleep(A_MOMENT).await;
        drop(a);
    };
    tokio::join!(run(&b, "SELECT pg_advisory_lock(2)"), end);
    // Any number of clients can share one.
    run(
        &b,
        "SELECT pg_advisory_unlock_all(), pg_advisory_lock_shared(3)",
    )
    .await;
    run(&c, "SELECT pg_advisory_lock_shared(3)").await;
    assert!(!is_free(&b, 3).await && !is_free(&c, 3).await);
    run(&c, "SELECT pg_advisory_unlock_shared(3)").await;
    assert!(is_free(&b, 3).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lock_of_a_transaction_ends_with_it() {
    let server = Server::start(2);
    let (a, b) = tokio::join!(server.connect(), server.connect());
    run(&a, "CREATE TABLE t (id int PRIMARY KEY)").await;
    let lock = "SELECT pg_advisory_xact_lock(1)";
    // Without BEGIN, that is the statement or the message.
    run(&a, lock).await;
    assert!(is_free(&b, 1).await);
    run(&a, &format!("{lock}; INSERT INTO t VALUES (0)")).await;
    assert!(is_free(&b, 1).await);
    run(
        &a,
        "INSERT INTO t SELECT 1 WHERE pg_advisory_xact_lock(1) IS NOT NULL",
    )
    .await;
    assert!(is_free(&b, 1).await);
    a.query("SELECT pg_advisory_xact_lock($1)", &[&1_i64])
        .await
        .unwrap();
    assert!(is_free(&b, 1).await);
    for end in ["COMMIT", "ROLLBACK", "PREPARE x AS SELECT 1; COMMIT"] {
        run(&a, &format!("BEGIN; {lock}")).await;
        assert!(!is_free(&b, 1).await);
        wakes(&b, lock, &a, end).await;
        run(&a, "DEALLOCATE ALL").await;
    }
    // Whoever waited sees what the other one has written.
    run(&a, &format!("BEGIN; {lock}; INSERT INTO t VALUES (2)")).await;
    let insert = "INSERT INTO t SELECT 3 FROM t WHERE id = 2";
    wakes(
        &b,
        &format!("BEGIN; {lock}; {insert}; COMMIT"),
        &a,
        "COMMIT",
    )
    .await;
    let (rows, _) = simple(&a, "SELECT count(*) FROM t").await.unwrap();
    assert_eq!(rows[0][0], "4");
    // An error ends the transaction, but with a savepoint only what came after that.
    run(&a, &format!("BEGIN; {lock}")).await;
    assert_eq!(fails(&a, "SELECT 1 / 0").await, "22012");
    assert!(is_free(&b, 1).await);
    let sql = "ROLLBACK; BEGIN; SELECT pg_advisory_xact_lock(1); SAVEPOINT s; SELECT pg_advisory_xact_lock(2)";
    run(&a, sql).await;
    run(&a, "SELECT pg_advisory_lock(3); ROLLBACK TO s").await;
    assert!(!is_free(&b, 1).await && is_free(&b, 2).await && !is_free(&b, 3).await);
    // Already the error gives them back, not only the ROLLBACK TO.
    run(
        &a,
        "SELECT pg_advisory_xact_lock(1), pg_advisory_xact_lock(2)",
    )
    .await;
    assert_eq!(fails(&a, "SELECT 1 / 0").await, "22012");
    assert!(!is_free(&b, 1).await && is_free(&b, 2).await);
    run(&a, "ROLLBACK").await;
    assert!(is_free(&b, 1).await && !is_free(&b, 3).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn who_waits_for_a_lock_can_end() {
    let server = Server::start(2);
    let (a, b) = tokio::join!(server.connect(), server.connect());
    run(&a, "SELECT pg_advisory_lock(1)").await;
    run(&b, "SELECT pg_advisory_lock(2)").await;
    let lock = "SELECT pg_advisory_lock(1)";
    let started = Instant::now();
    run(&b, "SET lock_timeout = 100").await;
    assert_eq!(fails(&b, lock).await, "55P03");
    run(&b, "SET lock_timeout = 0; SET statement_timeout = 100").await;
    assert_eq!(fails(&b, lock).await, "57014");
    assert!(started.elapsed() >= A_MOMENT);
    run(&b, "RESET statement_timeout").await;
    // The second one of these would wait forever.
    let wait = run(&a, "SELECT pg_advisory_lock(2)");
    let circle = async {
        sleep(A_MOMENT).await;
        assert_eq!(fails(&b, lock).await, "40P01");
        run(&b, "SELECT pg_advisory_unlock(2)").await;
    };
    tokio::join!(wait, circle);
    assert!(is_free(&a, 2).await && !is_free(&b, 2).await);
}

/// The usual reason for such a lock: a change that needs all rows.
#[tokio::test(flavor = "multi_thread")]
async fn many_clients_take_turns() {
    let server = Server::start(3);
    let client = server.connect().await;
    run(&client, "CREATE TABLE t (id int PRIMARY KEY)").await;
    let work = (0..8).map(|_| async {
        let client = server.connect().await;
        for _ in 0..20 {
            let sql = "BEGIN; SELECT pg_advisory_xact_lock(7); \
                       INSERT INTO t SELECT coalesce(max(id), 0) + 1 FROM t; COMMIT";
            run(&client, sql).await;
        }
    });
    futures::future::join_all(work).await;
    let (rows, _) = simple(&client, "SELECT max(id) FROM t").await.unwrap();
    assert_eq!(rows[0][0], "160");
}

/// The first column of all rows.
async fn numbers(client: &Client, sql: &str) -> Vec<String> {
    let result = timeout(SOON, simple(client, sql)).await.expect(sql);
    let (rows, _) = result.expect(sql);
    rows.into_iter().map(|mut row| row.swap_remove(0)).collect()
}

const JOBS: &str = "CREATE TABLE jobs (id bigint PRIMARY KEY, state text NOT NULL DEFAULT 'new');
    INSERT INTO jobs SELECT * FROM generate_series(1, 6)";

#[tokio::test(flavor = "multi_thread")]
async fn skip_locked_leaves_out_the_rows_of_others() {
    let server = Server::start(2);
    let (a, b, c) = tokio::join!(server.connect(), server.connect(), server.connect());
    run(&a, JOBS).await;
    let next = "SELECT id FROM jobs WHERE state = 'new' ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED";
    for client in [&a, &b, &c] {
        run(client, "BEGIN").await;
    }
    assert_eq!(numbers(&a, next).await, ["1", "2"]);
    // Its own rows are free for it.
    assert_eq!(numbers(&a, next).await, ["1", "2"]);
    assert_eq!(numbers(&b, next).await, ["3", "4"]);
    let after_one = next.replace("LIMIT 2", "LIMIT 2 OFFSET 1");
    assert_eq!(numbers(&c, &after_one).await, ["6"]);
    // As in Postgres, that has also taken the row before them.
    run(&b, "ROLLBACK").await;
    assert_eq!(numbers(&b, next).await, ["3", "4"]);
    run(&c, "ROLLBACK").await;
    run(&a, "UPDATE jobs SET state = 'done' WHERE id <= 2; COMMIT").await;
    assert_eq!(numbers(&a, next).await, ["3", "4"]);

    // Without SKIP LOCKED and in other statements, the rows also count as taken.
    run(&a, "BEGIN; SELECT * FROM jobs WHERE id = 3 FOR UPDATE; UPDATE jobs SET state = 'x' WHERE id = 4").await;
    run(&a, "SAVEPOINT s; DELETE FROM jobs WHERE id = 5").await;
    assert_eq!(numbers(&b, next).await, ["6"]);
    run(&a, "ROLLBACK TO s").await;
    assert_eq!(numbers(&b, next).await, ["5", "6"]);
    let share = "SELECT id FROM jobs WHERE id < 5 ORDER BY id FOR SHARE SKIP LOCKED";
    assert_eq!(numbers(&b, share).await, ["1", "2"]);
    run(&b, "BEGIN").await;
    assert_eq!(numbers(&b, share).await, ["1", "2"]);
    assert_eq!(numbers(&c, share).await, ["1", "2"]);
    let update = share.replace("SHARE", "UPDATE");
    assert!(numbers(&c, &update).await.is_empty());

    let no_wait = "SELECT id FROM jobs WHERE id = 3 FOR UPDATE NOWAIT";
    assert_eq!(fails(&c, no_wait).await, "55P03");
    drop(a);
    let start = Instant::now();
    while timeout(SOON, simple(&c, no_wait)).await.unwrap().is_err() {
        assert!(start.elapsed() < SOON);
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        numbers(&c, "SELECT state FROM jobs WHERE id = 4").await,
        ["new"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_free_when_all_who_have_it_have_ended() {
    let server = Server::start(2);
    let (a, b, c) = tokio::join!(server.connect(), server.connect(), server.connect());
    run(&a, JOBS).await;
    let first = "SELECT id FROM jobs ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED";
    for client in [&a, &b] {
        run(client, "BEGIN; SELECT id FROM jobs WHERE id = 1 FOR UPDATE").await;
    }
    assert_eq!(numbers(&c, first).await, ["2"]);
    run(&a, "ROLLBACK").await;
    assert_eq!(numbers(&c, first).await, ["2"]);
    run(&b, "ROLLBACK").await;
    assert_eq!(numbers(&c, first).await, ["1"]);

    // NOWAIT counts more than SKIP LOCKED.
    run(&a, "BEGIN; DELETE FROM jobs WHERE id = 1").await;
    let both = format!("{first} FOR UPDATE NOWAIT");
    assert_eq!(fails(&c, &both).await, "55P03");
    run(&a, "ROLLBACK").await;

    // Several statements in one message are a transaction too.
    let script = "UPDATE jobs SET state = 'x' WHERE id = 1; SELECT pg_sleep(1)";
    let look = async {
        let start = Instant::now();
        while numbers(&c, first).await != ["2"] {
            assert!(start.elapsed() < SOON);
        }
    };
    tokio::join!(run(&a, script), look);
}

#[tokio::test(flavor = "multi_thread")]
async fn others_see_what_a_client_does() {
    let server = Server::start(1);
    let (a, b) = tokio::join!(server.connect(), server.connect());
    let number = numbers(&a, "SELECT pg_backend_pid()").await.remove(0);
    let see = |what: &str| format!("SELECT {what} FROM pg_stat_activity WHERE pid = {number}");
    run(&a, "SET application_name = 'worker'").await;
    assert_eq!(numbers(&b, &see("application_name")).await, ["worker"]);
    run(&a, "BEGIN; SET application_name = 'other'").await;
    assert_eq!(numbers(&b, &see("application_name")).await, ["other"]);
    let began = numbers(&b, &see("xact_start")).await;
    run(&a, "ROLLBACK; BEGIN").await;
    assert_eq!(numbers(&b, &see("application_name")).await, ["worker"]);
    assert_ne!(numbers(&b, &see("xact_start")).await, began);

    // The settings count for the next statement, also if several come together.
    run(&a, "ROLLBACK; CREATE TABLE t (n int)").await;
    run(&a, "SET default_transaction_read_only = on").await;
    let write = "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)";
    assert_eq!(fails(&a, write).await, "25006");
    run(&a, "SET default_transaction_read_only = off").await;
    run(&a, write).await;

    // The rows are still in memory.
    run(&a, "CREATE INDEX i ON t (n)").await;
    let sizes = "SELECT pg_table_size('t') > 0 AND pg_indexes_size('t') > 0
        AND pg_total_relation_size('t') = pg_table_size('t') + pg_indexes_size('t')
        AND pg_database_size(current_database()) >= pg_total_relation_size('t')";
    assert_eq!(numbers(&a, sizes).await, ["t"]);
}

/// Every job is done once, and nobody has to try again.
async fn work(server: &Server, take: &'static str) {
    let setup = server.connect().await;
    run(&setup, JOBS).await;
    run(
        &setup,
        "INSERT INTO jobs SELECT * FROM generate_series(7, 300)",
    )
    .await;
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let client = server.connect().await;
        workers.spawn(async move {
            let mut done = Vec::new();
            loop {
                let mut more = numbers(&client, take).await;
                if more.is_empty() {
                    return done;
                }
                if take.starts_with("BEGIN") {
                    let ids = more.join(", ");
                    run(
                        &client,
                        &format!("DELETE FROM jobs WHERE id IN ({ids}); COMMIT"),
                    )
                    .await;
                }
                done.append(&mut more);
            }
        });
    }
    let done = workers.join_all().await;
    assert!(done.iter().filter(|done| !done.is_empty()).count() > 1);
    let mut all: Vec<i64> = done.concat().iter().map(|id| id.parse().unwrap()).collect();
    all.sort_unstable();
    assert_eq!(all, (1..=300).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread")]
async fn workers_share_a_queue() {
    let (one, two) = (Server::start(2), Server::start(2));
    tokio::join!(
        work(
            &one,
            "BEGIN; SELECT id FROM jobs ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED"
        ),
        work(
            &two,
            "UPDATE jobs SET state = 'done' WHERE id = (SELECT id FROM jobs WHERE state = 'new'
                ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING id"
        ),
    );
}

/// A client, and what others tell it.
async fn listener(
    server: &Server,
) -> (
    Client,
    tokio::sync::mpsc::UnboundedReceiver<(String, String, i32)>,
) {
    use std::future::poll_fn;
    use tokio_postgres::AsyncMessage;
    let config = format!(
        "host=127.0.0.1 port={} user=poneglyph",
        server.address.port()
    );
    let (client, mut connection) = tokio_postgres::connect(&config, tokio_postgres::NoTls)
        .await
        .unwrap();
    let (send, heard) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(Ok(message)) = poll_fn(|context| connection.poll_message(context)).await {
            if let AsyncMessage::Notification(n) = message {
                let _ = send.send((n.channel().into(), n.payload().into(), n.process_id()));
            }
        }
    });
    (client, heard)
}

#[tokio::test(flavor = "multi_thread")]
async fn who_listens_hears_what_others_have_committed() {
    let server = Server::start(2);
    let ((a, mut heard), (b, mut heard_b)) = tokio::join!(listener(&server), listener(&server));
    let c = server.connect().await;
    run(&a, "LISTEN jobs; LISTEN \"Other\"; CREATE TABLE t (n int)").await;
    let number: i32 = numbers(&c, "SELECT pg_backend_pid()").await[0]
        .parse()
        .unwrap();
    run(&c, "NOTIFY jobs, 'one'; NOTIFY nobody; NOTIFY JOBS").await;
    run(&c, "SELECT pg_notify('Other', NULL)").await;
    run(&c, "BEGIN; NOTIFY jobs, 'never'; ROLLBACK").await;
    let part = "BEGIN; NOTIFY jobs, 'a'; SAVEPOINT s; NOTIFY jobs, 'b'; ROLLBACK TO s;
        INSERT INTO t VALUES (1); NOTIFY jobs, 'c'; NOTIFY jobs, 'a'";
    run(&c, part).await;
    assert_eq!(fails(&c, "NOTIFY jobs; SELECT 1 / 0").await, "22012");
    run(&c, "ROLLBACK").await;
    run(&c, part).await;
    // It hears nothing in a transaction, but afterwards.
    run(&a, "BEGIN; SELECT 1").await;
    run(&c, "COMMIT; NOTIFY jobs, 'end'").await;
    for (channel, text) in [("jobs", "one"), ("jobs", ""), ("Other", "")] {
        let said = timeout(SOON, heard.recv()).await.unwrap();
        assert_eq!(said, Some((channel.into(), text.into(), number)));
    }
    assert!(timeout(A_MOMENT, heard.recv()).await.is_err());
    run(&a, "COMMIT").await;
    for text in ["a", "c", "end"] {
        let (_, said, _) = timeout(SOON, heard.recv()).await.unwrap().unwrap();
        assert_eq!(said, text);
    }

    // Only the commit begins or ends it, and whoever says something hears it too.
    run(
        &b,
        "BEGIN; LISTEN jobs; ROLLBACK; BEGIN; LISTEN x; NOTIFY x, '1'; COMMIT",
    )
    .await;
    run(&b, "BEGIN; UNLISTEN x; ROLLBACK").await;
    assert_eq!(numbers(&b, "SELECT pg_listening_channels()").await, ["x"]);
    run(&c, "NOTIFY jobs; NOTIFY x, '2'").await;
    run(&b, "UNLISTEN *").await;
    run(&c, "NOTIFY x, '3'").await;
    let parts = [
        "LISTEN x",
        "DISCARD ALL",
        "NOTIFY x, '4'",
        "LISTEN x; NOTIFY x, '5'",
    ];
    for sql in parts {
        run(&b, sql).await;
    }
    for text in ["1", "2", "5"] {
        let (channel, said, _) = timeout(SOON, heard_b.recv()).await.unwrap().unwrap();
        assert_eq!((&*channel, &*said), ("x", text));
    }
    let long = format!("NOTIFY x, '{}'", "x".repeat(8_000));
    assert_eq!(fails(&b, &long).await, "22023");
    drop((a, b));
    run(&c, "NOTIFY x").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_hears_what_was_rolled_back() {
    let server = Server::start(2);
    let ((_a, mut heard), b) = tokio::join!(
        async {
            let (client, heard) = listener(&server).await;
            run(&client, "LISTEN jobs").await;
            (client, heard)
        },
        server.connect()
    );
    run(
        &b,
        "CREATE TABLE p (id int PRIMARY KEY);
         CREATE TABLE t (n int REFERENCES p DEFERRABLE INITIALLY DEFERRED)",
    )
    .await;
    for (sql, code) in [
        ("NOTIFY jobs, 'bad'; LISTEN x; SELECT 1 / 0", "22012"),
        ("NOTIFY jobs, 'bad'; INSERT INTO t VALUES (1)", "23503"),
        ("SELECT pg_notify('jobs', 'bad'); SELECT nothing", "42703"),
        // The table is made at once.
        (
            "NOTIFY jobs, 'bad'; CREATE TABLE fresh (id int); SELECT 1 / 0",
            "22012",
        ),
        (
            "BEGIN; NOTIFY jobs, 'bad'; INSERT INTO t VALUES (1); COMMIT",
            "23503",
        ),
    ] {
        assert_eq!(fails(&b, sql).await, code, "{sql}");
        // Several statements begin their transaction before the first one runs.
        run(&b, "SELECT 1; SELECT 2").await;
    }
    let listening = numbers(&b, "SELECT count(*) FROM pg_listening_channels()").await;
    assert_eq!(listening, ["0"]);
    run(&b, "NOTIFY jobs, 'good'").await;
    run(&b, "NOTIFY jobs, 'more'; CREATE TABLE fresh2 (id int)").await;
    run(
        &b,
        "BEGIN; NOTIFY jobs, 'last'; COMMIT; BEGIN; NOTIFY jobs, 'bad'; ROLLBACK",
    )
    .await;
    for text in ["good", "more", "last"] {
        let (_, said, _) = timeout(SOON, heard.recv()).await.unwrap().unwrap();
        assert_eq!(said, text);
    }
}

/// Messages of others don't keep a connection that does nothing.
#[tokio::test(flavor = "multi_thread")]
async fn who_only_listens_is_idle() {
    let server = Server::start(1);
    let (a, mut heard) = listener(&server).await;
    let b = server.connect().await;
    run(&a, "LISTEN jobs; SET idle_session_timeout = 500").await;
    let start = Instant::now();
    while !a.is_closed() {
        assert!(start.elapsed() < SOON);
        run(&b, "NOTIFY jobs").await;
        sleep(Duration::from_millis(20)).await;
    }
    assert!(heard.recv().await.is_some());
}

/// A statement runs again if somebody else has changed its rows meanwhile. What it does with locks counts only once.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_that_runs_again_takes_each_lock_once() {
    let server = Server::start(2);
    let (a, b) = tokio::join!(server.connect(), server.connect());
    run(
        &a,
        "CREATE TABLE t (id int PRIMARY KEY, n int); INSERT INTO t VALUES (1, 0); CREATE SEQUENCE tries",
    )
    .await;
    let calls = "pg_advisory_lock(1), pg_advisory_unlock(5), nextval('tries')";
    let mut tries = 0;
    for statement in [
        format!("UPDATE t SET n = n + 1 WHERE id = 1 RETURNING {calls}"),
        format!(
            "INSERT INTO t VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET n = t.n + 1 RETURNING {calls}"
        ),
        format!(
            "WITH u AS (UPDATE t SET n = n + 1 WHERE id = 1 RETURNING n) SELECT {calls} FROM u"
        ),
        format!(
            "SET default_transaction_isolation = 'repeatable read'; \
             UPDATE t SET n = n + 1 WHERE id = 1 RETURNING {calls}"
        ),
    ] {
        run(&b, "SELECT pg_advisory_lock(5), pg_advisory_lock(5)").await;
        run(&a, "SELECT pg_advisory_lock(1)").await;
        let other = async {
            sleep(A_MOMENT).await;
            run(&a, "UPDATE t SET n = 10 WHERE id = 1").await;
            run(&a, "SELECT pg_advisory_unlock(1)").await;
        };
        // Its own messages, because a script is a transaction, which doesn't run again.
        let (set, statement) = statement.split_once("; ").unwrap_or(("", &statement));
        run(&b, set).await;
        let (result, ()) = tokio::join!(simple(&b, statement), other);
        let (rows, _) = result.unwrap();
        assert_eq!(rows[0][1], "t", "{statement}");
        let (rows, _) = simple(&a, "SELECT nextval('tries')").await.unwrap();
        let now: i64 = rows[0][0].parse().unwrap();
        assert!(now - tries > 2, "it ran only once: {statement}");
        tries = now;
        let (rows, _) = simple(&b, "SELECT n FROM t").await.unwrap();
        assert_eq!(rows[0][0], "11", "{statement}");
        for number in [1, 5] {
            assert!(!is_free(&a, number).await, "{number}: {statement}");
            run(&b, &format!("SELECT pg_advisory_unlock({number})")).await;
            assert!(is_free(&a, number).await, "{number}: {statement}");
        }
    }
}

/// The values of an `INSERT` are only computed once, also if it has to look again. So their locks stay.
#[tokio::test(flavor = "multi_thread")]
async fn locks_of_values_stay_while_an_insert_tries_again() {
    let server = Server::start(2);
    let (a, b, c) = tokio::join!(server.connect(), server.connect(), server.connect());
    run(
        &a,
        "CREATE TABLE t (id int PRIMARY KEY, n int); INSERT INTO t VALUES (1, 0)",
    )
    .await;
    run(&a, "SELECT pg_advisory_lock(1)").await;
    let insert = "INSERT INTO t VALUES (1, CASE WHEN pg_try_advisory_xact_lock(7) AND pg_try_advisory_lock(8) THEN 5 END) \
                  ON CONFLICT (id) DO UPDATE SET n = t.n + excluded.n \
                  RETURNING pg_advisory_unlock(8), pg_advisory_lock(1)";
    let next = async {
        sleep(A_MOMENT * 2).await;
        run(&c, "SELECT pg_advisory_lock(1)").await;
        // So the first try is over, and has given it back.
        sleep(A_MOMENT).await;
        assert!(!is_free(&a, 7).await);
        run(&c, "SELECT pg_advisory_unlock(1)").await;
    };
    let other = async {
        sleep(A_MOMENT).await;
        run(&a, "UPDATE t SET n = 10 WHERE id = 1").await;
        sleep(A_MOMENT * 2).await;
        run(&a, "SELECT pg_advisory_unlock(1)").await;
    };
    let (result, ..) = tokio::join!(simple(&b, insert), next, other);
    // Each try gives back what the values have taken, which counts only once.
    assert_eq!(result.unwrap().0[0][0], "t");
    assert!(is_free(&a, 8).await);
    assert!(is_free(&a, 7).await && !is_free(&a, 1).await);
    let (rows, _) = simple(&a, "SELECT n FROM t").await.unwrap();
    assert_eq!(rows[0][0], "15");
}

/// The same for what an `EXECUTE` gives a statement.
#[tokio::test(flavor = "multi_thread")]
async fn locks_of_arguments_stay_while_an_update_tries_again() {
    let server = Server::start(2);
    let (a, b, c) = tokio::join!(server.connect(), server.connect(), server.connect());
    run(
        &a,
        "CREATE TABLE t (id int PRIMARY KEY, n int); INSERT INTO t VALUES (1, 0); CREATE SEQUENCE tries",
    )
    .await;
    run(&a, "SELECT pg_advisory_lock(1)").await;
    let update = "UPDATE t SET n = n + 1 WHERE id = 1 AND $1 RETURNING n, pg_advisory_lock(1), nextval('tries')";
    run(&b, &format!("PREPARE p (bool) AS {update}")).await;
    let next = async {
        sleep(A_MOMENT * 2).await;
        run(&c, "SELECT pg_advisory_lock(1)").await;
        // So the first try is over, and has given it back.
        sleep(A_MOMENT).await;
        assert!(!is_free(&a, 7).await);
        run(&c, "SELECT pg_advisory_unlock(1)").await;
    };
    let other = async {
        sleep(A_MOMENT).await;
        run(&a, "UPDATE t SET n = 10 WHERE id = 1").await;
        sleep(A_MOMENT * 2).await;
        run(&a, "SELECT pg_advisory_unlock(1)").await;
    };
    let execute = simple(&b, "EXECUTE p (pg_try_advisory_xact_lock(7))");
    let (result, ..) = tokio::join!(execute, next, other);
    let (rows, _) = result.unwrap();
    assert_eq!((&*rows[0][0], &*rows[0][2]), ("11", "2"));
    assert!(is_free(&a, 7).await && !is_free(&a, 1).await);
}

/// A query reads again if too much changes while it waits, so that the rows as of its time are forgotten.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_reads_again_takes_each_lock_once() {
    let server = Server::start(1);
    let (a, b) = tokio::join!(server.connect(), server.connect());
    run(
        &a,
        "CREATE TABLE t (id int PRIMARY KEY, x text); INSERT INTO t VALUES (1, ''); \
         CREATE SEQUENCE tries",
    )
    .await;
    run(&a, "SELECT pg_advisory_lock(1)").await;
    let query =
        "SELECT (SELECT pg_advisory_lock(1)), (SELECT nextval('tries')), (SELECT count(*) FROM t)";
    let other = async {
        sleep(A_MOMENT).await;
        for n in 0..80 {
            let update = format!(
                "UPDATE t SET x = repeat('{}', 1000000) WHERE id = 1",
                n % 10
            );
            run(&a, &update).await;
        }
        run(&a, "SELECT pg_advisory_unlock(1)").await;
    };
    let (result, ()) = tokio::join!(simple(&b, query), other);
    let (rows, _) = result.unwrap();
    assert_eq!((&*rows[0][1], &*rows[0][2]), ("2", "1"));
    run(&b, "SELECT pg_advisory_unlock(1)").await;
    assert!(is_free(&a, 1).await);
}

/// Each of them has a thread, and all look at the same list.
#[tokio::test(flavor = "multi_thread")]
async fn many_who_wait_do_not_slow_down_the_others() {
    let server = Server::start(2);
    let (a, b) = tokio::join!(server.connect(), server.connect());
    run(&a, "SELECT pg_advisory_lock(1)").await;
    let clients = futures::future::join_all((0..200).map(|_| server.connect())).await;
    let turns = clients.iter().map(|client| async {
        run(client, "SELECT pg_advisory_lock(1)").await;
        run(client, "SELECT pg_advisory_unlock(1)").await;
    });
    let others = async {
        sleep(A_MOMENT).await;
        let started = Instant::now();
        for _ in 0..200 {
            run(&b, "SELECT pg_advisory_lock(2)").await;
            run(&b, "SELECT pg_advisory_unlock(2)").await;
        }
        run(&a, "SELECT pg_advisory_unlock(1)").await;
        started.elapsed()
    };
    let (_, time) = tokio::join!(futures::future::join_all(turns), others);
    // It took 40 seconds when each of them looked for deadlocks all the time.
    assert!(time < SOON / 2, "{time:?}");
    assert!(is_free(&b, 1).await);
}
