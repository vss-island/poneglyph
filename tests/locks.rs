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
