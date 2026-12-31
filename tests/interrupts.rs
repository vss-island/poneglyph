//! Statements that end before they are done: because the client says so, because they take too long, or because
//! somebody ends the connection.

mod common;

use std::pin::pin;
use std::time::{Duration, Instant};

use common::{Server, simple, state};
use futures::{FutureExt, SinkExt};
use tokio::time::{sleep, timeout};
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::{Client, Error, NoTls};

/// Much less than each of the statements would take, and enough for a busy computer.
const SOON: Duration = Duration::from_secs(20);

/// Statements that take minutes or never end.
const SLOW: [&str; 9] = [
    "SELECT pg_sleep(1000)",
    // The sum isn't known before the last pair.
    "SELECT count(*) FROM many a, many b, many c WHERE a.n + b.n + c.n = 7",
    "SELECT count(*) FROM generate_series(1, 100000) a, generate_series(1, 100000) b WHERE a + b = 7",
    "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n % 10 + 1 FROM r) SELECT max(n) FROM r",
    "SELECT (SELECT count(*) FROM many b, many c WHERE b.n + c.n = a.n) FROM many a",
    "INSERT INTO many SELECT 100000 + a.n FROM many a, many b, many c GROUP BY a.n",
    "UPDATE many SET n = 0 WHERE pg_sleep(1) IS NOT NULL",
    "DELETE FROM many WHERE n IN (SELECT a.n FROM many a, many b, many c GROUP BY a.n)",
    "CREATE TABLE copied AS SELECT a.n FROM many a, many b, many c GROUP BY a.n",
];

async fn start() -> (Server, Client) {
    let server = Server::start(3);
    let client = server.connect().await;
    let sql =
        "CREATE TABLE many (n int PRIMARY KEY); INSERT INTO many SELECT generate_series(1, 2000)";
    client.batch_execute(sql).await.unwrap();
    (server, client)
}

async fn one(client: &Client, sql: &str) -> String {
    let (rows, _) = simple(client, sql).await.unwrap();
    rows[0][0].clone()
}

/// Runs a statement, and cancels it as soon as it waits for that.
async fn canceled<T>(
    client: &Client,
    statement: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    let token = client.cancel_token();
    let cancel = async {
        sleep(Duration::from_millis(100)).await;
        token.cancel_query(NoTls).await.unwrap();
    };
    let both = async { tokio::join!(statement, cancel) };
    let (result, ()) = timeout(SOON, both).await.expect("it doesn't end");
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_can_cancel_a_statement() {
    let (_server, client) = start().await;
    for sql in SLOW {
        let error = canceled(&client, client.batch_execute(sql)).await;
        let error = error.unwrap_err();
        let message = error.as_db_error().unwrap().message();
        assert_eq!(state(&error), "57014", "{sql}: {message}");
        assert!(message.ends_with("due to user request"), "{sql}: {message}");
        // The same with the protocol for prepared statements.
        let error = canceled(&client, client.execute(sql, &[])).await;
        assert_eq!(state(&error.unwrap_err()), "57014", "{sql}");
        let sql = "SELECT count(*) || ' ' || sum(n) FROM many";
        assert_eq!(one(&client, sql).await, "2000 2001000");
    }
    // Nothing runs, so this has no effect on what comes next.
    client.cancel_token().cancel_query(NoTls).await.unwrap();
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        one(&client, "SELECT to_regclass('copied') IS NULL").await,
        "t"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_has_only_as_much_time_as_it_is_given() {
    let (_server, client) = start().await;
    for sql in SLOW {
        let set = "SET statement_timeout = 100";
        client.batch_execute(set).await.unwrap();
        let started = Instant::now();
        let result = timeout(SOON, client.batch_execute(sql)).await;
        let error = result.expect(sql).unwrap_err();
        let time = started.elapsed();
        assert!(time >= Duration::from_millis(100), "{sql}");
        let message = error.as_db_error().unwrap().message();
        assert_eq!(state(&error), "57014", "{sql}: {message}");
        assert!(message.ends_with("statement timeout"), "{sql}: {message}");
        client
            .batch_execute("RESET statement_timeout")
            .await
            .unwrap();
        let sql = "SELECT count(*) || ' ' || sum(n) FROM many";
        assert_eq!(one(&client, sql).await, "2000 2001000");
    }
    // Each statement has the whole time, and a transaction can go on from a savepoint.
    let sql = "SET statement_timeout = '700ms'; BEGIN; INSERT INTO many VALUES (-1); SELECT pg_sleep(0.4); \
               SELECT pg_sleep(0.4); SAVEPOINT s; INSERT INTO many VALUES (-2)";
    client.batch_execute(sql).await.unwrap();
    let error = client.batch_execute("SELECT pg_sleep(9)").await;
    assert_eq!(state(&error.unwrap_err()), "57014");
    let error = client.batch_execute("SELECT 1").await;
    assert_eq!(state(&error.unwrap_err()), "25P02");
    client.batch_execute("ROLLBACK TO s; COMMIT").await.unwrap();
    assert_eq!(
        one(&client, "SELECT count(*) FROM many WHERE n < 0").await,
        "1"
    );
}

/// A `COPY` and a new constraint have several steps, and are undone altogether.
#[tokio::test(flavor = "multi_thread")]
async fn what_has_several_steps_is_undone() {
    let (_server, client) = start().await;
    client
        .batch_execute("SET statement_timeout = '300ms'")
        .await
        .unwrap();
    let mut sink = pin!(
        client
            .copy_in::<_, BytesMut>("COPY many FROM STDIN")
            .await
            .unwrap()
    );
    sink.send("90000\n".into()).await.unwrap();
    sink.flush().await.unwrap();
    sleep(Duration::from_millis(400)).await;
    // The answer comes with one of these.
    let _ = sink.send("90001\n".into()).await;
    let error = sink.finish().await.unwrap_err();
    assert_eq!(state(&error), "57014");
    assert_eq!(
        one(&client, "SELECT count(*) FROM many WHERE n >= 90000").await,
        "0"
    );

    // Wherever it ends, the constraint is there and all rows meet it, or it is gone.
    let mut ends = Vec::new();
    for milliseconds in [1, 2, 5, 10, 20, 40, 80] {
        let set = format!("SET statement_timeout = {milliseconds}");
        client.batch_execute(&set).await.unwrap();
        let add = "ALTER TABLE many ADD CONSTRAINT later UNIQUE (n)";
        let result = client.batch_execute(add).await;
        client.batch_execute("RESET ALL").await.unwrap();
        let sql = "SELECT count(*) FROM pg_constraint WHERE conname = 'later'";
        let count = one(&client, sql).await;
        ends.push(result.is_ok());
        match result {
            Ok(()) => {
                assert_eq!(count, "1");
                let drop = "ALTER TABLE many DROP CONSTRAINT later";
                client.batch_execute(drop).await.unwrap();
            }
            Err(error) => {
                assert_eq!((state(&error).as_str(), count.as_str()), ("57014", "0"));
            }
        }
    }
    assert!(ends.contains(&false), "it was too fast");
}

/// The time of a statement can be over while another client's thread commits its transaction. What the client hears is still
/// what has happened, and nobody else's statement ends because of it.
#[tokio::test(flavor = "multi_thread")]
async fn the_answer_to_a_commit_is_true_when_the_time_runs_out() {
    const COUNT: i32 = 400;
    let (server, client) = start().await;
    let table = "CREATE TABLE halves (client int, n int, half int, PRIMARY KEY (half, client, n))";
    client.batch_execute(table).await.unwrap();
    let clients = (0..12).map(|number| {
        let server = &server;
        async move {
            let client = server.connect().await;
            let is_limited = number % 3 > 0;
            if is_limited {
                let set = "SET statement_timeout = 1";
                client.batch_execute(set).await.unwrap();
            }
            let mut made = Vec::new();
            for n in 0..COUNT {
                let insert = format!(
                    "INSERT INTO halves SELECT {number}, {n}, half FROM generate_series(1, 4) half"
                );
                // Some take a while before they commit, so the time ends at all kinds of moments.
                let sleep = f64::from(n % 10) / 10_000.0;
                let sql = match n % 2 {
                    0 => insert,
                    _ => format!("{insert} WHERE pg_sleep({sleep}) IS NOT NULL"),
                };
                match client.batch_execute(&sql).await {
                    Ok(()) => made.push(n),
                    Err(e) => assert!(is_limited && state(&e) == "57014", "{number}: {e:?}"),
                }
            }
            made
        }
    });
    let made = futures::future::join_all(clients).await;
    for (number, made) in made.iter().enumerate() {
        let sql =
            format!("SELECT n, count(*) FROM halves WHERE client = {number} GROUP BY n ORDER BY n");
        let (rows, _) = simple(&client, &sql).await.unwrap();
        let there: Vec<_> = rows.iter().map(|row| (&row[0][..], &row[1][..])).collect();
        let made: Vec<_> = made.iter().map(i32::to_string).collect();
        let made: Vec<_> = made.iter().map(|n| (&n[..], "4")).collect();
        assert_eq!(there, made, "client {number}");
    }
    let limited = made.iter().skip(1).step_by(3).map(Vec::len);
    let limited: usize = limited.sum();
    assert!(limited > 0 && limited < 4 * COUNT as usize, "{limited}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_can_be_ended() {
    let (server, client) = start().await;
    let code = |error: &Error| error.code().map(|code| code.code().to_string());
    // By another client, while it does something and while it does nothing.
    for is_busy in [true, false] {
        let other = server.connect().await;
        let number = one(&other, "SELECT pg_backend_pid()").await;
        let sleeping = async {
            match is_busy {
                true => Some(
                    other
                        .batch_execute("SELECT pg_sleep(1000)")
                        .await
                        .unwrap_err(),
                ),
                false => None,
            }
        };
        let sql = format!("SELECT pg_terminate_backend({number})");
        let end = async {
            sleep(Duration::from_millis(100)).await;
            assert_eq!(one(&client, &sql).await, "t");
        };
        let (error, ()) = tokio::join!(sleeping, end);
        if let Some(error) = error {
            assert_eq!(code(&error).as_deref(), Some("57P01"));
        }
        let started = Instant::now();
        while !other.is_closed() {
            assert!(started.elapsed() < SOON);
            sleep(Duration::from_millis(10)).await;
        }
        // Soon it is gone. The client can notice the end before the server has forgotten the connection.
        loop {
            let was_there = one(&client, &sql).await;
            if was_there == "f" {
                break;
            }
            assert_eq!(was_there, "t");
            assert!(started.elapsed() < SOON);
            sleep(Duration::from_millis(10)).await;
        }
    }
    // Because it does nothing.
    for (setting, before) in [
        ("idle_session_timeout", ""),
        (
            "idle_in_transaction_session_timeout",
            "BEGIN; INSERT INTO many VALUES (-1)",
        ),
    ] {
        let other = server.connect().await;
        let set = format!("SET {setting} = '200ms'; SELECT pg_sleep(0.4)");
        other.batch_execute(&set).await.unwrap();
        other.batch_execute(before).await.unwrap();
        let started = Instant::now();
        while !other.is_closed() {
            assert!(started.elapsed() < SOON, "{setting}");
            sleep(Duration::from_millis(10)).await;
        }
    }
    assert_eq!(one(&client, "SELECT count(*) FROM many").await, "2000");
    // The server can stop while a client waits for an answer. On a busy computer it may be there already.
    let _ = client.batch_execute("SELECT 1").now_or_never();
}

/// A client can send the next statement before it has the answer to the one that it cancels.
#[tokio::test(flavor = "multi_thread")]
async fn what_comes_after_a_canceled_statement_still_runs() {
    let (_server, client) = start().await;
    let sleeping = client.batch_execute("SELECT pg_sleep(1000)");
    let next = client.batch_execute("INSERT INTO many VALUES (-1)");
    let both = async {
        let (sleeping, next) = tokio::join!(sleeping, next);
        next.unwrap();
        sleeping
    };
    let error = canceled(&client, both).await.unwrap_err();
    assert_eq!(state(&error), "57014");
    assert_eq!(one(&client, "SELECT count(*) FROM many").await, "2001");
}

/// Whoever sleeps shares a thread with others.
#[tokio::test(flavor = "multi_thread")]
async fn nobody_waits_for_whoever_sleeps() {
    let (server, client) = start().await;
    let table = "CREATE TABLE naps (n int PRIMARY KEY, nap text)";
    client.batch_execute(table).await.unwrap();
    // More than there are threads for clients, see `src/server.rs`.
    let count = 8 + 4 * std::thread::available_parallelism().map_or(1, usize::from);
    let mut sleeping = Vec::new();
    for number in 0..count {
        let other = server.connect().await;
        sleeping.push(tokio::spawn(async move {
            let sql = format!("INSERT INTO naps VALUES ({number}, pg_sleep(1000)::text)");
            other.batch_execute(&sql).await
        }));
    }
    sleep(Duration::from_millis(200)).await;
    let answer = tokio::time::timeout(SOON, one(&client, "SELECT count(*) FROM naps")).await;
    assert_eq!(answer.expect("a thread is blocked"), "0");
    let next = tokio::time::timeout(SOON, server.connect()).await;
    assert!(next.is_ok(), "a thread is blocked");
    for other in sleeping {
        assert!(!other.is_finished());
        other.abort();
    }
}
