//! Loading what `pg_dump` has made of a Postgres database.
//!
//! `dump/shop.sql` is from Postgres 16, with `pg_dump --clean --if-exists`. The database was made with `dump/made_with.sql`.

mod common;

use std::pin::pin;

use common::{Server, simple};
use futures::SinkExt;
use tokio_postgres::Client;
use tokio_postgres::types::private::BytesMut;

const DUMP: &str = include_str!("dump/shop.sql");

/// Does what psql does with a file.
async fn load(client: &Client, dump: &str) -> Result<(), tokio_postgres::Error> {
    let mut lines = dump.lines();
    let mut sql = String::new();
    while let Some(line) = lines.next() {
        if sql.is_empty() && (line.is_empty() || line.starts_with(['\\', '-'])) {
            continue;
        }
        sql.push_str(line);
        sql.push('\n');
        // Within the text of the only comment with more than one line, none ends like this.
        if !line.ends_with(';') {
            continue;
        }
        let sql = std::mem::take(&mut sql);
        if sql.starts_with("COPY ") {
            let rows = lines.by_ref().take_while(|line| *line != "\\.");
            let rows: String = rows.flat_map(|line| [line, "\n"]).collect();
            let mut sink = pin!(client.copy_in::<_, BytesMut>(&sql).await?);
            sink.send(rows.as_bytes().into()).await?;
            sink.finish().await?;
        } else {
            client.batch_execute(&sql).await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dump_of_postgres_can_be_loaded() {
    let server = Server::start(4);
    let client = server.connect().await;
    let error = load(&client, DUMP).await.unwrap_err();
    let error = error.as_db_error().unwrap();
    assert_eq!(error.message(), "role \"postgres\" does not exist");
    client.batch_execute("CREATE USER postgres").await.unwrap();
    // The second time, it takes everything away first.
    for _ in 0..2 {
        load(&client, DUMP).await.unwrap();
        // As in dumps, names have their schema until then.
        client.batch_execute("RESET search_path").await.unwrap();
        let cases = include_str!("dump/answers.txt").split("\n\n").skip(1);
        for case in cases {
            let (sql, expected) = case.split_once('\n').unwrap();
            let (rows, _) = simple(&client, sql).await.unwrap();
            let line = |row: Vec<String>| {
                let line = row.join("|");
                line.replace('\\', "\\\\").replace('\n', "\\n")
            };
            let rows: Vec<_> = rows.into_iter().map(line).collect();
            assert_eq!(rows, expected.lines().collect::<Vec<_>>(), "{sql}");
        }
    }
    for (sql, code) in [
        ("INSERT INTO orders (customer) VALUES (999)", "23503"),
        ("INSERT INTO customers (email) VALUES ('no')", "23514"),
        ("INSERT INTO customers (email) VALUES ('c1@x.org')", "23505"),
        (
            "INSERT INTO customers (id, email) VALUES (1, 'z@z')",
            "23505",
        ),
        (
            "INSERT INTO customers (id, email) VALUES (NULL, 'a@b')",
            "23502",
        ),
        ("DELETE FROM orders WHERE id = 1", "23503"),
        ("INSERT INTO orders (id, customer) VALUES (99, 1)", "428C9"),
    ] {
        let error = client.batch_execute(sql).await.unwrap_err();
        assert_eq!(common::state(&error), code, "{sql}");
    }
}

/// What a client says in its connection string or with `PGOPTIONS`.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_can_have_options() {
    let server = Server::start(1);
    let connect = async |options: &str| {
        let mut config = tokio_postgres::Config::new();
        let config = config.host("127.0.0.1").port(server.address.port());
        let config = config.user("test").options(options);
        let (client, connection) = config.connect(tokio_postgres::NoTls).await?;
        tokio::spawn(connection);
        Ok::<_, tokio_postgres::Error>(client)
    };
    let client = connect("-c poneglyph.copy_in_parts=on --statement-timeout=5min").await;
    let client = client.unwrap();
    let (rows, _) = simple(&client, "SHOW poneglyph.copy_in_parts")
        .await
        .unwrap();
    assert_eq!(rows, [["on"]]);
    // RESET goes back to these.
    client
        .batch_execute("SET statement_timeout = 7; RESET ALL")
        .await
        .unwrap();
    let (rows, _) = simple(&client, "SHOW statement_timeout").await.unwrap();
    assert_eq!(rows, [["5min"]]);
    // So does DEFAULT, and a null.
    for back in [
        "SET statement_timeout TO DEFAULT",
        "SELECT set_config('statement_timeout', NULL, false)",
    ] {
        let sql = format!("SET statement_timeout = 7000; {back}; SHOW statement_timeout");
        let (rows, _) = simple(&client, &sql).await.unwrap();
        assert_eq!(rows.last().unwrap(), &["5min"], "{back}");
    }
    for (options, code) in [
        ("-c nope=1", "42704"),
        ("-c statement_timeout=soon", "22023"),
        ("-c timezone=CET", "0A000"),
        ("-c a;b=1", "42601"),
        ("nonsense", "42601"),
    ] {
        let error = connect(options).await.map(|_| ()).unwrap_err();
        let error = error.as_db_error().unwrap();
        let found = (error.severity(), error.code().code());
        assert_eq!(found, ("FATAL", code), "{options}");
    }
}
