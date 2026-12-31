//! `COPY` from clients and to them.

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::pin::pin;
use std::time::Duration;

use common::{Server, simple};
use futures::{SinkExt, StreamExt};
use tokio_postgres::error::DbError;
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::{Client, CopyInSink, Error};

const TABLES: &str = "
    CREATE TABLE ct (a int PRIMARY KEY, b text, c numeric(8, 2), d varchar(3), e boolean DEFAULT true);
    CREATE TABLE one (x text PRIMARY KEY);
    CREATE TABLE ty (id bigint PRIMARY KEY, i2 smallint, r real, f float8, b bytea, ts timestamptz, t timestamp,
        da date, ti time, iv interval, u uuid, j json, jb jsonb, ar int[], tr text[]);
    CREATE TABLE idt (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, n int NOT NULL CHECK (n > 0));
    CREATE VIEW cv AS SELECT a FROM ct";

const ROWS: &str = r#"
    INSERT INTO ct VALUES (1, E'a\tb\n\\c', 1, 'x', true), (2, NULL, NULL, '', false), (3, 'q"r,s', 2, '\N', NULL),
        (4, '\.', 2, 'é', NULL), (5, E'\r\x08\x0c\x0b\x01|', 2, 'a|b', NULL);
    INSERT INTO one VALUES ('\.'), (''), ('x');
    INSERT INTO ty VALUES (1, 2, 1.5, 'NaN', '\xff00', '2020-01-02 03:04:05+02', '2020-01-02 03:04:05', '2020-01-02',
        '03:04', '1 day 2:03', '00000000-0000-0000-0000-000000000001', '{"a":1}', '{"b": 1}', '{1,NULL}',
        '{"a b",c}');
    INSERT INTO ty (id) VALUES (2)"#;

/// Undoes what the files with the cases write instead of some bytes.
fn unescaped(text: &str) -> Vec<u8> {
    let mut bytes = text.bytes();
    let mut all = Vec::new();
    while let Some(byte) = bytes.next() {
        all.push(match byte {
            b'\\' => match bytes.next().expect("something comes after it") {
                b'n' => b'\n',
                b't' => b'\t',
                b'r' => b'\r',
                b'x' => {
                    let digits = [bytes.next().unwrap(), bytes.next().unwrap()];
                    u8::from_str_radix(std::str::from_utf8(&digits).unwrap(), 16).unwrap()
                }
                other => other,
            },
            other => other,
        });
    }
    all
}

/// Sends the data in parts of this size.
async fn copy_in(client: &Client, sql: &str, data: &[u8], size: usize) -> Result<u64, Error> {
    let sink: CopyInSink<BytesMut> = client.copy_in(sql).await?;
    let mut sink = pin!(sink);
    for part in data.chunks(size) {
        // What is wrong only shows at the end.
        if sink.send(BytesMut::from(part)).await.is_err() {
            break;
        }
    }
    sink.finish().await
}

async fn copy_out(client: &Client, sql: &str) -> Result<Vec<u8>, Error> {
    let mut stream = pin!(client.copy_out(sql).await?);
    let mut data = Vec::new();
    while let Some(part) = stream.next().await {
        data.extend(part?);
    }
    Ok(data)
}

fn db_error(e: Error) -> DbError {
    match e.as_db_error() {
        Some(e) => e.clone(),
        None => panic!("{e:?}"),
    }
}

fn code_of(e: Error) -> String {
    db_error(e).code().code().into()
}

/// The groups of lines in a file, without the comments.
fn cases(text: &str) -> Vec<Vec<&str>> {
    let groups = text.split("\n\n").skip(1);
    groups.map(|group| group.lines().collect()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_come_in_as_in_postgres() {
    let server = Server::start(4);
    let client = &server.connect().await;
    client.batch_execute(TABLES).await.unwrap();
    for case in cases(include_str!("copy/from.txt")) {
        let [sql, data, expected] = case[..] else {
            panic!("{case:?}");
        };
        let data = unescaped(data.strip_prefix("data ").unwrap());
        let table = sql["COPY ".len()..].split([' ', '(']).next().unwrap();
        for size in [data.len().max(1), 1] {
            let result = copy_in(client, sql, &data, size).await;
            let found = match result {
                Err(e) => format!("error {}", code_of(e)),
                Ok(count) => {
                    let columns = if sql.contains("idt(n)") { "n" } else { "*" };
                    let query = format!("SELECT {columns} FROM {table} ORDER BY 1");
                    let rows = simple(client, &query).await.unwrap().0.len();
                    assert_eq!(count, rows as u64, "{case:?}");
                    let query = format!("COPY ({query}) TO STDOUT");
                    let rows = copy_out(client, &query).await.unwrap();
                    format!("rows {}", String::from_utf8(rows).unwrap())
                }
            };
            let expected = String::from_utf8(unescaped(expected)).unwrap();
            assert_eq!(found, expected, "{case:?} in parts of {size} bytes");
            if found.starts_with("rows") {
                let delete = format!("DELETE FROM {table}");
                client.batch_execute(&delete).await.unwrap();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_go_out_as_in_postgres() {
    let server = Server::start(4);
    let client = &server.connect().await;
    client.batch_execute(TABLES).await.unwrap();
    client.batch_execute(ROWS).await.unwrap();
    for case in cases(include_str!("copy/to.txt")) {
        let [sql, expected] = case[..] else {
            panic!("{case:?}");
        };
        let found = match copy_out(client, sql).await {
            Ok(data) => [b"data ", &data[..]].concat(),
            Err(e) => format!("error {}", code_of(e)).into_bytes(),
        };
        assert_eq!(found, unescaped(expected), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_binary_copy_comes_back() {
    let server = Server::start(4);
    let client = &server.connect().await;
    client.batch_execute(TABLES).await.unwrap();
    client.batch_execute(ROWS).await.unwrap();
    let text = "COPY (SELECT * FROM ty ORDER BY id) TO STDOUT";
    let before = copy_out(client, text).await.unwrap();
    let data = copy_out(client, "COPY ty TO STDOUT (FORMAT binary)").await;
    let data = data.unwrap();
    let copy = "COPY ty FROM STDIN BINARY";
    for size in [1, 7, data.len()] {
        client.batch_execute("DELETE FROM ty").await.unwrap();
        let count = copy_in(client, copy, &data, size).await.unwrap();
        assert_eq!(count, 2);
        assert_eq!(copy_out(client, text).await.unwrap(), before);
    }
    client.batch_execute("DELETE FROM ty").await.unwrap();
    // Without its end, it isn't complete, wherever it stops. Postgres takes one without the last two bytes.
    for len in 0..data.len() - 2 {
        let result = copy_in(client, copy, &data[..len], 5).await;
        let Err(e) = result else {
            // It stops between two rows.
            client.batch_execute("DELETE FROM ty").await.unwrap();
            continue;
        };
        assert_eq!(code_of(e), "22P04", "{len} bytes");
    }
    let too_long = [&data[..], b"x"].concat();
    let e = copy_in(client, copy, &too_long, 100).await.unwrap_err();
    assert_eq!(code_of(e), "22P04");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_error_says_where_it_is() {
    let server = Server::start(2);
    let client = &server.connect().await;
    client.batch_execute(TABLES).await.unwrap();
    let place = async |data: &str| {
        let result = copy_in(client, "COPY ct (a, c) FROM STDIN", data.as_bytes(), 9).await;
        db_error(result.unwrap_err()).where_().map(String::from)
    };
    let found = place("1\t2\n2\tx\n").await.unwrap();
    assert!(found.starts_with("COPY ct, line 2, column c"), "{found}");
    let found = place("1\t2\n2\t3\n\n").await.unwrap();
    assert!(found.starts_with("COPY ct, line 3"), "{found}");
    // Nothing of it stays.
    let count = simple(client, "SELECT count(*) FROM ct").await.unwrap();
    assert_eq!(count.0, [["0"]]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_copy_needs_parts() {
    let server = Server::start(4);
    let client = &server.connect().await;
    client.batch_execute(TABLES).await.unwrap();
    let line = |i: usize| format!("{i}\t{}\n", "note ".repeat(500));
    let data: String = (0..12_000).map(line).collect();
    let copy = "COPY ct (a, b) FROM STDIN";
    let count = async || {
        let count = simple(client, "SELECT count(*) FROM ct").await.unwrap();
        count.0[0][0].parse::<usize>().unwrap()
    };
    let size = 500_000;
    let e = db_error(
        copy_in(client, copy, data.as_bytes(), size)
            .await
            .unwrap_err(),
    );
    assert_eq!(e.code().code(), "54000");
    let hint = e.hint().unwrap();
    assert!(hint.contains("poneglyph.copy_in_parts"), "{hint}");
    assert_eq!(count().await, 0);

    let on = "SET poneglyph.copy_in_parts = on";
    client.batch_execute(on).await.unwrap();
    // The last line has a key that is there already.
    let bad = format!("{data}5\tx\n");
    let e = db_error(
        copy_in(client, copy, bad.as_bytes(), size)
            .await
            .unwrap_err(),
    );
    assert_eq!(e.code().code(), "23505");
    let kept = count().await;
    assert!(kept >= 10_000, "{kept}");
    let hint = format!("The first {kept} rows are in the table.");
    let said = [e.hint(), e.detail(), Some(e.message())];
    assert!(said.iter().flatten().any(|s| s.contains(&hint)), "{e:?}");
    client.batch_execute("DELETE FROM ct").await.unwrap();
    let copied = copy_in(client, copy, data.as_bytes(), size).await.unwrap();
    assert_eq!((copied, count().await), (12_000, 12_000));

    // In a transaction, there are no parts, because it ends all together.
    client
        .batch_execute("BEGIN; DELETE FROM ct WHERE a < 0")
        .await
        .unwrap();
    let more: String = (20_000..32_000).map(line).collect();
    let e = copy_in(client, copy, more.as_bytes(), size)
        .await
        .unwrap_err();
    assert_eq!(code_of(e), "54000");
    client.batch_execute("ROLLBACK").await.unwrap();
    assert_eq!(count().await, 12_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn parts_are_set_like_other_settings() {
    let server = Server::start(2);
    let client = &server.connect().await;
    let set = async |sql: &str| {
        client.batch_execute(sql).await.unwrap();
        let shown = simple(client, "SHOW poneglyph.copy_in_parts").await;
        let shown = shown.unwrap().0[0][0].clone();
        client
            .batch_execute("RESET poneglyph.copy_in_parts")
            .await
            .unwrap();
        shown
    };
    let two = client
        .batch_execute("SET poneglyph.copy_in_parts = true, false")
        .await;
    assert_eq!(code_of(two.unwrap_err()), "22023");
    let on = "SET poneglyph.copy_in_parts = on";
    let local = "SET LOCAL poneglyph.copy_in_parts = on";
    let off = "SET LOCAL poneglyph.copy_in_parts = off";
    for (sql, expected) in [
        (on.to_string(), "on"),
        (format!("BEGIN; {on}; COMMIT"), "on"),
        (format!("BEGIN; {on}; ROLLBACK"), "off"),
        (
            format!("BEGIN; SAVEPOINT s; {on}; ROLLBACK TO s; COMMIT"),
            "off",
        ),
        (
            format!("BEGIN; {on}; SAVEPOINT s; {off}; ROLLBACK TO s; COMMIT"),
            "on",
        ),
        (local.to_string(), "off"),
        (format!("BEGIN; {local}; COMMIT"), "off"),
        (format!("BEGIN; {on}; {off}; COMMIT"), "on"),
    ] {
        assert_eq!(set(&sql).await, expected, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_changes_during_a_copy() {
    let server = Server::start(2);
    let client = &server.connect().await;
    let other = &server.connect().await;
    client.batch_execute(TABLES).await.unwrap();
    let rows = |from: usize| -> String { (from..from + 1_000).map(|i| format!("{i}\n")).collect() };
    for (setting, kept) in [("off", 0), ("on", 1_000)] {
        let set = format!("SET poneglyph.copy_in_parts = {setting}");
        client.batch_execute(&set).await.unwrap();
        let sink: CopyInSink<BytesMut> = client.copy_in("COPY ct (a) FROM STDIN").await.unwrap();
        let mut sink = pin!(sink);
        sink.send(BytesMut::from(&*rows(0))).await.unwrap();
        if kept > 0 {
            // Until the first part is there.
            let count = "SELECT count(*) FROM ct";
            let started = std::time::Instant::now();
            while simple(other, count).await.unwrap().0[0][0] != "1000" {
                assert!(started.elapsed() < Duration::from_secs(20));
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        let alter = format!("ALTER TABLE ct ADD COLUMN x{setting} int");
        other.batch_execute(&alter).await.unwrap();
        let _ = sink.send(BytesMut::from(&*rows(1_000))).await;
        let e = db_error(sink.finish().await.unwrap_err());
        assert_eq!(e.code().code(), "40001", "{e:?}");
        if kept > 0 {
            assert_eq!(e.hint(), Some("The first 1000 rows are in the table."));
        }
        let count = simple(client, "SELECT count(*) FROM ct").await.unwrap();
        assert_eq!(count.0, [[kept.to_string()]]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_savepoint_undoes_a_copy() {
    let server = Server::start(2);
    let client = &server.connect().await;
    client.batch_execute(TABLES).await.unwrap();
    client
        .batch_execute("BEGIN; INSERT INTO one VALUES ('before'); SAVEPOINT s")
        .await
        .unwrap();
    // Several parts have been inserted when it fails, and the same rows come again afterwards.
    let rows: String = (0..2_500).map(|i| format!("{i}\n")).collect();
    let copy = "COPY one FROM STDIN";
    for bad in ["\\0\n", "7\n", "a\tb\n"] {
        let data = format!("{rows}{bad}");
        copy_in(client, copy, data.as_bytes(), 1_000)
            .await
            .unwrap_err();
        client.batch_execute("ROLLBACK TO s").await.unwrap();
        let count = simple(client, "SELECT count(*) FROM one").await.unwrap();
        assert_eq!(count.0, [["1"]]);
    }
    let count = copy_in(client, copy, rows.as_bytes(), 1_000).await.unwrap();
    assert_eq!(count, 2_500);
    client.batch_execute("RELEASE s; COMMIT").await.unwrap();
    let count = simple(client, "SELECT count(*) FROM one").await.unwrap();
    assert_eq!(count.0, [["2501"]]);
}

/// Without BEGIN, only the commit finds out that a row is in the data twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_can_be_in_the_data_twice() {
    let server = Server::start(4);
    let client = &server.connect().await;
    let tables =
        "CREATE TABLE tree (id bigint PRIMARY KEY, parent bigint REFERENCES tree, note text);
        CREATE TABLE codes (id bigint PRIMARY KEY, code bigint UNIQUE)";
    client.batch_execute(tables).await.unwrap();
    let count = async |table: &str| {
        let count = simple(client, &format!("SELECT count(*) FROM {table}")).await;
        count.unwrap().0[0][0].clone()
    };
    let line = |i: i64| format!("{i}\t{}\t\\N\n", i / 2);
    // Each row refers to an earlier one, and the first one to itself.
    let rows: String = (0..3_000).map(line).collect();
    let copy = "COPY tree FROM STDIN";
    for twice in [0, 1_500, 2_999] {
        let data = format!("{rows}{}", line(twice));
        let error = db_error(
            copy_in(client, copy, data.as_bytes(), 9_000)
                .await
                .unwrap_err(),
        );
        assert_eq!(error.code().code(), "23505");
        assert!(error.message().contains(&format!("({twice})")), "{error}");
        assert_eq!(count("tree").await, "0");
    }
    // A row that is missing, and one that comes later.
    let data = format!("{rows}5000\t5001\t\\N\n");
    let error = copy_in(client, copy, data.as_bytes(), 9_000)
        .await
        .unwrap_err();
    assert_eq!(code_of(error), "23503");
    let data = format!("{data}5001\t1\t\\N\n");
    let copied = copy_in(client, copy, data.as_bytes(), 9_000).await;
    assert_eq!(copied.unwrap(), 3_002);
    // Now they are there already.
    let error = copy_in(client, copy, line(7).as_bytes(), 9)
        .await
        .unwrap_err();
    assert_eq!(code_of(error), "23505");
    assert_eq!(count("tree").await, "3002");

    let data: String = (0..2_000).map(|i| format!("{i}\t{i}\n")).collect();
    let copy = "COPY codes FROM STDIN";
    let error = copy_in(client, copy, format!("{data}2000\t7\n").as_bytes(), 9_000).await;
    assert_eq!(code_of(error.unwrap_err()), "23505");
    assert_eq!(
        copy_in(client, copy, data.as_bytes(), 9_000).await.unwrap(),
        2_000
    );
    // The same for a statement with rows of its own.
    for (sql, code) in [
        (
            "INSERT INTO tree VALUES (9001, 1), (9002, 1), (9001, 2)",
            "23505",
        ),
        (
            "INSERT INTO tree SELECT 9000 + i % 1500, 1 FROM generate_series(1, 2000) i",
            "23505",
        ),
        (
            "INSERT INTO tree VALUES (9001, 9002), (9002, 9003)",
            "23503",
        ),
    ] {
        assert_eq!(
            code_of(client.batch_execute(sql).await.unwrap_err()),
            code,
            "{sql}"
        );
    }
    let sql = "INSERT INTO tree VALUES (9001, 9002), (9002, 9001)";
    client.batch_execute(sql).await.unwrap();
    assert_eq!(count("tree").await, "3004");
}

/// A client that sends messages as it likes.
struct Raw(TcpStream);

fn message(kind: u8, body: &[u8]) -> Vec<u8> {
    let len = (body.len() as u32 + 4).to_be_bytes();
    [&[kind][..], &len, body].concat()
}

fn query(sql: &str) -> Vec<u8> {
    message(b'Q', &[sql.as_bytes(), b"\0"].concat())
}

fn data(text: &str) -> Vec<u8> {
    message(b'd', text.as_bytes())
}

fn done() -> Vec<u8> {
    message(b'c', b"")
}

fn failed() -> Vec<u8> {
    message(b'f', b"stop\0")
}

fn sync() -> Vec<u8> {
    message(b'S', b"")
}

/// Parses, binds and runs a statement.
fn prepared(sql: &str) -> Vec<u8> {
    let parse = [b"\0", sql.as_bytes(), b"\0\0\0"].concat();
    let parts = [
        message(b'P', &parse),
        message(b'B', &[0; 8]),
        message(b'D', b"P\0"),
        message(b'E', &[0; 5]),
    ];
    parts.concat()
}

impl Raw {
    fn connect(server: &Server) -> Self {
        let stream = TcpStream::connect(server.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let mut raw = Self(stream);
        let options = b"\0\x03\0\0user\0poneglyph\0\0";
        let len = (options.len() as u32 + 4).to_be_bytes();
        raw.0.write_all(&[&len[..], options].concat()).unwrap();
        raw.until("Z");
        raw
    }

    /// The kinds of the messages up to one of these, with what matters in them.
    fn until(&mut self, last: &str) -> String {
        let mut all = Vec::new();
        loop {
            let mut head = [0; 5];
            self.0.read_exact(&mut head).unwrap();
            let len = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize - 4;
            let mut body = vec![0; len];
            self.0.read_exact(&mut body).unwrap();
            let kind = char::from(head[0]);
            let fields = body.split(|b| *b == 0);
            let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
            match kind {
                'S' | 'K' | 'R' | 'N' => continue,
                'E' => {
                    let mut codes = fields.filter(|field| field.first() == Some(&b'C'));
                    all.push(format!("E{}", text(&codes.next().unwrap()[1..])));
                }
                'C' | 'Z' | 'd' => {
                    all.push(format!("{kind}{}", text(&body).trim_end_matches('\0')))
                }
                // The number of columns, a length, and the value.
                'D' => all.push(format!("D{}", text(&body[6..]))),
                kind => all.push(kind.into()),
            }
            if last.contains(kind) {
                return all.join(" ");
            }
        }
    }

    /// Sends all of this at once, and returns the answers until the query after it.
    fn talk(&mut self, messages: &[Vec<u8>]) -> String {
        self.0.write_all(&messages.concat()).unwrap();
        self.0.write_all(&query("SELECT 'end'")).unwrap();
        let mut all = String::new();
        loop {
            all += &self.until("Z");
            all.push(' ');
            if let Some(found) = all.strip_suffix("T Dend CSELECT 1 ZI ") {
                return found.trim().into();
            }
        }
    }
}

/// What a client gets for whole conversations. Postgres 16 answers the same, but the columns of a query
/// come before its error there.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_is_part_of_a_script() {
    let server = Server::start(2);
    // This waits for answers without telling the runtime.
    tokio::task::block_in_place(|| {
        let mut raw = Raw::connect(&server);
        let mut check = |messages: &[Vec<u8>], expected: &str| {
            assert_eq!(raw.talk(messages), expected);
        };
        check(
            &[query("CREATE TABLE s (a int PRIMARY KEY)")],
            "CCREATE TABLE ZI",
        );
        let count = || query("SELECT count(*) FROM s");
        check(
            &[
                query("COPY s FROM STDIN; SELECT count(*) FROM s"),
                data("1\n2\n"),
                done(),
            ],
            "G CCOPY 2 T D2 CSELECT 1 ZI",
        );
        check(
            &[
                query(
                    "COPY s FROM STDIN;\nSELECT count(*) FROM s;\nCOPY s FROM STDIN; INSERT INTO s VALUES (99)",
                ),
                data("3\n"),
                done(),
                data("4\n5"),
                done(),
            ],
            "G CCOPY 1 T D3 CSELECT 1 G CCOPY 2 CINSERT 0 1 ZI",
        );
        // An error undoes the whole script, also what comes after the copy.
        check(
            &[
                query("INSERT INTO s VALUES (50); COPY s FROM STDIN; SELECT 1"),
                data("x\n"),
                data("51\n"),
                done(),
                count(),
            ],
            "CINSERT 0 1 G E22P02 ZI T D6 CSELECT 1 ZI",
        );
        check(
            &[
                query("INSERT INTO s VALUES (50); COPY s FROM STDIN; SELECT 1/0"),
                data("51\n"),
                done(),
                count(),
            ],
            "CINSERT 0 1 G CCOPY 1 E22012 ZI T D6 CSELECT 1 ZI",
        );
        check(
            &[
                query("COPY s FROM STDIN; SELECT 1"),
                data("60\n"),
                failed(),
                count(),
            ],
            "G E57014 ZI T D6 CSELECT 1 ZI",
        );
        check(
            &[
                query("BEGIN"),
                query("COPY s FROM STDIN"),
                data("60\n"),
                done(),
                count(),
                query("ROLLBACK"),
            ],
            "CBEGIN ZT G CCOPY 1 ZT T D7 CSELECT 1 ZT CROLLBACK ZI",
        );
        check(
            &[
                query("BEGIN READ ONLY"),
                query("COPY s FROM STDIN"),
                query("ROLLBACK"),
            ],
            "CBEGIN ZT E25006 ZE CROLLBACK ZI",
        );
        // The same with prepared statements. A client can send the end twice.
        let copy = || prepared("COPY s FROM STDIN");
        check(
            &[copy(), sync(), data("61\n"), done(), sync()],
            "1 2 n G CCOPY 1 ZI",
        );
        check(
            &[
                copy(),
                sync(),
                data("x\n"),
                data("63"),
                done(),
                sync(),
                count(),
            ],
            "1 2 n G E22P02 ZI T D7 CSELECT 1 ZI",
        );
        check(
            &[copy(), sync(), data("64\n"), failed(), sync(), count()],
            "1 2 n G E57014 ZI T D7 CSELECT 1 ZI",
        );
        check(
            &[prepared("COPY (SELECT 1) TO STDOUT"), sync()],
            "1 2 n H d1\n c CCOPY 1 ZI",
        );
        // What comes without a copy is ignored.
        check(
            &[data("1\n"), done(), failed(), query("SELECT 1")],
            "T D1 CSELECT 1 ZI",
        );
    });
}
