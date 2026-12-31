//! Broken SQL and broken messages. The server has to answer with an error or hang up, and go on.

mod common;

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::sync::Once;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::slt::scripts;
use common::{OnPanic, Protocol, Rng, Server, ask, extended, for_seeds, simple, state};

/// Panics of the server's threads would only close a connection, so they are counted here.
static PANICS: AtomicUsize = AtomicUsize::new(0);

fn count_panics() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let usual = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            PANICS.fetch_add(1, Ordering::SeqCst);
            usual(info);
        }));
    });
}

fn check_no_panics() {
    assert_eq!(PANICS.load(Ordering::SeqCst), 0, "a thread panicked");
}

/// The SQL of all scripts, without what they expect.
fn corpus() -> Vec<String> {
    let mut statements = Vec::new();
    for dir in ["", "poneglyph", "generated"] {
        for script in scripts(dir) {
            let text = std::fs::read_to_string(script).unwrap();
            let blocks = text.split("\n\n").map(|b| {
                let lines = b.lines().skip_while(|l| l.starts_with('#')).skip(1);
                lines.take_while(|l| *l != "----").collect::<Vec<_>>()
            });
            statements.extend(blocks.map(|b| b.join("\n")).filter(|s| !s.is_empty()));
        }
    }
    assert!(statements.len() > 5_000);
    statements
}

/// Words, numbers, strings, spaces and single signs.
fn tokens(sql: &str) -> Vec<String> {
    let mut tokens: Vec<String> = Vec::new();
    let mut last = None;
    for c in sql.chars() {
        let kind = if c.is_alphanumeric() || c == '_' {
            0
        } else {
            1
        };
        match tokens.last_mut() {
            Some(token) if kind == 0 && last == Some(0) => token.push(c),
            _ => tokens.push(c.into()),
        }
        last = Some(kind);
    }
    tokens
}

const ODD: &[&str] = &[
    "NULL",
    "(",
    ")",
    "((",
    "'",
    "\"",
    ",",
    ";",
    "-",
    "--",
    "/*",
    "*/",
    "$1",
    "$0",
    "$99999",
    "::",
    "[",
    "]",
    "{",
    "}",
    ".",
    "..",
    "*",
    "%",
    "\\",
    "E'\\",
    "$$",
    "0x",
    "1e999999999",
    "9223372036854775808",
    "SELECT",
    "FROM",
    "WHERE",
    "GROUP BY",
    "CASE",
    "END",
    "NOT",
    "ALL",
    "INTERVAL",
    "ARRAY[1]",
    "\u{0}",
    "\u{feff}",
    "☃",
    "é",
    "integer",
    "numeric(1000, 1000)",
];

fn mutate(rng: &mut Rng, sql: &str, other: &str) -> String {
    let mut parts = tokens(sql);
    for _ in 0..1 + rng.below(3) {
        let at = rng.below(parts.len().max(1)).min(parts.len());
        match rng.below(7) {
            0 if at < parts.len() => drop(parts.remove(at)),
            1 if at < parts.len() => parts.insert(at, parts[at].clone()),
            2 if at < parts.len() => {
                let with = rng.below(parts.len());
                parts.swap(at, with);
            }
            3 => parts.truncate(at),
            4 => {
                // The end of another statement
                let mut other = tokens(other);
                parts.truncate(at);
                parts.extend(other.split_off(rng.below(other.len())));
            }
            5 if at < parts.len() => parts[at] = rng.pick(ODD).into(),
            _ => parts.insert(at, format!(" {} ", rng.pick(ODD))),
        }
    }
    parts.concat()
}

#[tokio::test]
async fn broken_sql_gets_an_ordinary_error() {
    count_panics();
    let corpus = corpus();
    let server = Server::start(2);
    let mut client = server.connect().await;
    let (mut fine, mut wrong) = (0, 0);
    let first = common::first_seed();
    for seed in first..first + 10_000 * common::scale() {
        let mut rng = Rng(seed);
        let (sql, other) = (rng.pick(&corpus), rng.pick(&corpus));
        let sql = mutate(&mut rng, &sql, &other);
        let _note = OnPanic(format!("seed {seed}: {sql:?}"));
        // The driver itself refuses a zero byte.
        if sql.contains('\0') {
            continue;
        }
        // A changed number can let pg_sleep wait for hours, so there is a time limit. A text of several statements could
        // take it away and then sleep.
        let has = |part| sql.to_lowercase().contains(part);
        let sleeps = has("pg_sleep");
        let changes_limit = has("set") && has("timeout") || has("reset") || has("discard");
        if sleeps && changes_limit {
            continue;
        }
        // Set each time, because a statement can change it. This only fails in a failed transaction, where the
        // statement doesn't run either.
        let _ = ask(&client, "SET statement_timeout = '5s'", Protocol::Simple).await;
        let protocol = if rng.one_in(2) {
            Protocol::Simple
        } else {
            Protocol::Extended
        };
        if protocol == Protocol::Extended
            && client
                .prepare(&sql)
                .await
                .is_ok_and(|s| !s.params().is_empty())
        {
            continue; // There are no values for its parameters.
        }
        let result = match protocol {
            Protocol::Simple => simple(&client, &sql).await,
            Protocol::Extended => extended(&client, &sql, &[]).await,
        };
        match result {
            Ok(_) => fine += 1,
            // The driver can't take the rows of a COPY this way, and has lost its place after that.
            Err(e) if e.code().is_none() && has("copy") && !client.is_closed() => {
                fine += 1;
                client = server.connect().await;
            }
            Err(e) => {
                let code = state(&e);
                // Postgres has this code for a wrong first argument of acldefault, too.
                let is_internal = code.starts_with("XX") && !has("acldefault");
                assert!(!is_internal, "an internal error: {code}");
                // Long series can make millions of rows, and WITH RECURSIVE can go on for ever. Any other statement that
                // takes this long is a mistake of Poneglyph.
                let is_long = has("generate_series") || has("recursive");
                let may_stop = sleeps || changes_limit || is_long;
                assert!(code != "57014" || may_stop, "it took too long");
                wrong += 1;
            }
        }
        check_no_panics();
        // Some of these start a transaction.
        if rng.one_in(50) {
            client = server.connect().await;
        }
    }
    println!("{fine} statements were fine, {wrong} were not");
    assert!(fine > 500 && wrong > 500);
    let answer = ask(&server.connect().await, "SELECT 1", Protocol::Simple).await;
    assert_eq!(answer.unwrap(), [["1"]]);
}

fn message(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut message = vec![kind];
    message.extend((body.len() as u32 + 4).to_be_bytes());
    message.extend(body);
    message
}

/// One message as a driver could send it.
fn valid_message(rng: &mut Rng) -> Vec<u8> {
    let name = rng.pick(&["", "a", "b"]);
    let sql = rng.pick(&[
        "SELECT 1",
        "SELECT CAST($1 AS integer) + 1",
        "SELECT CAST($1 AS numeric), CAST($2 AS text), CAST($3 AS uuid), CAST($4 AS timestamptz)",
        "SELECT * FROM t",
        "INSERT INTO t VALUES ($1, 'x')",
        "BEGIN",
        "COMMIT",
        "",
    ]);
    match rng.below(9) {
        0 => message(b'Q', format!("{sql}\0").as_bytes()),
        1 | 2 => {
            let types: &[u8] =
                rng.pick(&[&[0, 0][..], &[0, 1, 0, 0, 0, 23], &[0, 1, 0, 0, 255, 255]]);
            message(
                b'P',
                &[format!("{name}\0{sql}\0").as_bytes(), types].concat(),
            )
        }
        3 | 4 => {
            let mut body = format!("{name}\0{name}\0").into_bytes();
            body.extend([0, 1, 0, rng.below(2) as u8]); // One format for all parameters
            let count = rng.below(5) as u8;
            body.extend([0, count]);
            for _ in 0..count {
                let value: &[u8] = rng.pick(&[
                    &[0, 0, 0, 5][..],
                    b"12",
                    b"",
                    &[0, 1, 0, 0, 0, 0, 0, 0, 0, 7],
                    &[255; 16],
                    &[0x7f; 8],
                ]);
                if rng.one_in(6) {
                    body.extend((-1_i32).to_be_bytes());
                } else {
                    body.extend((value.len() as u32).to_be_bytes());
                    body.extend(value);
                }
            }
            body.extend([0, 1, 0, rng.below(2) as u8]);
            message(b'B', &body)
        }
        5 => {
            let mut body = format!("{name}\0").into_bytes();
            body.extend((rng.below(3) as u32).to_be_bytes());
            message(b'E', &body)
        }
        6 => {
            let kind = rng.pick(&["S", "P"]);
            let letter = rng.pick(b"DC");
            message(letter, format!("{kind}{name}\0").as_bytes())
        }
        7 => message(rng.pick(b"SHXcfdp"), b""),
        _ => message(b'S', b""),
    }
}

/// Returns all that the server has answered.
fn send_garbage(address: SocketAddr, rng: &mut Rng) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    // The length, version 3.0 and the settings
    let start = *b"\0\0\0\x13\0\x03\0\0user\0test\0\0";
    let mut bytes = Vec::new();
    for _ in 0..rng.below(12) {
        bytes.extend(valid_message(rng));
    }
    // Sometimes the start is broken too. Before it, the server doesn't know who is there.
    if rng.one_in(5) {
        bytes.splice(0..0, start);
    } else {
        stream.write_all(&start).unwrap();
    }
    for _ in 0..rng.below(4) {
        if bytes.is_empty() {
            break;
        }
        let at = rng.below(bytes.len());
        match rng.below(5) {
            0 => bytes[at] = rng.next() as u8,
            1 => bytes[at] ^= 1 << rng.below(8),
            2 => drop(bytes.remove(at)),
            3 => bytes.insert(at, rng.next() as u8),
            _ => bytes.truncate(at),
        }
    }
    // The server may hang up at any time.
    let _ = stream.write_all(&bytes);
    let _ = stream.shutdown(Shutdown::Write);
    let mut answer = Vec::new();
    if let Err(e) = stream.read_to_end(&mut answer) {
        let timed_out = matches!(
            e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        );
        assert!(
            !timed_out,
            "the server neither answers nor hangs up: {bytes:?}"
        );
    }
    answer
}

/// The same messages, but to a server that asks for a password first.
#[test]
fn broken_messages_let_nobody_in() {
    count_panics();
    let server = Server::start(2);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let client = runtime.block_on(server.connect());
    let run = |sql: &str| runtime.block_on(ask(&client, sql, Protocol::Simple));
    run("CREATE TABLE t (a integer PRIMARY KEY, b text)").unwrap();
    run("CREATE USER test PASSWORD 'a long random text'").unwrap();
    for_seeds(1_000, |seed| {
        let answer = send_garbage(server.address, &mut Rng(seed));
        check_no_panics();
        let has = |message: &[u8]| answer.windows(message.len()).any(|part| part == message);
        // `AuthenticationOk`. The library says that it is ready after every error, also before it hangs up.
        let is_in = has(b"R\0\0\0\x08\0\0\0\0");
        assert!(!is_in, "{answer:?}");
    });
    assert_eq!(run("SELECT count(*) FROM t").unwrap(), [["0"]]);
}

#[test]
fn broken_messages_only_end_their_own_connection() {
    count_panics();
    let server = Server::start(2);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let client = runtime.block_on(server.connect());
    let run = |sql: &str| runtime.block_on(ask(&client, sql, Protocol::Extended));
    run("CREATE TABLE t (a integer PRIMARY KEY, b text)").unwrap();
    for_seeds(1_500, |seed| {
        send_garbage(server.address, &mut Rng(seed));
        check_no_panics();
        if seed % 100 == 0 {
            assert_eq!(run("SELECT 1").unwrap(), [["1"]]);
        }
    });
    run("SELECT count(*) FROM t").unwrap();
}

/// Reads messages until one of this kind, and returns the kinds of all of them.
fn read_until(stream: &mut TcpStream, last: u8) -> String {
    let mut kinds = String::new();
    loop {
        let mut header = [0; 5];
        stream.read_exact(&mut header).unwrap();
        let len = u32::from_be_bytes(header[1..].try_into().unwrap());
        stream.read_exact(&mut vec![0; len as usize - 4]).unwrap();
        kinds.push(header[0].into());
        if header[0] == last {
            return kinds;
        }
    }
}

/// Answers may wait for the end of the statement, but not if the client asks for them before.
#[test]
fn flush_brings_the_answers_so_far() {
    let server = Server::start(2);
    let mut stream = TcpStream::connect(server.address).unwrap();
    let timeout = Some(Duration::from_secs(20));
    stream.set_read_timeout(timeout).unwrap();
    let mut startup = 196_608_u32.to_be_bytes().to_vec();
    startup.extend(b"user\0u\0\0");
    let len = startup.len() as u32 + 4;
    stream.write_all(&len.to_be_bytes()).unwrap();
    stream.write_all(&startup).unwrap();
    read_until(&mut stream, b'Z');

    let parse = |sql: &str| message(b'P', format!("\0{sql}\0\0\0").as_bytes());
    let bind = message(b'B', &[0; 8]);
    let bind_a_value = message(b'B', b"\0\0\0\0\0\x01\0\0\0\x011\0\0");
    let execute = message(b'E', &[0; 5]);
    let (flush, sync) = (message(b'H', b""), message(b'S', b""));
    let mut send = |messages: &[&[u8]], last| {
        stream.write_all(&messages.concat()).unwrap();
        read_until(&mut stream, last)
    };
    assert_eq!(send(&[&parse("SELECT 1"), &flush], b'1'), "1");
    assert_eq!(send(&[&bind, &flush], b'2'), "2");
    assert_eq!(send(&[&execute, &sync], b'Z'), "DCZ");
    // The same without a statement.
    assert_eq!(send(&[&parse(""), &bind, &execute, &sync], b'Z'), "12IZ");
    assert_eq!(
        send(&[&parse(""), &bind_a_value, &execute, &sync], b'Z'),
        "1EZ"
    );
    assert_eq!(
        send(&[&parse("SELECT 1"), &bind_a_value, &execute, &sync], b'Z'),
        "12EZ"
    );
}
