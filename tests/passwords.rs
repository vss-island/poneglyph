//! Users, their passwords, and who can connect.

mod common;

use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::time::Duration;

use common::Server;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Error, NoTls};

async fn sign_in(server: &Server, user: &str, password: &str) -> Result<Client, Error> {
    let mut config = tokio_postgres::Config::new();
    config.host("127.0.0.1").port(server.address.port());
    config.user(user).password(password);
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

/// The code and the message of the refusal.
async fn refusal(server: &Server, user: &str, password: &str) -> (String, String) {
    let error = match sign_in(server, user, password).await {
        Ok(_) => panic!("{user} got in with {password:?}"),
        Err(e) => e,
    };
    let error = error.as_db_error().unwrap_or_else(|| panic!("{error:?}"));
    (error.code().code().into(), error.message().into())
}

async fn run(client: &Client, sql: &str) -> Result<(), String> {
    let result = client.batch_execute(sql).await;
    result.map_err(|e| e.code().map_or(e.to_string(), |code| code.code().into()))
}

async fn user_of(client: &Client) -> String {
    let row = client.query_one("SELECT current_user", &[]).await;
    row.unwrap().get(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_password_closes_the_door() {
    let server = Server::start(2);
    let first = server.connect().await;
    assert_eq!(user_of(&first).await, "poneglyph");
    // Without a password, everything stays open.
    run(&first, "CREATE USER ann SUPERUSER").await.unwrap();
    assert_eq!(
        user_of(&sign_in(&server, "ann", "x").await.unwrap()).await,
        "ann"
    );
    assert_eq!(
        user_of(&sign_in(&server, "bob", "x").await.unwrap()).await,
        "poneglyph"
    );

    run(
        &first,
        "CREATE USER bob WITH SUPERUSER ENCRYPTED PASSWORD 'pässword'",
    )
    .await
    .unwrap();
    let bob = sign_in(&server, "bob", "pässword").await.unwrap();
    assert_eq!(user_of(&bob).await, "bob");
    // Nobody can see whether there is such a user.
    for user in ["bob", "ann", "poneglyph", "nobody", "\u{1}"] {
        for password in ["password", "x", " pässword"] {
            let message = format!("password authentication failed for user \"{user}\"");
            let expected = ("28P01".to_string(), message);
            assert_eq!(refusal(&server, user, password).await, expected);
        }
    }
    // Whoever is in stays in.
    assert_eq!(user_of(&first).await, "poneglyph");

    run(
        &bob,
        "ALTER USER ann PASSWORD 'a'; ALTER ROLE bob LOGIN PASSWORD 'b'",
    )
    .await
    .unwrap();
    let ann = sign_in(&server, "ann", "a").await.unwrap();
    sign_in(&server, "bob", "b").await.unwrap();
    refusal(&server, "bob", "pässword").await;

    run(&ann, "ALTER USER bob RENAME TO carl").await.unwrap();
    refusal(&server, "bob", "b").await;
    sign_in(&server, "carl", "b").await.unwrap();
    run(&ann, "ALTER USER carl PASSWORD NULL").await.unwrap();
    refusal(&server, "carl", "b").await;
    run(&ann, "DROP USER carl").await.unwrap();

    // The door never opens again by itself.
    for (sql, code) in [
        ("ALTER USER ann PASSWORD NULL", "55000"),
        ("DROP USER ann", "55006"),
        ("ALTER USER ann RENAME TO eve", "0A000"),
        ("DROP USER poneglyph", "2BP01"),
        ("ALTER USER poneglyph RENAME TO eve", "2BP01"),
        ("ALTER USER ann PASSWORD ''", "22023"),
        (
            "ALTER USER ann PASSWORD 'md5a3556571e93b0d20722ba62be61e8c2d'",
            "0A000",
        ),
        ("ALTER USER ann PASSWORD 'x' PASSWORD 'y'", "42601"),
        ("ALTER USER ann PASSWORD 5", "42601"),
    ] {
        assert_eq!(run(&ann, sql).await, Err(code.into()), "{sql}");
    }
    assert_eq!(run(&first, "DROP USER ann").await, Err("55000".into()));
    run(&first, "ALTER USER poneglyph PASSWORD 'p'; DROP USER ann")
        .await
        .unwrap();
    refusal(&server, "ann", "a").await;
    sign_in(&server, "poneglyph", "p").await.unwrap();
}

/// Whoever knows the password of a user doesn't get in as the next one with the same name, however slowly it answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_user_with_the_same_name_is_another_one() {
    let server = Server::start(1);
    let first = server.connect().await;
    let sql = "CREATE USER boss SUPERUSER PASSWORD 'b'; CREATE USER ann PASSWORD 'a'";
    run(&first, sql).await.unwrap();
    let between = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = between.local_addr().unwrap().port();
    let address = server.address;
    tokio::spawn(async move {
        let (client, _) = between.accept().await.unwrap();
        let far = tokio::net::TcpStream::connect(address).await.unwrap();
        let ((mut from_client, mut to_client), (mut from_far, mut to_far)) =
            (client.into_split(), far.into_split());
        tokio::spawn(async move { tokio::io::copy(&mut from_far, &mut to_client).await });
        let (mut answers, mut part) = (0, [0; 4096]);
        while let Ok(len @ 1..) = from_client.read(&mut part).await {
            answers += usize::from(part[0] == b'p');
            if answers == 2 {
                let sql = "DROP USER ann; CREATE USER ann SUPERUSER PASSWORD 'other'";
                run(&first, sql).await.unwrap();
            }
            to_far.write_all(&part[..len]).await.unwrap();
        }
    });
    let mut config = tokio_postgres::Config::new();
    config.host("127.0.0.1").port(port).user("ann");
    let result = config.password("a").connect(NoTls).await;
    let error = result.err().expect("this user is gone");
    assert_eq!(error.code().unwrap().code(), "28000", "{error:?}");
    assert!(sign_in(&server, "ann", "other").await.is_ok());
}

/// What `\password` of psql sends.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_can_send_what_it_has_made_of_the_password() {
    let server = Server::start(1);
    let client = server.connect().await;
    // Postgres 16 has made this of `a passwörd`.
    let verifier = "SCRAM-SHA-256$4096:WvT5xKalr11YzNbyloN8XQ==$\
                    M5SLbON1gEL+JPmR+S+tEnebatZum0sNRIv/WVLGhWk=:\
                    j4md1sR3ekf60kBkN/kXs9bYuaL6Uc6jwKYseb1F9Yo=";
    run(
        &client,
        &format!("CREATE USER ann SUPERUSER PASSWORD '{verifier}'"),
    )
    .await
    .unwrap();
    sign_in(&server, "ann", "a passwörd").await.unwrap();
    refusal(&server, "ann", verifier).await;
    // Anything else that starts like this is a password itself.
    let short = "SCRAM-SHA-256$4096:WvT5xKalr11YzNbyloN8XQ==$M5SL:j4md";
    run(
        &client,
        &format!("CREATE USER bob SUPERUSER PASSWORD '{short}'"),
    )
    .await
    .unwrap();
    sign_in(&server, "bob", short).await.unwrap();
}

fn holds(dir: &Path, needle: &[u8]) -> bool {
    std::fs::read_dir(dir).unwrap().any(|entry| {
        let path = entry.unwrap().path();
        if path.is_dir() {
            return holds(&path, needle);
        }
        let bytes = std::fs::read(path).unwrap();
        bytes.windows(needle.len()).any(|part| part == needle)
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn passwords_outlast_a_restart_and_a_backup_and_are_not_in_the_files() {
    let server = Server::start(2);
    let client = server.connect().await;
    run(&client, "CREATE USER ann SUPERUSER PASSWORD 'open sesame'")
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let backup = dir.path().join("backup");
    run(&client, &format!("BACKUP TO '{}'", backup.display()))
        .await
        .unwrap();
    assert!(holds(&backup, b"user ann"));
    assert!(!holds(&backup, b"sesame"));

    let server = server.restarted();
    refusal(&server, "poneglyph", "").await;
    refusal(&server, "ann", "sesame").await;
    let ann = sign_in(&server, "ann", "open sesame").await.unwrap();
    run(&ann, "CREATE TABLE t (a int PRIMARY KEY)")
        .await
        .unwrap();

    let path = dir.path().join("restored");
    poneglyph::Backup::open(&backup)
        .unwrap()
        .restore(&path)
        .unwrap();
    assert!(poneglyph::Database::open(&path).unwrap().has_passwords());
}

#[tokio::test(flavor = "multi_thread")]
async fn users_are_part_of_transactions() {
    let server = Server::start(2);
    let client = server.connect().await;
    run(
        &client,
        "BEGIN; CREATE USER ann SUPERUSER PASSWORD 'a'; ROLLBACK",
    )
    .await
    .unwrap();
    server.connect().await;
    run(
        &client,
        "BEGIN;
         CREATE TABLE t (a int PRIMARY KEY, by text DEFAULT current_user);
         CREATE USER ann SUPERUSER PASSWORD 'a';
         INSERT INTO t VALUES (1);
         CREATE USER bob SUPERUSER PASSWORD 'b';
         ALTER USER ann RENAME TO carl;
         ALTER USER carl PASSWORD 'c';
         DROP USER bob;
         INSERT INTO t VALUES (2)",
    )
    .await
    .unwrap();
    // Not before the COMMIT.
    server.connect().await;
    let rows = "SELECT string_agg(rolname, ' ' ORDER BY rolname) FROM pg_roles WHERE rolcanlogin";
    let row = client.query_one(rows, &[]).await.unwrap();
    assert_eq!(row.get::<_, String>(0), "carl poneglyph");
    run(&client, "COMMIT").await.unwrap();
    refusal(&server, "ann", "a").await;
    refusal(&server, "bob", "b").await;
    let carl = sign_in(&server, "carl", "c").await.unwrap();
    run(&carl, "INSERT INTO t VALUES (3)").await.unwrap();
    let row = carl
        .query_one("SELECT string_agg(by, ' ' ORDER BY a) FROM t", &[])
        .await;
    assert_eq!(row.unwrap().get::<_, String>(0), "poneglyph poneglyph carl");

    // Both want to make the same one.
    let sql = "BEGIN; CREATE USER eve";
    run(&carl, sql).await.unwrap();
    run(&client, sql).await.unwrap();
    run(&carl, "COMMIT").await.unwrap();
    assert_eq!(run(&client, "COMMIT").await, Err("42710".into()));
}

#[tokio::test(flavor = "multi_thread")]
async fn two_clients_cannot_drop_the_last_two_passwords() {
    let server = Server::start(3);
    let (one, two) = (server.connect().await, server.connect().await);
    let make = "CREATE USER a PASSWORD 'a'; CREATE USER b PASSWORD 'b'";
    run(&one, make).await.unwrap();
    for round in 0..40 {
        let (first, second) = match round % 2 {
            0 => ("DROP USER a", "DROP USER b"),
            _ => ("ALTER USER a PASSWORD NULL", "ALTER USER b PASSWORD NULL"),
        };
        let results = tokio::join!(run(&one, first), run(&two, second));
        let refused = Err("55000".to_string());
        assert!(
            results == (Ok(()), refused.clone()) || results == (refused, Ok(())),
            "{results:?}"
        );
        assert!(server.database.has_passwords());
        run(&one, "ALTER USER poneglyph PASSWORD 'p'")
            .await
            .unwrap();
        run(&one, &format!("DROP USER IF EXISTS a, b; {make}"))
            .await
            .unwrap();
        run(&one, "ALTER USER poneglyph PASSWORD NULL")
            .await
            .unwrap();
    }
}

fn message(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut message = vec![kind];
    message.extend((body.len() as u32 + 4).to_be_bytes());
    message.extend(body);
    message
}

/// Everything that the server sends until it hangs up, as the kinds of the messages and their text.
fn answer(server: &Server, messages: &[Vec<u8>]) -> (String, String) {
    let mut stream = TcpStream::connect(server.address).unwrap();
    let timeout = Some(Duration::from_secs(20));
    stream.set_read_timeout(timeout).unwrap();
    stream
        .write_all(b"\0\0\0\x12\0\x03\0\0user\0ann\0\0")
        .unwrap();
    for message in messages {
        // It can have hung up already.
        let _ = stream.write_all(message);
    }
    let mut bytes = Vec::new();
    if let Err(e) = stream.read_to_end(&mut bytes) {
        assert_eq!(e.kind(), ErrorKind::ConnectionReset);
    }
    let mut kinds = String::new();
    let mut rest = &bytes[..];
    while let [kind, a, b, c, d, more @ ..] = rest {
        kinds.push((*kind).into());
        let len = u32::from_be_bytes([*a, *b, *c, *d]) as usize - 4;
        rest = &more[len.min(more.len())..];
    }
    (kinds, String::from_utf8_lossy(&bytes).into())
}

#[test]
fn nothing_works_before_signing_in() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = Server::start(1);
    runtime.block_on(async {
        let client = server.connect().await;
        let sql = "CREATE TABLE t (a int PRIMARY KEY); CREATE USER ann SUPERUSER PASSWORD 'a'";
        run(&client, sql).await.unwrap();
    });
    let query = message(b'Q', b"INSERT INTO t VALUES (1)\0");
    let parse = message(b'P', b"\0INSERT INTO t VALUES (2)\0\0\0");
    let bind = message(b'B', b"\0\0\0\0\0\0\0\0");
    let execute = message(b'E', b"\0\0\0\0\0");
    let sync = message(b'S', b"");
    let first = |method: &str, data: &str| {
        let len = (data.len() as u32).to_be_bytes();
        message(
            b'p',
            &[method.as_bytes(), b"\0", &len, data.as_bytes()].concat(),
        )
    };
    let good = first("SCRAM-SHA-256", "n,,n=,r=abcdefgh");
    for messages in [
        vec![query.clone(), sync.clone()],
        vec![parse.clone(), bind.clone(), execute.clone(), sync.clone()],
        vec![message(b'p', b"a\0"), query.clone()],
        vec![message(b'p', b""), query.clone()],
        vec![
            first(
                "SCRAM-SHA-256-PLUS",
                "p=tls-server-end-point,,n=,r=abcdefgh",
            ),
            query.clone(),
        ],
        vec![
            first("SCRAM-SHA-256", "p=tls-server-end-point,,n=,r=abcdefgh"),
            query.clone(),
        ],
        vec![first("SCRAM-SHA-256", ""), query.clone()],
        vec![first("OAUTHBEARER", "n,,"), query.clone()],
        vec![good.clone(), query.clone()],
        vec![good.clone(), good.clone(), query.clone()],
        vec![
            good.clone(),
            message(b'p', b"c=biws,r=abcdefgh,p=AAAA"),
            query.clone(),
        ],
        vec![good.clone(), message(b'p', b""), query.clone()],
        vec![
            good.clone(),
            message(b'p', &[255; 40]),
            parse,
            bind,
            execute,
            sync,
        ],
    ] {
        let (kinds, text) = answer(&server, &messages);
        // Neither `AuthenticationOk` nor that it is ready.
        assert!(
            text.contains("FATAL") && kinds.contains('E'),
            "{kinds} {text}"
        );
        assert!(!kinds.contains(['K', 'S', 'C', '1', '2']), "{kinds} {text}");
    }
    runtime.block_on(async {
        let ann = sign_in(&server, "ann", "a").await.unwrap();
        let row = ann.query_one("SELECT count(*) FROM t", &[]).await.unwrap();
        assert_eq!(row.get::<_, i64>(0), 0);
        let error = ann.batch_execute("CREATE USER ann").await.unwrap_err();
        assert_eq!(error.code(), Some(&SqlState::DUPLICATE_OBJECT));
    });
}

/// Somebody without a password can't fill the server's memory.
#[test]
fn a_long_message_before_signing_in_ends_the_connection() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = Server::start(1);
    let long = message(b'Q', &[vec![b' '; 100 << 10], vec![0]].concat());
    // Without passwords, a client is in at once and can send anything.
    let (kinds, _) = answer(&server, &[long.clone(), message(b'X', b"")]);
    assert!(kinds.contains('I') && !kinds.contains('E'), "{kinds}");

    runtime.block_on(async {
        let client = server.connect().await;
        run(&client, "CREATE USER ann SUPERUSER PASSWORD 'a'")
            .await
            .unwrap();
    });
    // It says how long the message is, but nobody waits for the rest.
    let mut start = vec![b'Q'];
    start.extend((900_u32 << 20).to_be_bytes());
    start.extend(vec![b' '; 100 << 10]);
    for message in [start, long] {
        let (kinds, _) = answer(&server, &[message]);
        assert!(!kinds.contains(['I', 'K', '1']), "{kinds}");
    }
    runtime.block_on(async {
        let ann = sign_in(&server, "ann", "a").await.unwrap();
        // Once somebody is in, statements can be long.
        let sql = format!("SELECT '{}'", "x".repeat(100 << 10));
        run(&ann, &sql).await.unwrap();
    });
}

/// The salt that the server gives to a client who says that it is `ann`.
fn salt(server: &Server) -> String {
    let data = b"SCRAM-SHA-256\0\0\0\0\x12n,,n=,r=abcdefghij";
    let (_, text) = answer(server, &[message(b'p', data), message(b'S', b"")]);
    let (_, salt) = text.split_once(",s=").expect("it asks for a password");
    salt.split_once(',').unwrap().0.into()
}

#[test]
fn the_salt_does_not_tell_whether_there_is_such_a_user() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = Server::start(1);
    let sql = |server: &Server, sql: &str| {
        runtime.block_on(async {
            let client = sign_in(server, "bob", "b").await.unwrap();
            run(&client, sql).await.unwrap();
        });
    };
    sql(&server, "CREATE USER bob SUPERUSER PASSWORD 'b'");
    let unknown = salt(&server);
    assert_eq!(salt(&server), unknown);
    // That of a real user would stay the same too.
    let server = server.restarted();
    assert_eq!(salt(&server), unknown);
    sql(&server, "CREATE USER ann");
    assert_eq!(salt(&server), unknown);
    sql(&server, "ALTER USER ann PASSWORD 'a'");
    let known = salt(&server);
    assert!(known != unknown && known.len() == unknown.len());
    assert_eq!(salt(&server.restarted()), known);
}

/// Each statement must not take longer because of those after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_script_can_make_users() {
    let server = Server::start(1);
    let client = server.connect().await;
    let mut sql = "CREATE USER ann ENCRYPTED PASSWORD 'a'; CREATE USER bob;".to_string();
    // The first of these ends the script, but all are parsed before that.
    sql += &"CREATE USER bob ENCRYPTED PASSWORD 'b';".repeat(20_000);
    let start = std::time::Instant::now();
    assert_eq!(run(&client, &sql).await, Err("42710".into()));
    assert!(start.elapsed() < Duration::from_secs(20));
    sign_in(&server, "ann", "a").await.unwrap();
}
