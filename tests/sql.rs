//! Uses the database like an application would: over a socket, with an ordinary Postgres driver.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use poneglyph::{Database, Uuid};
use tempfile::TempDir;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, Error, GenericClient, NoTls, SimpleQueryMessage};

/// A server in this process. Its threads run until the process ends.
struct Server {
    address: SocketAddr,
    _dir: TempDir,
}

impl Server {
    fn start(shards: u16) -> Self {
        let dir = TempDir::new().unwrap();
        let database = Arc::new(Database::create(dir.path().join("db"), shards).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::thread::spawn(move || poneglyph::serve(database, listener));
        Self { address, _dir: dir }
    }

    async fn connect(&self) -> Client {
        connect(self.address).await
    }
}

async fn connect(address: SocketAddr) -> Client {
    let config = format!("host=127.0.0.1 port={} user=test", address.port());
    let (client, connection) = tokio_postgres::connect(&config, NoTls).await.unwrap();
    tokio::spawn(connection);
    client
}

/// Runs SQL and writes the rows as text, with `|` between columns and a space between rows.
async fn text(client: &Client, sql: &str) -> Result<String, Error> {
    let messages = client.simple_query(sql).await?;
    let rows = messages.iter().filter_map(|m| match m {
        SimpleQueryMessage::Row(row) => {
            let columns = (0..row.len()).map(|i| row.get(i).unwrap_or("null"));
            Some(columns.collect::<Vec<_>>().join("|"))
        }
        _ => None,
    });
    Ok(rows.collect::<Vec<_>>().join(" "))
}

/// The error code and message of a statement that must fail.
async fn failure(client: &Client, sql: &str) -> (String, String) {
    let error = match client.simple_query(sql).await {
        Ok(_) => panic!("{sql} should have failed"),
        Err(e) => e,
    };
    let error = error.as_db_error().unwrap();
    (error.code().code().into(), error.message().into())
}

/// Every transfer has an entry in each of its two accounts, whose balance is the sum of its entries.
const LEDGER: &str = "
    CREATE TABLE transfers (id uuid PRIMARY KEY, debit uuid, credit uuid, amount bigint);
    CREATE TABLE entries (account uuid, id uuid, amount bigint, PRIMARY KEY (account, id))";

/// Makes an id, whose last 16 bits decide the shard of its rows.
fn on_shard(shard: u16) -> Uuid {
    Uuid::from_u128(Uuid::now_v7().as_u128() & !0xffff | u128::from(shard))
}

/// Posts a transfer. This takes several statements.
async fn post(client: &impl GenericClient, [debit, credit]: [&Uuid; 2], amount: i64) -> Uuid {
    let id = Uuid::now_v7();
    let sql = "INSERT INTO transfers VALUES ($1, $2, $3, $4)";
    let params: [&(dyn ToSql + Sync); 4] = [&id, debit, credit, &amount];
    client.execute(sql, &params).await.unwrap();
    let sql = "INSERT INTO entries VALUES ($2, $1, -$4::bigint), ($3, $1, $4)";
    client.execute(sql, &params).await.unwrap();
    id
}

#[tokio::test]
async fn every_type_survives_the_binary_protocol() {
    let server = Server::start(4);
    let client = server.connect().await;
    client
        .batch_execute(
            "CREATE TABLE everything (
                id uuid PRIMARY KEY DEFAULT uuidv7(),
                b boolean, i2 smallint, i4 integer, i8 bigint, n numeric(12, 2), t text,
                v varchar(5) NOT NULL DEFAULT 'none', at timestamptz DEFAULT now()
            )",
        )
        .await
        .unwrap();

    let sql = "INSERT INTO everything (b, i2, i4, i8, n, t, at)
               VALUES ($1, $2, $3, $4, CAST($5 AS text)::numeric, $6, $7) RETURNING id, v";
    let statement = client.prepare(sql).await.unwrap();
    let expected = [
        Type::BOOL,
        Type::INT2,
        Type::INT4,
        Type::INT8,
        Type::TEXT,
        Type::TEXT,
        Type::TIMESTAMPTZ,
    ];
    assert_eq!(statement.params(), expected);
    let at = SystemTime::UNIX_EPOCH + Duration::from_micros(1_700_000_000_123_456);
    let row = client
        .query_one(
            &statement,
            &[&true, &-2_i16, &3_i32, &i64::MIN, &"12.345", &"it's ☃", &at],
        )
        .await
        .unwrap();
    let id: Uuid = row.get(0);
    assert_eq!(id.get_version_num(), 7);
    assert_eq!(row.get::<_, &str>(1), "none");

    let sql = "SELECT b, i2, i4, i8, t, at, CAST(n AS text), n > $2 FROM everything WHERE id = $1";
    let row = client
        .query_one(sql, &[&id, &Decimal("12.34")])
        .await
        .unwrap();
    assert!(row.get::<_, bool>(0));
    assert_eq!(row.get::<_, i16>(1), -2);
    assert_eq!(row.get::<_, i32>(2), 3);
    assert_eq!(row.get::<_, i64>(3), i64::MIN);
    assert_eq!(row.get::<_, &str>(4), "it's ☃");
    assert_eq!(row.get::<_, SystemTime>(5), at);
    assert_eq!(row.get::<_, &str>(6), "12.35");
    assert!(row.get::<_, bool>(7));

    let nulls: [Option<i32>; 1] = [None];
    let sql = "INSERT INTO everything (i4) VALUES ($1) RETURNING i4, t";
    let row = client.query_one(sql, &[&nulls[0]]).await.unwrap();
    assert_eq!(row.get::<_, Option<i32>>(0), None);
    assert_eq!(row.get::<_, Option<&str>>(1), None);
}

/// A numeric parameter in the binary format, for small numbers with two decimal places.
#[derive(Debug)]
struct Decimal(&'static str);

impl tokio_postgres::types::ToSql for Decimal {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let (whole, fraction) = self.0.split_once('.').unwrap();
        // Two groups of four digits: weight 0, positive, two decimal places.
        for n in [
            2,
            0,
            0,
            2,
            whole.parse::<i16>()?,
            fraction.parse::<i16>()? * 100,
        ] {
            out.extend(n.to_be_bytes());
        }
        Ok(tokio_postgres::types::IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }

    tokio_postgres::types::to_sql_checked!();
}

/// Without a type, `$1` would be text here.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_can_choose_the_types_of_parameters() {
    let server = Server::start(1);
    let client = server.connect().await;
    let supported = [
        (Type::BOOL, Type::BOOL),
        (Type::INT2, Type::INT2),
        (Type::INT4, Type::INT4),
        (Type::INT8, Type::INT8),
        (Type::NUMERIC, Type::NUMERIC),
        (Type::TEXT, Type::TEXT),
        (Type::VARCHAR, Type::TEXT),
        (Type::BPCHAR, Type::BPCHAR),
        (Type::NAME, Type::TEXT),
        (Type::UUID, Type::UUID),
        (Type::TIMESTAMPTZ, Type::TIMESTAMPTZ),
        (Type::UNKNOWN, Type::TEXT),
    ];
    for (chosen, result) in supported {
        let statement = client
            .prepare_typed("SELECT $1", std::slice::from_ref(&chosen))
            .await
            .unwrap();
        assert_eq!(statement.columns()[0].type_(), &result, "{chosen}");
    }
    let refused = client.prepare_typed("SELECT $1", &[Type::POINT]).await;
    let error = refused.unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED));
}

#[tokio::test]
async fn a_client_can_declare_an_enum_as_the_type_of_a_parameter() {
    let server = Server::start(1);
    let client = server.connect().await;
    let sql = "CREATE TYPE state AS ENUM ('new', 'done')";
    client.batch_execute(sql).await.unwrap();
    let made = client
        .prepare("SELECT 'new'::state, '{new}'::state[]")
        .await
        .unwrap();
    for column in made.columns() {
        let declared = std::slice::from_ref(column.type_());
        // Nothing else in the statement says what it is.
        let statement = client.prepare_typed("SELECT $1", declared).await.unwrap();
        assert_eq!(statement.columns()[0].type_(), column.type_());
    }
}

#[tokio::test]
async fn a_transaction_moves_money_or_does_nothing() {
    let server = Server::start(4);
    let mut client = server.connect().await;
    let sql = "CREATE TABLE accounts (id uuid PRIMARY KEY, balance bigint NOT NULL)";
    client.batch_execute(sql).await.unwrap();
    let (wallet, bank) = (on_shard(1), on_shard(2));
    let sql = "INSERT INTO accounts VALUES ($1, 0), ($2, 1000)";
    assert_eq!(client.execute(sql, &[&wallet, &bank]).await.unwrap(), 2);
    let add = "UPDATE accounts SET balance = balance + $2 WHERE id = $1";
    let take = "UPDATE accounts SET balance = balance - $2 WHERE id = $1 AND balance >= $2";
    let balances = "SELECT balance FROM accounts ORDER BY balance";

    // The money arrives and leaves in the same transaction.
    let transaction = client.transaction().await.unwrap();
    for (sql, id, amount) in [
        (take, &bank, 100_i64),
        (add, &wallet, 100),
        (take, &wallet, 30),
        (add, &bank, 30),
    ] {
        assert_eq!(transaction.execute(sql, &[id, &amount]).await.unwrap(), 1);
    }
    transaction.commit().await.unwrap();
    assert_eq!(text(&client, balances).await.unwrap(), "70 930");

    // There isn't enough, which the client notices after it has written something.
    let transaction = client.transaction().await.unwrap();
    assert_eq!(
        transaction.execute(add, &[&bank, &71_i64]).await.unwrap(),
        1
    );
    assert_eq!(
        transaction
            .execute(take, &[&wallet, &71_i64])
            .await
            .unwrap(),
        0
    );
    transaction.rollback().await.unwrap();

    // Dropping it rolls it back too.
    let transaction = client.transaction().await.unwrap();
    transaction.execute(add, &[&wallet, &1_i64]).await.unwrap();
    drop(transaction);
    assert_eq!(text(&client, balances).await.unwrap(), "70 930");
}

#[tokio::test]
async fn an_id_is_used_once() {
    let server = Server::start(4);
    let client = server.connect().await;
    client.batch_execute(LEDGER).await.unwrap();
    let (a, b) = (on_shard(1), on_shard(2));
    let id = post(&client, [&a, &b], 5).await;
    let insert = "INSERT INTO transfers VALUES ($1, $2, $3, 6)";
    let again = client.execute(insert, &[&id, &a, &b]).await;
    assert_eq!(again.unwrap_err().code(), Some(&SqlState::UNIQUE_VIOLATION));
    let retry = format!("{insert} ON CONFLICT (id) DO NOTHING");
    assert_eq!(client.execute(&retry, &[&id, &a, &b]).await.unwrap(), 0);
    let sql = "SELECT count(*), sum(amount) FROM transfers";
    assert_eq!(text(&client, sql).await.unwrap(), "1|5");
}

#[tokio::test]
async fn wrong_rows_are_refused() {
    let server = Server::start(3);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (
                   id uuid PRIMARY KEY DEFAULT uuidv7(), n numeric(39, 0) NOT NULL, s varchar(3)
               )";
    client.batch_execute(sql).await.unwrap();
    let max = u128::MAX;
    for (sql, code) in [
        ("INSERT INTO t (s) VALUES ('a')", "23502"),
        ("INSERT INTO t (n) VALUES (NULL)", "23502"),
        ("INSERT INTO t (id, n) VALUES (NULL, 1)", "23502"),
        ("INSERT INTO t (n, s) VALUES (1, 'four')", "22001"),
        (&format!("INSERT INTO t (n) VALUES ({max}0)"), "22003"),
        ("INSERT INTO t (n) VALUES (true)", "42804"),
        ("INSERT INTO t (nope) VALUES (1)", "42703"),
        ("INSERT INTO t (n, n) VALUES (1, 1)", "42701"),
        ("INSERT INTO t (id, n) VALUES (uuidv7(), 1, 2)", "42601"),
        ("INSERT INTO information_schema.tables VALUES (1)", "0A000"),
        // One wrong row of several.
        ("INSERT INTO t (n) VALUES (1), (2), (1 / 0)", "22012"),
    ] {
        assert_eq!(failure(&client, sql).await.0, code, "{sql}");
    }
    let count = text(&client, "SELECT count(*) FROM t").await;
    assert_eq!(count.unwrap(), "0");

    // Large numbers are exact.
    let sql = format!("INSERT INTO t (n) VALUES ({max})");
    client.batch_execute(&sql).await.unwrap();
    let sql = "SELECT sum(n), max(n) - 1 FROM t";
    let expected = format!("{max}|{}", max - 1);
    assert_eq!(text(&client, sql).await.unwrap(), expected);
}

#[tokio::test]
async fn queries_put_the_shards_together() {
    let server = Server::start(5);
    let client = server.connect().await;
    client
        .batch_execute(
            "CREATE TABLE items (kind text, number integer, price numeric, note text,
                                 PRIMARY KEY (kind, number))",
        )
        .await
        .unwrap();
    let rows: Vec<_> = (0..200)
        .map(|n| {
            let kind = ["a", "b", "c"][n % 3];
            let note = if n % 10 == 0 { "'ten'" } else { "NULL" };
            format!("('{kind}', {n}, {n}.5, {note})")
        })
        .collect();
    let sql = format!("INSERT INTO items VALUES {}", rows.join(", "));
    client.simple_query(&sql).await.unwrap();

    for (sql, expected) in [
        (
            "SELECT kind, count(*), sum(price), min(number), max(number), avg(number)
             FROM items GROUP BY kind ORDER BY kind",
            "a|67|6666.5|0|198|99.0000000000000000 \
             b|67|6733.5|1|199|100.0000000000000000 \
             c|66|6600.0|2|197|99.5000000000000000",
        ),
        (
            "SELECT number FROM items ORDER BY number DESC LIMIT 3",
            "199 198 197",
        ),
        (
            "SELECT number FROM items ORDER BY number LIMIT 3 OFFSET 198",
            "198 199",
        ),
        (
            "SELECT kind, number FROM items WHERE kind = 'b' AND number = 7",
            "b|7",
        ),
        (
            "SELECT count(*) FROM items WHERE kind = 'b' AND number = 8",
            "0",
        ),
        (
            "SELECT count(*), count(note), sum(number) FROM items WHERE price > 1000",
            "0|0|null",
        ),
        (
            "SELECT note, count(*) FROM items GROUP BY 1 ORDER BY 1",
            "ten|20 null|180",
        ),
        (
            "SELECT note, number FROM items ORDER BY note DESC, number LIMIT 1",
            "null|1",
        ),
        (
            "SELECT number % 4 AS rest FROM items GROUP BY rest HAVING sum(number) > 4950
             ORDER BY rest",
            "2 3",
        ),
        ("SELECT count(*) FROM (VALUES (1), (2)) x", "2"),
        (
            "SELECT count(*) FROM items WHERE number = ANY (ARRAY[3, 4, 1000])",
            "2",
        ),
        ("SELECT count(*) FROM items TABLESAMPLE SYSTEM (1)", ""),
    ] {
        match text(&client, sql).await {
            Ok(result) => assert_eq!(result, expected, "{sql}"),
            Err(e) => assert_eq!((e.code().unwrap().code(), expected), ("0A000", ""), "{sql}"),
        }
    }
    let all = client
        .simple_query("SELECT * FROM items LIMIT 150")
        .await
        .unwrap();
    let rows = all
        .iter()
        .filter(|m| matches!(m, SimpleQueryMessage::Row(_)));
    assert_eq!(rows.count(), 150);
}

#[tokio::test]
async fn a_failed_transaction_has_to_be_rolled_back() {
    let server = Server::start(2);
    let client = server.connect().await;
    client
        .batch_execute("CREATE TABLE t (a int PRIMARY KEY); CREATE TABLE u (a int PRIMARY KEY)")
        .await
        .unwrap();
    client.batch_execute("BEGIN").await.unwrap();
    let sql = "INSERT INTO t VALUES (1); INSERT INTO u VALUES (1) ON CONFLICT DO NOTHING";
    client.batch_execute(sql).await.unwrap();
    assert_eq!(text(&client, "SELECT a FROM t").await.unwrap(), "1");
    assert_eq!(text(&client, "SELECT a FROM u").await.unwrap(), "1");
    let sql = "SELECT 1 / 0";
    assert_eq!(failure(&client, sql).await.0, "22012");
    assert_eq!(failure(&client, "SELECT 1").await.0, "25P02");
    assert_eq!(
        client
            .query("SELECT 1", &[])
            .await
            .unwrap_err()
            .code()
            .unwrap()
            .code(),
        "25P02"
    );
    client.batch_execute("COMMIT").await.unwrap(); // The answer is ROLLBACK.
    assert_eq!(text(&client, "SELECT count(*) FROM t").await.unwrap(), "0");

    // An unknown column fails while preparing, which counts too.
    client
        .batch_execute("BEGIN; INSERT INTO t VALUES (1)")
        .await
        .unwrap();
    client.prepare("SELECT nope FROM t").await.unwrap_err();
    assert_eq!(
        failure(&client, "INSERT INTO t VALUES (2)").await.0,
        "25P02"
    );
    client.batch_execute("ROLLBACK").await.unwrap();

    // Several statements at once are one transaction.
    let sql = "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); SELECT 1/0";
    assert_eq!(failure(&client, sql).await.0, "22012");
    assert_eq!(text(&client, "SELECT count(*) FROM t").await.unwrap(), "0");
    client
        .batch_execute("INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)")
        .await
        .unwrap();
    let sql = "INSERT INTO t VALUES (3); INSERT INTO t VALUES (2)";
    let (code, message) = failure(&client, sql).await;
    assert_eq!(code, "23505");
    assert!(message.contains("\"t\" (a)=(2)"), "{message}");
    assert_eq!(
        text(&client, "SELECT a FROM t ORDER BY a").await.unwrap(),
        "1 2"
    );

    let sql = "BEGIN READ ONLY; INSERT INTO t VALUES (9)";
    assert_eq!(failure(&client, sql).await.0, "25006");
    client.batch_execute("ROLLBACK").await.unwrap();
}

#[tokio::test]
async fn what_is_not_supported_is_refused() {
    let server = Server::start(1);
    let client = server.connect().await;
    client
        .batch_execute("CREATE TABLE t (a int PRIMARY KEY, b text)")
        .await
        .unwrap();
    for sql in [
        "SELECT (a, 1) FROM t",
        "WITH RECURSIVE x AS (SELECT * FROM y), y AS (SELECT 1) SELECT * FROM x",
        "SELECT * FROM t FOR UPDATE SKIP LOCKED",
        "SELECT * FROM t, t x FOR UPDATE",
        "SELECT * FROM t TABLESAMPLE BERNOULLI (1)",
        "SELECT * FROM t FETCH FIRST 1 ROWS ONLY",
        "SELECT count(DISTINCT b) OVER () FROM t",
        "SELECT array_agg(b) OVER () FROM t",
        "SELECT row_number() OVER (ORDER BY unnest(ARRAY[a])) FROM t",
        "SELECT percent_rank() OVER () FROM t",
        "SELECT * INTO u FROM t",
        "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET (a, b) = (VALUES (2, 'y'))",
        "CREATE TABLE u (a int PRIMARY KEY, b time with time zone)",
        "CREATE TABLE u (a int PRIMARY KEY, b int, UNIQUE (b) INCLUDE (a))",
        "CREATE TABLE u (a int PRIMARY KEY, b timestamptz CHECK (b < now()))",
        "CREATE TABLE u (a int PRIMARY KEY REFERENCES t (a) MATCH FULL)",
        "CREATE TABLE u AS WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
        "CREATE INDEX i ON t (b DESC)",
        "SELECT varchar(1) 'abc'",
        "INSERT INTO t (other.a) VALUES (1)",
        "SET TIME ZONE 'Asia/Kolkata'",
        "COPY t FROM '/tmp/file'",
        "LISTEN x",
    ] {
        assert_eq!(failure(&client, sql).await.0, "0A000", "{sql}");
    }
    assert_eq!(
        failure(
            &client,
            "CREATE TABLE u (a int PRIMARY KEY, b int PRIMARY KEY)"
        )
        .await
        .0,
        "42P16"
    );
    for (sql, code) in [
        ("SELECT other.t.a FROM t", "42P01"),
        ("SELECT other.t.* FROM t", "42P01"),
        ("ALTER TABLE t OWNER TO somebody", "42704"),
        ("SELECT +true", "42883"),
        ("SELECT pg_advisory_lock(1)", "42883"),
        ("CREATE TABLE u (a int NULL PRIMARY KEY)", "42601"),
        (
            "CREATE TABLE u (a int PRIMARY KEY DEFAULT 1 DEFAULT 2)",
            "42601",
        ),
    ] {
        assert_eq!(failure(&client, sql).await.0, code, "{sql}");
    }
    for path in [
        "public",
        "\"$user\", public",
        "'\"$user\", public'",
        "DEFAULT",
    ] {
        let sql = format!("SET search_path TO {path}");
        client.batch_execute(&sql).await.unwrap();
    }
    let sql = "SELECT ALL public.t.a, public.t.* FROM public.t";
    assert_eq!(text(&client, sql).await.unwrap(), "");
    assert_eq!(text(&client, "SELECT count(*) FROM t").await.unwrap(), "0");
    let sql = "SELECT table_name FROM information_schema.tables ORDER BY 1";
    assert_eq!(text(&client, sql).await.unwrap(), "t");
}

#[tokio::test]
async fn tables_can_be_made_in_a_transaction() {
    let server = Server::start(3);
    let client = server.connect().await;
    client
        .batch_execute("CREATE TABLE old (a int PRIMARY KEY)")
        .await
        .unwrap();
    client
        .batch_execute(
            "BEGIN;
             CREATE TABLE one (a int PRIMARY KEY);
             CREATE TABLE IF NOT EXISTS one (b int PRIMARY KEY);
             CREATE TABLE IF NOT EXISTS old (b int PRIMARY KEY);
             CREATE TABLE two (a int PRIMARY KEY);
             INSERT INTO old VALUES (1), (2), (3);
             COMMIT",
        )
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO two VALUES (7)")
        .await
        .unwrap();
    assert_eq!(
        text(&client, "SELECT count(*) FROM one").await.unwrap(),
        "0"
    );
    assert_eq!(text(&client, "SELECT a FROM two").await.unwrap(), "7");
    assert_eq!(
        text(&client, "SELECT count(a) FROM old").await.unwrap(),
        "3"
    );

    client
        .batch_execute("BEGIN; CREATE TABLE three (a int PRIMARY KEY)")
        .await
        .unwrap();
    client
        .batch_execute("CREATE TABLE IF NOT EXISTS three (a int PRIMARY KEY)")
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO three VALUES (1)")
        .await
        .unwrap();
    let other = server.connect().await;
    assert_eq!(failure(&other, "SELECT * FROM three").await.0, "42P01");
    client.batch_execute("ROLLBACK").await.unwrap();
    assert_eq!(failure(&client, "SELECT * FROM three").await.0, "42P01");

    // Somebody else was faster.
    client
        .batch_execute("BEGIN; CREATE TABLE three (a int PRIMARY KEY)")
        .await
        .unwrap();
    let sql = "CREATE TABLE three (b int PRIMARY KEY); INSERT INTO three VALUES (1)";
    server.connect().await.batch_execute(sql).await.unwrap();
    assert_eq!(failure(&client, "COMMIT").await.0, "42P07");
    assert_eq!(text(&client, "SELECT b FROM three").await.unwrap(), "1");
    assert_eq!(
        failure(&client, "CREATE TABLE three (b int PRIMARY KEY)")
            .await
            .0,
        "42P07"
    );
    // Nothing is left open by a statement that did nothing.
    client
        .execute("CREATE TABLE IF NOT EXISTS three (b int PRIMARY KEY)", &[])
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO three VALUES (2)")
        .await
        .unwrap();
    let other = server.connect().await;
    assert_eq!(
        text(&other, "SELECT count(*) FROM three").await.unwrap(),
        "2"
    );
}

#[tokio::test]
async fn a_table_with_rows_never_takes_the_number_of_another_one() {
    let server = Server::start(3);
    let (a, b) = (server.connect().await, server.connect().await);
    let run = async |client: &Client, sql: &str| client.batch_execute(sql).await.unwrap();
    run(&a, "CREATE TABLE old (id int PRIMARY KEY, n int)").await;
    run(&a, "INSERT INTO old VALUES (1, 1), (2, 2)").await;

    // Without rows, the numbers don't matter.
    run(&a, "BEGIN; CREATE TABLE a1 (id int PRIMARY KEY)").await;
    run(&b, "BEGIN; CREATE TABLE b1 (id int PRIMARY KEY)").await;
    run(&a, "CREATE INDEX a1_i ON a1 (id); COMMIT").await;
    run(
        &b,
        "CREATE TABLE b2 (id int PRIMARY KEY, b1 int REFERENCES b1); DROP TABLE b1 CASCADE; COMMIT",
    )
    .await;
    run(&b, "INSERT INTO b2 VALUES (1, 5)").await;

    // With rows they do, but nobody ever sees the rows of the other one.
    for (sql, rows) in [
        (
            "CREATE TABLE b3 (id text PRIMARY KEY)",
            "INSERT INTO b3 VALUES ('b')",
        ),
        ("CREATE INDEX b4 ON old (n)", "SELECT 1"),
        (
            "CREATE TABLE b5 (id int PRIMARY KEY, n int UNIQUE)",
            "INSERT INTO b5 VALUES (1, 1)",
        ),
    ] {
        run(
            &a,
            "BEGIN; CREATE TABLE a3 (id int PRIMARY KEY, n int UNIQUE)",
        )
        .await;
        run(&a, "INSERT INTO a3 VALUES (1, 1), (2, 2), (3, 3)").await;
        run(&b, "BEGIN").await;
        run(&b, sql).await;
        run(&b, rows).await;
        run(&b, "COMMIT").await;
        let sum = "SELECT sum(id) FROM a3 WHERE n > 0";
        assert_eq!(text(&a, sum).await.unwrap(), "6");
        run(&a, "INSERT INTO a3 VALUES (7, 7) ON CONFLICT DO NOTHING").await;
        assert_eq!(
            text(&a, "SELECT id FROM a3 WHERE n = 7").await.unwrap(),
            "7"
        );
        // It gets the next number, and so do its rows.
        run(&a, "COMMIT").await;
        for client in [&a, &b] {
            assert_eq!(text(client, sum).await.unwrap(), "13");
            let one = "SELECT id FROM a3 WHERE n = 3";
            assert_eq!(text(client, one).await.unwrap(), "3");
        }
        run(&a, "INSERT INTO a3 VALUES (8, 8); DROP TABLE a3").await;
    }
    assert_eq!(text(&b, "SELECT id FROM b3").await.unwrap(), "b");
    assert_eq!(
        text(&b, "SELECT id FROM b5 WHERE n = 1").await.unwrap(),
        "1"
    );

    // An index that a transaction makes isn't on the shards yet, and another one can get its number there.
    run(&b, "CREATE TABLE more (id int PRIMARY KEY, n int)").await;
    run(&b, "INSERT INTO more VALUES (1, 1); DROP INDEX b4").await;
    run(&a, "BEGIN; CREATE INDEX a_n ON old (n)").await;
    run(&b, "CREATE INDEX b_n ON more (n)").await;
    for _ in 0..50 {
        let sql = "SELECT id FROM old WHERE n = 2";
        assert_eq!(text(&a, sql).await.unwrap(), "2");
        // Until the shards have made the index, they look at all rows anyway.
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    run(&a, "COMMIT").await;
    assert_eq!(
        text(&a, "SELECT id FROM old WHERE n = 2").await.unwrap(),
        "2"
    );

    // The other index can also be one of the same table, and a prepared statement can be older than it.
    run(&a, "BEGIN; CREATE INDEX a_m ON old (n, id)").await;
    let mine = a.prepare("SELECT id FROM old WHERE n = 2").await.unwrap();
    run(&b, "DROP INDEX a_n; CREATE INDEX b_m ON old (id, n)").await;
    for _ in 0..50 {
        let rows = a.query(&mine, &[]).await.unwrap();
        assert_eq!(rows.len(), 1);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    run(&a, "ROLLBACK").await;
    assert_eq!(a.query(&mine, &[]).await.unwrap().len(), 1);

    // Somebody else can give a table more columns while a transaction with a new one still has the old definition.
    run(&a, "BEGIN; CREATE TABLE unrelated (x int)").await;
    run(
        &b,
        "ALTER TABLE old ADD COLUMN more int; CREATE INDEX b_more ON old (more)",
    )
    .await;
    let rows = a.query("SELECT id FROM old WHERE n = 2", &[]).await;
    assert_eq!(rows.unwrap().len(), 1);
    run(&a, "ROLLBACK").await;
    run(&b, "ALTER TABLE old DROP COLUMN more").await;

    // Somebody else's table can have the same name and the same number.
    run(
        &a,
        "BEGIN; CREATE TABLE same (id int PRIMARY KEY, n int UNIQUE)",
    )
    .await;
    run(&a, "INSERT INTO same VALUES (1, 1), (2, 2)").await;
    run(
        &b,
        "CREATE TABLE same (id int PRIMARY KEY, n int UNIQUE, more text)",
    )
    .await;
    run(&b, "INSERT INTO same VALUES (1, 3, 'b'), (5, 5, 'b')").await;
    assert_eq!(text(&a, "SELECT sum(id) FROM same").await.unwrap(), "3");
    assert_eq!(
        text(&a, "SELECT n FROM same WHERE id = 1").await.unwrap(),
        "1"
    );
    let own = "SELECT count(*) FROM same x JOIN same y ON x.id = y.n WHERE x.n > 0";
    assert_eq!(text(&a, own).await.unwrap(), "2");
    run(
        &a,
        "UPDATE same SET n = n + 10; DELETE FROM same WHERE id = 5",
    )
    .await;
    assert_eq!(text(&a, "SELECT sum(n) FROM same").await.unwrap(), "23");
    assert_eq!(failure(&a, "COMMIT").await.0, "40001");
    assert_eq!(text(&a, "SELECT sum(n) FROM same").await.unwrap(), "8");

    // Somebody else's table with the number of one that is gone again can still refer to rows.
    run(
        &a,
        "BEGIN; CREATE TABLE gone (id int PRIMARY KEY); DROP TABLE gone",
    )
    .await;
    run(
        &b,
        "CREATE TABLE child (id int PRIMARY KEY, old int REFERENCES old)",
    )
    .await;
    run(&b, "INSERT INTO child VALUES (1, 2)").await;
    assert_eq!(failure(&a, "DELETE FROM old WHERE id = 2").await.0, "23503");
    run(&a, "ROLLBACK").await;
    run(&b, "DROP TABLE child").await;

    // The name is free until somebody else takes it.
    run(
        &a,
        "BEGIN; CREATE TABLE IF NOT EXISTS c (id int PRIMARY KEY)",
    )
    .await;
    run(&a, "INSERT INTO c VALUES (1)").await;
    run(&b, "CREATE TABLE c (id text PRIMARY KEY)").await;
    assert_eq!(failure(&a, "COMMIT").await.0, "40001");
    run(
        &a,
        "BEGIN; CREATE TABLE IF NOT EXISTS d (id int PRIMARY KEY)",
    )
    .await;
    run(&b, "CREATE TABLE d (id text PRIMARY KEY)").await;
    run(&a, "COMMIT").await;
    // A new table refers to one that somebody else alters or drops.
    run(&a, "BEGIN; CREATE TABLE e (id int PRIMARY KEY, o int)").await;
    run(&a, "ALTER TABLE e ADD FOREIGN KEY (o) REFERENCES old").await;
    run(&b, "ALTER TABLE old ADD COLUMN x int").await;
    assert_eq!(failure(&a, "COMMIT").await.0, "40001");
    run(&a, "BEGIN; CREATE TABLE e (id int PRIMARY KEY, o int)").await;
    run(&a, "INSERT INTO e VALUES (1, 2)").await;
    run(&a, "ALTER TABLE e ADD FOREIGN KEY (o) REFERENCES old").await;
    run(&b, "DELETE FROM old WHERE id = 2").await;
    assert_eq!(failure(&a, "COMMIT").await.0, "23503");
}

/// A transaction's own rows in a new table are not about somebody else's table with the same number.
#[tokio::test]
async fn a_deletion_finds_references_from_a_table_with_the_number_of_a_new_one() {
    let server = Server::start(3);
    let (a, b) = (server.connect().await, server.connect().await);
    let run = async |client: &Client, sql: &str| client.batch_execute(sql).await.unwrap();
    run(&a, "CREATE TABLE old (id int PRIMARY KEY)").await;
    run(&a, "INSERT INTO old VALUES (1), (2), (3)").await;
    for (new, row) in [
        ("n int", "(1, 7), (2, 3)"),
        ("n text", "(1, 'x'), (2, 'y')"),
    ] {
        run(&a, "BEGIN").await;
        run(&a, &format!("CREATE TABLE new (id int PRIMARY KEY, {new})")).await;
        run(&a, &format!("INSERT INTO new VALUES {row}")).await;
        run(
            &b,
            "CREATE TABLE child (id int PRIMARY KEY, old int REFERENCES old)",
        )
        .await;
        run(&b, "INSERT INTO child VALUES (1, 1), (2, 2)").await;
        // Nothing refers to this one, although a new row has the number in the same place.
        run(&a, "DELETE FROM old WHERE id = 3").await;
        assert_eq!(failure(&a, "DELETE FROM old WHERE id = 1").await.0, "23503");
        run(&a, "ROLLBACK").await;
        run(&b, "DROP TABLE child").await;
    }
}

/// A row that was there before a foreign key with NOT VALID has to refer to something once it is written again.
#[tokio::test]
async fn a_new_foreign_key_is_about_rows_that_are_written_later() {
    let server = Server::start(3);
    let client = server.connect().await;
    let start = "BEGIN; CREATE TABLE p (id int PRIMARY KEY); CREATE TABLE c (id int PRIMARY KEY, p int, n int); \
                 INSERT INTO c VALUES (1, 9, 0), (2, 8, 0); \
                 ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (p) REFERENCES p NOT VALID";
    for sql in [
        "UPDATE c SET n = 1 WHERE id = 1",
        "INSERT INTO c VALUES (3, 7, 0)",
        "DELETE FROM c WHERE id = 2; INSERT INTO c VALUES (2, 5, 0)",
        "INSERT INTO c VALUES (1, 5, 0) ON CONFLICT (id) DO UPDATE SET p = excluded.p",
        "UPDATE c SET n = 1 WHERE id = 2; ALTER TABLE c RENAME COLUMN p TO q; ALTER TABLE p RENAME TO r",
    ] {
        client.batch_execute(start).await.unwrap();
        client.batch_execute(sql).await.unwrap();
        assert_eq!(failure(&client, "COMMIT").await.0, "23503", "{sql}");
    }
    client.batch_execute(start).await.unwrap();
    client.batch_execute("COMMIT").await.unwrap();
    assert_eq!(text(&client, "SELECT count(*) FROM c").await.unwrap(), "2");
}

/// Clients only try again if the code says that others were in the way.
#[tokio::test]
async fn a_row_of_another_table_with_the_same_number_is_not_a_duplicate() {
    let server = Server::start(4);
    let (a, b) = (server.connect().await, server.connect().await);
    let run = async |client: &Client, sql: &str| client.batch_execute(sql).await.unwrap();
    run(&a, "CREATE TABLE old (id int PRIMARY KEY)").await;
    run(&a, "CREATE TABLE other (id int PRIMARY KEY)").await;
    for i in 0..16 {
        // The shard of the first write decides, so it may hear of the rows before the first shard has looked at the
        // numbers.
        run(&a, &format!("BEGIN; INSERT INTO old VALUES ({i})")).await;
        for (client, name) in [(&a, "a"), (&b, "b")] {
            let sql = format!(
                "CREATE TABLE {name}{i} (id int PRIMARY KEY, n int UNIQUE); \
                 INSERT INTO {name}{i} VALUES (1, 1), (2, 2), (3, 3)"
            );
            run(client, &sql).await;
        }
        // Then the tables of the first client get other numbers, unless it has changed old tables as well.
        if i % 2 == 0 {
            run(&a, "COMMIT").await;
            let sum = format!("SELECT sum(a.n * b.id) FROM a{i} a JOIN b{i} b USING (n)");
            assert_eq!(text(&b, &sum).await.unwrap(), "14");
        } else {
            run(&a, "COMMENT ON TABLE other IS 'changed'").await;
            assert_eq!(failure(&a, "COMMIT").await.0, "40001", "{i}");
        }
    }
}

/// The new tables of a transaction only get other numbers if the client can't have kept the old ones.
#[tokio::test]
async fn a_number_that_was_read_is_not_moved() {
    let server = Server::start(2);
    let (a, b) = (server.connect().await, server.connect().await);
    let run = async |client: &Client, sql: &str| client.batch_execute(sql).await.unwrap();
    run(&a, "CREATE TABLE kept (number bigint)").await;
    run(&a, "BEGIN; CREATE TABLE t (id serial, x int)").await;
    run(
        &a,
        "INSERT INTO t (x) VALUES (1); INSERT INTO kept SELECT 't'::regclass::oid",
    )
    .await;
    run(&b, "CREATE TABLE first (id int)").await;
    assert_eq!(failure(&a, "COMMIT").await.0, "40001");
    assert_eq!(text(&a, "SELECT * FROM kept").await.unwrap(), "");

    // Otherwise they do, and what was last taken from a sequence goes with it.
    run(&a, "BEGIN; CREATE TABLE t (id serial, x int)").await;
    run(&a, "INSERT INTO t (x) VALUES (1), (2)").await;
    run(&b, "CREATE TABLE second (id serial, x int)").await;
    run(&a, "COMMIT").await;
    assert_eq!(text(&a, "SELECT lastval()").await.unwrap(), "2");
    let sql = "SELECT currval('t_id_seq')";
    assert_eq!(text(&a, sql).await.unwrap(), "2");
    let sql = "SELECT currval('second_id_seq')";
    assert_eq!(failure(&a, sql).await.0, "55000");
}

#[tokio::test]
async fn temporary_tables_of_others_are_out_of_reach() {
    let server = Server::start(2);
    let (a, b) = (server.connect().await, server.connect().await);
    a.batch_execute(
        "CREATE TABLE lasting (x int, y int); CREATE TEMP TABLE t (id serial PRIMARY KEY, x int); \
         INSERT INTO t (x) VALUES (1); CREATE TEMP VIEW v AS SELECT * FROM t; \
         CREATE TEMP VIEW w AS SELECT x FROM lasting",
    )
    .await
    .unwrap();
    // Also for a superuser, who has every right.
    b.batch_execute("CREATE TEMP TABLE own (x int); CREATE TEMP VIEW mine AS SELECT x FROM own")
        .await
        .unwrap();
    let schema = "SELECT nspname FROM pg_namespace n JOIN pg_class c ON relnamespace = n.oid \
                  WHERE relname = 't'";
    let schema = text(&b, schema).await.unwrap();
    let sequence = "SELECT oid::text FROM pg_class WHERE relname = 't_id_seq'";
    let sequence = text(&b, sequence).await.unwrap();
    for sql in [
        "SELECT * FROM s.t",
        "SELECT * FROM s.v",
        "SELECT 1 WHERE EXISTS (SELECT FROM s.t)",
        "INSERT INTO s.t (x) VALUES (5)",
        "UPDATE s.t SET x = 3",
        "DELETE FROM s.t",
        "TRUNCATE s.t",
        "ALTER TABLE s.t ADD y int",
        "ALTER TABLE s.t RENAME TO u",
        "ALTER SEQUENCE s.t_id_seq RESTART WITH 500",
        "CREATE INDEX ON s.t (x)",
        "COPY s.t TO STDOUT",
        "EXPLAIN SELECT * FROM s.t",
        "CREATE TABLE l (LIKE s.t)",
        "CREATE TEMP TABLE r (x int REFERENCES s.t)",
        "CREATE TEMP TABLE r (x int REFERENCES s.t (id))",
        "ALTER TABLE own ADD FOREIGN KEY (x) REFERENCES s.t",
        "CREATE VIEW r AS SELECT * FROM s.t",
        "CREATE TEMP VIEW r AS SELECT * FROM s.t",
        "CREATE OR REPLACE TEMP VIEW mine AS SELECT x FROM s.t",
        "SELECT nextval('s.t_id_seq')",
        "SELECT setval('s.t_id_seq', 5)",
        &format!("SELECT nextval({sequence}::regclass)"),
        &format!("SELECT setval({sequence}::regclass, 5)"),
    ] {
        let sql = sql.replace("s.t", &format!("{schema}.t"));
        let sql = sql.replace("s.v", &format!("{schema}.v"));
        assert_eq!(failure(&b, &sql).await.0, "0A000", "{sql}");
    }
    assert_eq!(text(&a, "SELECT * FROM t").await.unwrap(), "1|1");
    assert_eq!(text(&a, "SELECT nextval('t_id_seq')").await.unwrap(), "2");

    // Also with a plan that is made again.
    b.batch_execute("CREATE TABLE t (id int, x int)")
        .await
        .unwrap();
    b.batch_execute("PREPARE p AS SELECT x FROM t; EXECUTE p")
        .await
        .unwrap();
    b.batch_execute(&format!("SET search_path = {schema}, public"))
        .await
        .unwrap();
    assert_eq!(failure(&b, "EXECUTE p").await.0, "0A000");
    b.batch_execute("RESET search_path").await.unwrap();

    // Their views count for changes of the tables below them.
    let sql = "ALTER TABLE lasting DROP COLUMN x";
    assert_eq!(failure(&b, sql).await.0, "2BP01");
    b.batch_execute("ALTER TABLE lasting DROP COLUMN y")
        .await
        .unwrap();
    assert_eq!(text(&a, "SELECT * FROM w").await.unwrap(), "");
}

#[tokio::test]
async fn a_copy_gets_a_primary_key_that_is_still_being_filled() {
    let server = Server::start(2);
    let (a, b) = (server.connect().await, server.connect().await);
    a.batch_execute(
        "CREATE TABLE t (id int); INSERT INTO t SELECT * FROM generate_series(1, 20000)",
    )
    .await
    .unwrap();
    let add = async { a.batch_execute("ALTER TABLE t ADD PRIMARY KEY (id)").await };
    let copy = async {
        let has_key =
            |table: &str| format!("SELECT count(*) FROM pg_class WHERE relname = '{table}_pkey'");
        while text(&b, &has_key("t")).await.unwrap() == "0" {}
        b.batch_execute("CREATE TABLE copy (LIKE t INCLUDING INDEXES)")
            .await
            .unwrap();
        assert_eq!(text(&b, &has_key("copy")).await.unwrap(), "1");
        b.batch_execute("INSERT INTO copy VALUES (1)")
            .await
            .unwrap();
        let sql = "INSERT INTO copy VALUES (1)";
        assert_eq!(failure(&b, sql).await.0, "23505");
        let sql = "INSERT INTO copy VALUES (NULL)";
        assert_eq!(failure(&b, sql).await.0, "23502");
    };
    let (added, ()) = tokio::join!(add, copy);
    added.unwrap();
}

#[tokio::test]
async fn a_failed_returning_inserts_nothing() {
    let server = Server::start(2);
    let client = server.connect().await;
    client
        .batch_execute("CREATE TABLE t (a int PRIMARY KEY); INSERT INTO t VALUES (2)")
        .await
        .unwrap();
    let sql = "INSERT INTO t VALUES (1), (0) RETURNING 1 / a";
    assert_eq!(failure(&client, sql).await.0, "22012");
    assert_eq!(text(&client, "SELECT a FROM t").await.unwrap(), "2");
    let sql = "INSERT INTO t VALUES (1), (2), (3), (3) ON CONFLICT DO NOTHING RETURNING a * 10";
    assert_eq!(text(&client, sql).await.unwrap(), "10 30");
    client
        .batch_execute("CREATE TABLE u (a int PRIMARY KEY, b timestamptz)")
        .await
        .unwrap();
    let sql = "INSERT INTO u VALUES (1, now()) RETURNING b = now()";
    assert_eq!(text(&client, sql).await.unwrap(), "t");
}

#[tokio::test]
async fn only_rows_in_the_result_are_computed() {
    let server = Server::start(3);
    let client = server.connect().await;
    let ids: Vec<_> = (0..200).map(|n| format!("({n})")).collect();
    let sql = format!(
        "CREATE TABLE t (a int PRIMARY KEY); INSERT INTO t VALUES {}",
        ids.join(",")
    );
    client.batch_execute(&sql).await.unwrap();
    for (sql, expected) in [
        ("SELECT 400 / a FROM t ORDER BY a DESC LIMIT 1", "2"),
        ("SELECT 400 / a, a FROM t ORDER BY a DESC LIMIT 1", "2|199"),
        ("SELECT a FROM t WHERE 1 / a > 0 LIMIT 0", ""),
    ] {
        assert_eq!(text(&client, sql).await.unwrap(), expected, "{sql}");
    }
    let sql = "SELECT 400 / a FROM t ORDER BY a LIMIT 1";
    assert_eq!(failure(&client, sql).await.0, "22012");
    for sql in [
        "SELECT gen_random_uuid() AS u FROM t ORDER BY u",
        "SELECT gen_random_uuid() FROM t ORDER BY 1",
    ] {
        let ids = text(&client, sql).await.unwrap();
        assert!(ids.split(' ').is_sorted(), "{sql}");
    }
}

/// The threads that help with a large commit need as much stack as those of the shards.
#[tokio::test]
async fn deep_expressions_can_change_many_rows() {
    let server = Server::start(4);
    let client = server.connect().await;
    let sql = "CREATE TABLE many (id int PRIMARY KEY, a int);
        INSERT INTO many SELECT i, i FROM generate_series(1, 1100) i";
    client.batch_execute(sql).await.unwrap();
    // Not so long that a transaction can't leave it to the shards for all of these rows.
    let deep = " NOTNULL".repeat(1_500);
    let sql = format!("UPDATE many SET a = abs(a) + 1 WHERE a{deep}");
    client.batch_execute(&sql).await.unwrap();
    let sql = "SELECT count(*) FROM many WHERE a = id + 1";
    assert_eq!(text(&client, sql).await.unwrap(), "1100");
}

/// These would use up the stack if they were just tried.
#[tokio::test]
async fn huge_expressions_do_not_stop_the_server() {
    let server = Server::start(1);
    let client = server.connect().await;
    let sum = |terms: usize| format!("SELECT 0{}", "+1".repeat(terms));
    assert_eq!(text(&client, &sum(990)).await.unwrap(), "990");
    assert_eq!(failure(&client, &sum(100_000)).await.0, "54001");
    let not = format!("SELECT {} true", "NOT ".repeat(1_900));
    let _ = client.simple_query(&not).await;
    let parentheses = format!("SELECT {}1{}", "(".repeat(100_000), ")".repeat(100_000));
    client.simple_query(&parentheses).await.unwrap_err();
    let cases = format!(
        "SELECT {}1{}",
        "CASE WHEN true THEN ".repeat(400),
        " END".repeat(400)
    );
    let _ = client.simple_query(&cases).await;
    // The deepest ones that are allowed, also for the shards, which compute the condition.
    client
        .batch_execute("CREATE TABLE deep (a int PRIMARY KEY); INSERT INTO deep VALUES (1)")
        .await
        .unwrap();
    let around = |start: &str, end: &str, n| format!("{}a{}", start.repeat(n), end.repeat(n));
    for deep in [
        around("abs(", ")", 280),
        around("(", ")::int", 280),
        around("(SELECT a + ", ")", 95),
        around("", "::int", 980),
        around("", " + 0", 980),
    ] {
        for sql in [
            format!("SELECT {deep} > 0 FROM deep"),
            format!("SELECT true FROM deep WHERE {deep} > 0"),
        ] {
            assert_eq!(text(&client, &sql).await.unwrap(), "t", "{sql}");
        }
    }
    // Each item is set in the array that the one before leaves.
    client
        .batch_execute("ALTER TABLE deep ADD items int[]")
        .await
        .unwrap();
    let set = |count: usize| {
        let items: Vec<_> = (1..=count).map(|n| format!("items[{n}] = {n}")).collect();
        let items = items.join(", ");
        format!("UPDATE deep SET {items} RETURNING cardinality(items)")
    };
    assert_eq!(text(&client, &set(1_000)).await.unwrap(), "1000");
    assert_eq!(failure(&client, &set(50_000)).await.0, "54001");
    let not_null = format!("SELECT a{} FROM deep", " NOTNULL".repeat(1_980));
    assert_eq!(text(&client, &not_null).await.unwrap(), "t");
    // Each pair of parentheses is short enough, but not all of them together.
    let ones = "+1".repeat(900);
    let nested = (0..40).fold("1".to_string(), |inner, _| format!("({inner}){ones}"));
    let nested = format!("SELECT {nested}");
    assert_eq!(failure(&client, &nested).await.0, "54001");
    let hidden = (0..40).fold("1".to_string(), |inner, _| {
        format!("coalesce({inner}, 1){ones}")
    });
    assert_eq!(
        failure(&client, &format!("SELECT {hidden}")).await.0,
        "54001"
    );
    let selects = format!("SELECT 1, 1{}", " UNION SELECT 1, 1".repeat(1_000));
    assert_eq!(failure(&client, &selects).await.0, "54001");
    let selects = format!("SELECT 1, 1{}", " UNION SELECT 1, 1".repeat(99));
    assert_eq!(client.query(&selects, &[]).await.unwrap().len(), 1);
    // Each of these is within the next one, and can't be put together with it.
    let alternating = " UNION ALL SELECT 1 EXCEPT ALL SELECT 2".repeat(49);
    let selects = format!("SELECT 1{alternating}");
    assert_eq!(client.query(&selects, &[]).await.unwrap().len(), 50);
    // These would double in size with every level if the first part were copied.
    let nest = |levels, before: &str, after: &str| {
        let whole = |inner, _| format!("{before} ({inner}) {after}");
        format!("SELECT {}", (0..levels).fold("1 = 1".to_string(), whole))
    };
    let between = nest(35, "", "BETWEEN true AND true");
    assert_eq!(text(&client, &between).await.unwrap(), "t");
    let branches = format!(
        "{}WHEN true THEN true END",
        "WHEN false THEN false ".repeat(9)
    );
    let case = nest(20, "CASE", &branches);
    assert_eq!(text(&client, &case).await.unwrap(), "t");
    // Queries within queries take more of the stack than expressions do.
    for (before, after) in [
        ("SELECT (", ")"),
        ("SELECT * FROM (", ") x"),
        ("SELECT 1 WHERE 1 IN (", ")"),
        ("SELECT count(*) FROM (", ") x GROUP BY 1 + (SELECT 1)"),
        ("SELECT 1 + 1 WHERE EXISTS (", ")"),
    ] {
        for levels in [20, 25, 30, 50, 100, 1_000] {
            let sql = format!("{}SELECT 1{}", before.repeat(levels), after.repeat(levels));
            match client.simple_query(&sql).await {
                Ok(_) => {}
                Err(e) => {
                    let code = e.code().unwrap().code();
                    assert!(["54001", "42601"].contains(&code), "{before}: {code}");
                    assert!(levels > 20, "{before}");
                }
            }
        }
    }
    // A text that grows with every level would need more memory than any machine has.
    let four = "SELECT a || a || a || a AS a FROM (";
    let text_of = |levels: usize| {
        let (before, after) = (four.repeat(levels), ") x".repeat(levels));
        format!("{before}SELECT 'x' AS a{after}")
    };
    let sql = format!("SELECT length(a) FROM ({}) x", text_of(12));
    assert_eq!(text(&client, &sql).await.unwrap(), "16777216");
    let columns = ["a"; 100].join(", ");
    // The same key would only be kept once.
    let keys: Vec<_> = (0..100).map(|n| format!("a || '{n}'")).collect();
    let keys = keys.join(", ");
    for sql in [
        text_of(20),
        format!("SELECT ({})", text_of(20)),
        format!("SELECT {columns} FROM ({}) x", text_of(12)),
    ] {
        assert_eq!(failure(&client, &sql).await.0, "54000", "{sql}");
    }
    for keys in [keys.clone(), format!("ROLLUP ({keys})")] {
        let sql = format!("SELECT 1 FROM ({}) x GROUP BY {keys}", text_of(11));
        let (code, message) = failure(&client, &sql).await;
        assert_eq!(code, "54000", "{sql}");
        assert!(message.contains("a row can't have more than"), "{message}");
    }
    // Each of these needs a branch for every set.
    let columns = vec!["GROUPING (a)"; 1_000].join(", ");
    let cube = (0..12).map(|n| format!("a + {n}")).collect::<Vec<_>>();
    let cube = cube.join(", ");
    let one = format!("SELECT {columns} FROM (SELECT 1 AS a) x GROUP BY a, CUBE ({cube})");
    assert_eq!(failure(&client, &one).await.0, "54001");
    // Also if they are in several queries.
    let few = format!("SELECT count(*) FROM (SELECT 1 AS a) x GROUP BY CUBE ({cube})");
    client.simple_query(&few).await.unwrap();
    let many = vec![few; 30].join(" UNION ALL ");
    assert_eq!(failure(&client, &many).await.0, "54001");
    // The same key again and again must not take long.
    let keys = (0..1_600).map(|n| format!("a + {n}")).collect::<Vec<_>>();
    let (keys, again) = (keys.join(", "), ", a + 0".repeat(20_000));
    let start = Instant::now();
    let sql = format!("SELECT 1 FROM (SELECT 1 AS a) x GROUP BY {keys}{again}");
    assert_eq!(text(&client, &sql).await.unwrap(), "1");
    let sql = format!("SELECT 1 FROM (SELECT 1 AS a) x GROUP BY {keys}, CUBE ({cube}){again}");
    assert_eq!(failure(&client, &sql).await.0, "54001");
    assert!(start.elapsed().as_secs() < 30);
    // Every set of these would have all the keys before it.
    for list in [
        format!("ROLLUP (a{})", ", a".repeat(50_000)),
        format!(
            "GROUPING SETS (a{})",
            ", CUBE (a, a, a, a, a, a, a, a, a, a, a, a)".repeat(50)
        ),
    ] {
        let sql = format!("SELECT 1 FROM (SELECT 1 AS a) x GROUP BY {list}");
        assert_eq!(failure(&client, &sql).await.0, "54001");
    }
    // A shard computes this one.
    client
        .batch_execute("CREATE TABLE t (a int PRIMARY KEY); INSERT INTO t VALUES (1)")
        .await
        .unwrap();
    let sql = format!("SELECT a FROM t WHERE a{} = 991", "+1".repeat(990));
    assert_eq!(text(&client, &sql).await.unwrap(), "1");
    let columns = vec!["1"; 1_665].join(",");
    let sql = format!("SELECT {columns}");
    assert_eq!(failure(&client, &sql).await.0, "54011");
    let list = vec!["1"; 50_000].join(",");
    let sql = format!("SELECT 2 IN ({list})");
    assert_eq!(text(&client, &sql).await.unwrap(), "f");
    assert_eq!(text(&client, "SELECT 1").await.unwrap(), "1");
}

#[tokio::test(flavor = "multi_thread")]
async fn many_clients_at_once_keep_the_books_balanced() {
    let server = Arc::new(Server::start(4));
    let client = server.connect().await;
    let sql = "CREATE TABLE accounts (id uuid PRIMARY KEY, balance bigint, entries bigint)";
    client
        .batch_execute(&format!("{LEDGER}; {sql}"))
        .await
        .unwrap();
    let ids: Vec<_> = (0..6).map(|n| on_shard(n % 4)).collect();
    for id in &ids {
        let sql = "INSERT INTO accounts VALUES ($1, 20, 0)";
        client.execute(sql, &[id]).await.unwrap();
    }
    let mut workers = Vec::new();
    for worker in 0..8_usize {
        let (server, ids) = (server.clone(), ids.clone());
        workers.push(tokio::spawn(async move {
            let mut client = server.connect().await;
            let mut posted = 0;
            for n in 0..40 {
                // Money goes around three accounts, with amounts that often don't fit.
                let path = [n, n + worker + 1, n + 2 * worker + 3].map(|i| ids[i % 6]);
                let pairs: Vec<_> = path.windows(2).filter(|p| p[0] != p[1]).collect();
                let amount = (n % 17) as i64 + 1;
                while let Err(e) = pay(&mut client, &pairs, amount, &mut posted).await {
                    // Another client has changed an account.
                    assert_eq!(e.code(), Some(&SqlState::T_R_SERIALIZATION_FAILURE), "{e}");
                }
            }
            posted
        }));
    }
    let working = Arc::new(());
    let auditor = tokio::spawn({
        let (working, client) = (Arc::downgrade(&working), server.connect().await);
        async move {
            let mut last = 0;
            let mut audits = 0;
            while working.strong_count() > 0 {
                // The money doesn't change while it is on its way from one account to another.
                let sql = "SELECT sum(balance), min(balance) >= 0 FROM accounts";
                assert_eq!(text(&client, sql).await.unwrap(), "120|t");
                let sql = "SELECT count(*) FROM transfers";
                let count = text(&client, sql).await.unwrap().parse().unwrap();
                assert!(count >= last);
                last = count;
                // Both tables are read at the same time, on all shards.
                let sql = "SELECT a.id, a.entries, count(e.id), a.balance, sum(e.amount)
                           FROM accounts a LEFT JOIN entries e ON e.account = a.id
                           GROUP BY a.id, a.entries, a.balance
                           HAVING count(e.id) <> a.entries
                               OR coalesce(sum(e.amount), 0) + 20 <> a.balance";
                assert_eq!(text(&client, sql).await.unwrap(), "");
                let sql = "SELECT id, balance, entries FROM accounts EXCEPT ALL
                           SELECT id, balance, entries FROM accounts";
                assert_eq!(text(&client, sql).await.unwrap(), "");
                audits += 1;
            }
            audits
        }
    });
    let mut posted = 0;
    for worker in workers {
        posted += worker.await.unwrap();
    }
    assert!(posted > 6);
    drop(working);
    let audits = auditor.await.unwrap();
    assert!(audits > 5, "{audits} audits");
    let sql = "SELECT count(*) FROM transfers";
    assert_eq!(text(&client, sql).await.unwrap(), posted.to_string());
    let sql = "SELECT sum(balance), sum(entries) FROM accounts";
    let expected = format!("120|{}", 2 * posted);
    assert_eq!(text(&client, sql).await.unwrap(), expected);
}

/// Makes transfers of the same amount in one transaction, unless an account has too little.
async fn pay(
    client: &mut Client,
    pairs: &[&[Uuid]],
    amount: i64,
    posted: &mut usize,
) -> Result<(), Error> {
    let transaction = client.transaction().await?;
    for pair in pairs {
        for (id, change) in pair.iter().zip([-amount, amount]) {
            let sql = "UPDATE accounts SET balance = balance + $2, entries = entries + 1
                       WHERE id = $1 AND balance + $2 >= 0";
            if transaction.execute(sql, &[id, &change]).await? == 0 {
                return transaction.rollback().await;
            }
        }
        post(&transaction, [&pair[0], &pair[1]], amount).await;
    }
    transaction.commit().await?;
    *posted += pairs.len();
    Ok(())
}

/// Whatever a client asks for, the server must not run out of memory or stack.
#[tokio::test]
async fn joins_that_are_too_large_are_refused() {
    let server = Server::start(2);
    let client = server.connect().await;
    let rows: Vec<_> = (0..3_000).map(|n| format!("({n})")).collect();
    let sql = format!(
        "CREATE TABLE t (a int PRIMARY KEY); INSERT INTO t VALUES {}",
        rows.join(",")
    );
    client.batch_execute(&sql).await.unwrap();
    // 9 million pairs are no problem if few rows are left, or if they are only counted.
    let sql = "SELECT count(*), sum(x.a - y.a) FROM t x, t y";
    assert_eq!(text(&client, sql).await.unwrap(), "9000000|0");
    let sql = "SELECT x.a, y.a FROM t x JOIN t y ON x.a > y.a * 2998";
    assert_eq!(text(&client, sql).await.unwrap().split(' ').count(), 3_000);
    let sql = "SELECT x.a, y.a FROM t x, t y ORDER BY 1 DESC, 2 LIMIT 1";
    assert_eq!(text(&client, sql).await.unwrap(), "2999|0");
    let sql = "SELECT x.a, y.a FROM t x, t y LIMIT 7";
    assert_eq!(text(&client, sql).await.unwrap().split(' ').count(), 7);
    // Some rows need too much memory, and others are too many.
    for (sql, state) in [
        (
            "SELECT x.*, y.*, x.*, y.*, x.*, y.*, x.*, y.* FROM t x, t y",
            "53200",
        ),
        ("SELECT x.a, y.a FROM t x, t y", "54000"),
        ("SELECT count(*) FROM t x, t y GROUP BY x.a, y.a", "53200"),
        ("SELECT count(*) FROM t x, t y, t z", "54000"),
    ] {
        assert_eq!(failure(&client, sql).await.0, state, "{sql}");
    }

    // Few rows can be large too, wherever they are kept.
    let sql = format!(
        "CREATE TABLE big (b int PRIMARY KEY, s text); INSERT INTO big VALUES (1, '{}')",
        "x".repeat(200_000)
    );
    client.batch_execute(&sql).await.unwrap();
    for sql in [
        "SELECT s, s FROM t, big",
        "SELECT s FROM t, big ORDER BY lower(s), a",
        "SELECT a, min(s), max(s) FROM t, big GROUP BY a",
        "SELECT count(*) FROM t, big GROUP BY a, s, lower(s)",
        // So can the results of queries within others.
        "SELECT count(*) FROM (SELECT s, s FROM t, big) x",
        "SELECT 'x' IN (SELECT s || s || a FROM t, big)",
        "UPDATE t SET a = a WHERE 'x' IN (SELECT s || s || a FROM t, big)",
        // And what comes out of each row or group.
        "SELECT count(DISTINCT s || s || a) FROM t, big",
        "SELECT DISTINCT ON (a) s, s FROM t, big",
        "SELECT count(x) FROM (SELECT max(s || s || a) OVER (ORDER BY a) AS x FROM t, big) x",
        "SELECT rank() OVER (ORDER BY s || s || a) FROM t, big",
    ] {
        let state = failure(&client, sql).await.0;
        assert_eq!(state, "53200", "{sql}");
    }
    // What a query has used is free again after it, also if it has failed.
    let sql = "SELECT a, length(s) FROM t, big ORDER BY 1 DESC LIMIT 1";
    assert_eq!(text(&client, sql).await.unwrap(), "2999|200000");
    // Shards don't get such large results of subqueries for every row, so the changes are made here.
    let values = (0..200).map(|n| format!("({n}, 0)")).collect::<Vec<_>>();
    let sql = format!(
        "CREATE TABLE sizes (a int PRIMARY KEY, n int); INSERT INTO sizes VALUES (7, 0);
         INSERT INTO sizes VALUES {} ON CONFLICT (a) DO UPDATE SET n = length((SELECT s FROM big))",
        values.join(",")
    );
    client.batch_execute(&sql).await.unwrap();
    let sql = "SELECT count(*), sum(n), max(a) FROM sizes";
    assert_eq!(text(&client, sql).await.unwrap(), "200|200000|199");

    let tables = |n: usize| (0..n).map(|n| format!("t t{n}")).collect::<Vec<_>>();
    let sql = format!(
        "SELECT count(*) FROM {} USING (a)",
        tables(100)
            .join(" USING (a) FULL JOIN ")
            .replacen(" USING (a)", "", 1)
    );
    assert_eq!(text(&client, &sql).await.unwrap(), "3000");
    // Each of these names stands for 100 columns.
    let sql = sql.replace(
        "count(*)",
        &format!("coalesce({})", ["a"; 20_000].join(",")),
    );
    assert_eq!(failure(&client, &sql).await.0, "54001");
    let sql = format!("SELECT 1 FROM {}", tables(101).join(","));
    assert_eq!(failure(&client, &sql).await.0, "54001");
}

/// Speaks the protocol itself, to see what drivers hide.
struct RawClient(TcpStream);

impl RawClient {
    fn connect(address: SocketAddr) -> Self {
        Self::try_connect(address).unwrap()
    }

    /// Fails if the server has gone, or goes in the meantime.
    fn try_connect(address: SocketAddr) -> io::Result<Self> {
        let mut client = Self(TcpStream::connect(address)?);
        // Version 3.0
        client.try_send(None, b"\0\x03\0\0user\0test\0\0")?;
        let (_, code, state) = client.read_answer()?;
        assert_eq!((&*code, state), ("", 'I'));
        Ok(client)
    }

    fn send(&mut self, kind: Option<u8>, body: &[u8]) {
        self.try_send(kind, body).unwrap();
    }

    fn try_send(&mut self, kind: Option<u8>, body: &[u8]) -> io::Result<()> {
        let mut message: Vec<u8> = kind.into_iter().collect();
        message.extend((body.len() as u32 + 4).to_be_bytes());
        message.extend(body);
        self.0.write_all(&message)
    }

    /// Reads everything up to "ready for query". Returns the error code, if there is one, and the
    /// state of the transaction.
    fn answer(&mut self) -> (String, char) {
        let (_, code, state) = self.read_answer().unwrap();
        (code, state)
    }

    /// Like [`Self::answer`], but also returns the first column of the first row, and fails if the
    /// server has gone.
    fn read_answer(&mut self) -> io::Result<(String, String, char)> {
        let (mut value, mut code) = (String::new(), String::new());
        loop {
            let mut head = [0; 5];
            self.0.read_exact(&mut head)?;
            let length = u32::from_be_bytes(head[1..].try_into().unwrap());
            let mut body = vec![0; length as usize - 4];
            self.0.read_exact(&mut body)?;
            match head[0] {
                b'E' => {
                    let mut fields = body.split(|b| *b == 0);
                    let field = fields.find(|f| f.first() == Some(&b'C')).unwrap();
                    code = String::from_utf8(field[1..].into()).unwrap();
                }
                b'D' if value.is_empty() => {
                    let length = u32::from_be_bytes(body[2..6].try_into().unwrap());
                    value = String::from_utf8(body[6..][..length as usize].into()).unwrap();
                }
                b'Z' => return Ok((value, code, body[0].into())),
                _ => {}
            }
        }
    }

    fn simple(&mut self, sql: &str) -> (String, char) {
        self.send(Some(b'Q'), format!("{sql}\0").as_bytes());
        self.answer()
    }

    /// Runs a statement with the messages for prepared statements.
    fn extended(&mut self, sql: &str) -> (String, char) {
        self.send(Some(b'P'), format!("\0{sql}\0\0\0").as_bytes());
        self.send(Some(b'B'), &[0; 8]);
        self.send(Some(b'E'), &[0; 5]);
        self.send(Some(b'S'), &[]);
        self.answer()
    }
}

type Run = fn(&mut RawClient, &str) -> (String, char);

#[test]
fn clients_hear_the_state_of_their_transaction() {
    let server = Server::start(2);
    let mut client = RawClient::connect(server.address);
    let ok = |state| (String::new(), state);
    let error = |code: &str, state| (code.to_string(), state);
    let table = "CREATE TABLE t (a int PRIMARY KEY)";
    assert_eq!(client.extended(table), ok('I'));
    let insert = "INSERT INTO t VALUES (1)";
    assert_eq!(client.extended(insert), ok('I'));

    for run in [RawClient::simple as Run, RawClient::extended] {
        assert_eq!(run(&mut client, "BEGIN"), ok('T'));
        assert_eq!(run(&mut client, insert), ok('T'));
        // The transaction is over, although its last statement failed.
        assert_eq!(run(&mut client, "COMMIT"), error("23505", 'I'));
        assert_eq!(run(&mut client, "SELECT 1/0"), error("22012", 'I'));

        assert_eq!(run(&mut client, "BEGIN"), ok('T'));
        assert_eq!(run(&mut client, "SELECT 1/0"), error("22012", 'E'));
        assert_eq!(run(&mut client, "SELECT 1"), error("25P02", 'E'));
        assert_eq!(run(&mut client, "COMMIT"), ok('I'));

        // Binds a statement that doesn't exist.
        assert_eq!(run(&mut client, "BEGIN"), ok('T'));
        assert_eq!(run(&mut client, "INSERT INTO t VALUES (2)"), ok('T'));
        client.send(Some(b'B'), b"\0nope\0\0\0\0\0\0\0");
        client.send(Some(b'S'), &[]);
        assert_eq!(client.answer(), error("26000", 'E'));
        assert_eq!(run(&mut client, "SELECT 1"), error("25P02", 'E'));
        assert_eq!(run(&mut client, "COMMIT"), ok('I'));
    }
    // Two format codes for three columns
    client.send(Some(b'P'), b"\0SELECT a, a, a FROM t\0\0\0");
    client.send(Some(b'B'), &[0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 0, 1]);
    client.send(Some(b'E'), &[0; 5]);
    client.send(Some(b'S'), &[]);
    assert_eq!(client.answer(), error("08P01", 'I'));
    assert_eq!(client.simple("SELECT 1"), ok('I'));
}

struct Process(Child, SocketAddr);

impl Process {
    fn start(dir: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_poneglyph"))
            .args(["--listen", "127.0.0.1:0", "--shards", "3"])
            .arg(dir)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let address = lines.find_map(|line| {
            let line = line.unwrap();
            line.strip_prefix("ready on ").map(|a| a.parse().unwrap())
        });
        Self(child, address.unwrap())
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn everything_is_there_after_the_server_was_killed() {
    let dir = TempDir::new().unwrap();
    let dir = dir.path().join("db");
    let server = Process::start(&dir);
    let client = connect(server.1).await;
    client.batch_execute(LEDGER).await.unwrap();
    client
        .batch_execute(
            "CREATE TABLE orders (id uuid PRIMARY KEY, transfer uuid NOT NULL, note varchar(9));
             CREATE TABLE more (a int CHECK (a <> 9), b int DEFAULT 5, PRIMARY KEY (b, a))",
        )
        .await
        .unwrap();
    // Rows of several tables in one transaction.
    client.batch_execute("BEGIN").await.unwrap();
    let id = post(&client, [&on_shard(1), &on_shard(2)], 12).await;
    let sql = "INSERT INTO orders VALUES ($1, $2, 'paid')";
    client.execute(sql, &[&Uuid::now_v7(), &id]).await.unwrap();
    client.batch_execute("COMMIT").await.unwrap();
    client
        .batch_execute("INSERT INTO more (a) VALUES (1), (2)")
        .await
        .unwrap();
    client
        .batch_execute("BEGIN; INSERT INTO more (a) VALUES (3)")
        .await
        .unwrap();
    drop(server); // kill -9

    let server = Process::start(&dir);
    let client = connect(server.1).await;
    let sql = "SELECT sum(amount), max(amount) FROM entries";
    assert_eq!(text(&client, sql).await.unwrap(), "0|12");
    let expected = format!("{id}|paid");
    assert_eq!(
        text(&client, "SELECT transfer, note FROM orders")
            .await
            .unwrap(),
        expected
    );
    assert_eq!(
        text(&client, "SELECT * FROM more ORDER BY a")
            .await
            .unwrap(),
        "1|5 2|5"
    );
    let (code, _) = failure(&client, "INSERT INTO more (a) VALUES (2)").await;
    assert_eq!(code, "23505");
    let (code, _) = failure(&client, "INSERT INTO more (a) VALUES (9)").await;
    assert_eq!(code, "23514");
    client
        .batch_execute("CREATE TABLE third (a int PRIMARY KEY)")
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO third VALUES (1)")
        .await
        .unwrap();
    assert_eq!(
        text(&client, "SELECT count(*) FROM more").await.unwrap(),
        "2"
    );
}

/// Clients send many statements without waiting, and some hang up before the answers. Each answer has
/// to be the one of its own statement, and what was confirmed must be there after a crash.
#[test]
fn answers_belong_to_their_statements_and_are_true_after_a_crash() {
    const CLIENTS: u32 = 8;
    const BATCH: u32 = 20;
    let dir = TempDir::new().unwrap();
    let dir = dir.path().join("db");
    let server = Process::start(&dir);
    let address = server.1;
    let mut client = RawClient::connect(address);
    client.simple("CREATE TABLE t (a int PRIMARY KEY)");
    let work = move |number: u32| {
        let mut client = RawClient::connect(address);
        let mut confirmed = Vec::new();
        for batch in 0.. {
            let first = number * 10_000_000 + batch * BATCH;
            let mut messages = Vec::new();
            for n in 0..BATCH {
                // Every fourth one repeats the one before, and fails.
                let key = first + n - u32::from(n % 4 == 3);
                let sql = format!("\0INSERT INTO t VALUES ({key}) RETURNING a\0\0\0");
                for (kind, body) in [
                    (b'P', sql.as_bytes()),
                    (b'B', &[0; 8]),
                    (b'E', &[0; 5]),
                    (b'S', &[]),
                ] {
                    messages.push(kind);
                    messages.extend((body.len() as u32 + 4).to_be_bytes());
                    messages.extend(body);
                }
            }
            if client.0.write_all(&messages).is_err() {
                return confirmed;
            }
            if batch % 5 == 4 {
                // Hangs up. Whether these were posted stays unknown.
                match RawClient::try_connect(address) {
                    Ok(new) => client = new,
                    Err(_) => return confirmed,
                }
                continue;
            }
            for n in 0..BATCH {
                let Ok((value, code, state)) = client.read_answer() else {
                    return confirmed;
                };
                let (key, expected) = match n % 4 {
                    3 => (String::new(), "23505"),
                    _ => ((first + n).to_string(), ""),
                };
                assert_eq!((value, &*code, state), (key, expected, 'I'));
                if n % 4 != 3 {
                    confirmed.push(first + n);
                }
            }
        }
        unreachable!()
    };
    let workers: Vec<_> = (0..CLIENTS)
        .map(|number| std::thread::spawn(move || work(number)))
        .collect();
    std::thread::sleep(Duration::from_secs(1));
    drop(server); // kill -9
    let confirmed: Vec<_> = workers.into_iter().map(|w| w.join()).collect();

    let server = Process::start(&dir);
    let mut client = RawClient::connect(server.1);
    let mut count = 0;
    for keys in confirmed {
        let keys = keys.expect("a client got a wrong answer");
        for keys in keys.chunks(500) {
            let list: Vec<_> = keys.iter().map(u32::to_string).collect();
            let sql = format!("SELECT count(*) FROM t WHERE a IN ({})\0", list.join(","));
            client.send(Some(b'Q'), sql.as_bytes());
            let (found, ..) = client.read_answer().unwrap();
            assert_eq!(found, keys.len().to_string());
            count += keys.len();
        }
    }
    assert!(count > 0);
}

/// Reading a very long statement takes a while, and must not take the threads of all others.
#[test]
fn large_statements_do_not_hold_up_others() {
    let server = Server::start(2);
    let address = server.address;
    let list = vec!["1"; 300_000].join(",");
    let large = Arc::new(format!("SELECT 1 WHERE 1 IN ({list})"));
    let working = Arc::new(());
    let threads = std::thread::available_parallelism().unwrap().get();
    // Prepared or not, there are more of them than the server has threads.
    let workers: Vec<_> = (0..2 * threads)
        .map(|n| {
            let (large, working) = (large.clone(), working.clone());
            std::thread::spawn(move || {
                let mut client = RawClient::connect(address);
                let run = [RawClient::simple as Run, RawClient::extended][n % 2];
                let answers = [(); 4].map(|_| run(&mut client, &large));
                drop(working);
                answers
            })
        })
        .collect();
    let still_working = Arc::downgrade(&working);
    drop(working);
    let mut client = RawClient::connect(address);
    client.simple("CREATE TABLE t (a int PRIMARY KEY)");
    let mut done = 0;
    while still_working.strong_count() > 0 {
        let sql = format!("INSERT INTO t VALUES ({done})");
        assert_eq!(client.extended(&sql), (String::new(), 'I'));
        done += 1;
    }
    for worker in workers {
        for answer in worker.join().unwrap() {
            assert_eq!(answer, (String::new(), 'I'));
        }
    }
    assert!(done >= 30, "only {done} small statements in all that time");
}

/// Applications read columns by these names. All of them are those of Postgres.
#[tokio::test]
async fn columns_have_the_names_of_postgres() {
    let server = Server::start(1);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b text, c numeric(6, 2))";
    client.batch_execute(sql).await.unwrap();
    for (sql, names) in [
        (
            "SELECT 1, a, t.b, lower(b), c::text, 1::bigint, (a), a + 1, 'x' AS \"Y z\" FROM t",
            "?column?|a|b|lower|c|int8|a|?column?|Y z",
        ),
        (
            "SELECT count(*), coalesce(1, 2), pg_catalog.upper('a'), current_database(), \
             current_catalog",
            "count|coalesce|upper|current_database|current_catalog",
        ),
        (
            "SELECT CASE WHEN true THEN 1 END, CASE WHEN true THEN 1 ELSE a END, (1::text), \
             true::boolean, 1::smallint, 1::int, 1::numeric, 'x'::varchar FROM t",
            "case|a|text|bool|int2|int4|numeric|varchar",
        ),
        (
            "SELECT uuid '01941f29-7c00-7aaa-bfff-ffffffffffff', timestamptz '2026-12-28', \
             now()::text, null::uuid, (CASE WHEN true THEN 1 END)::int8, *, t.* FROM t",
            "uuid|timestamptz|now|uuid|int8|a|b|c|a|b|c",
        ),
        (
            "SELECT (SELECT 1 AS one), (SELECT max(a) FROM t), (SELECT 1), EXISTS (SELECT 1), \
             NOT EXISTS (SELECT 1), 1 IN (SELECT 1), (SELECT a FROM t)::text, x.* \
             FROM (SELECT 1, a, a AS b, 2, a FROM t) x",
            "one|max|?column?|exists|?column?|?column?|a|?column?|a|b|?column?|a",
        ),
        (
            "INSERT INTO t VALUES (5, 'x', 2) RETURNING a, a + 1, t.b::varchar",
            "a|?column?|b",
        ),
    ] {
        let statement = client.prepare(sql).await.unwrap();
        let found: Vec<_> = statement.columns().iter().map(|c| c.name()).collect();
        assert_eq!(found.join("|"), names, "{sql}");
    }
}

/// The parts of messages that people need to find a mistake.
#[tokio::test]
async fn messages_say_what_is_wrong() {
    let server = Server::start(1);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int, b int, c text NOT NULL, PRIMARY KEY (a, b))";
    client.batch_execute(sql).await.unwrap();
    client
        .batch_execute("INSERT INTO t VALUES (1, 2, 'x')")
        .await
        .unwrap();
    for (sql, part) in [
        ("INSERT INTO t VALUES (1, 2, 'x')", "(a, b)=(1, 2)"),
        (
            "INSERT INTO t VALUES (1, 3, NULL)",
            "column \"c\" of relation \"t\"",
        ),
        ("INSERT INTO t VALUES (now(), 3, 'x')", "column \"a\""),
        ("SELECT true + 1", "boolean + integer"),
        ("SELECT lower(1)", "lower(integer)"),
        (
            "SELECT * FROM t(1, 'x')",
            "function t(1, 'x') does not exist",
        ),
        ("SELECT * FROM t, t x FOR UPDATE", "a statement of its own"),
        ("SELECT lower(NULL, 1.5)", "lower(unknown, numeric)"),
        ("TRUNCATE IF EXISTS t", "TRUNCATE"),
        ("UPDATE t SET a = 'x'", "integer"),
        ("UPDATE t SET a = now()", "column \"a\""),
        ("UPDATE t SET c = NULL", "column \"c\" of relation \"t\""),
        (
            "CREATE TABLE u (a int) PARTITION BY HASH (a)",
            "needs a primary key",
        ),
        ("CREATE TABLE u (a xml PRIMARY KEY)", "The types are"),
        ("BEGIN; SELECT * FROM u", "relation \"u\" does not exist"),
    ] {
        let error = client.batch_execute(sql).await.unwrap_err();
        let error = error.as_db_error().unwrap();
        let text = [Some(error.message()), error.detail(), error.hint()];
        let text = text.into_iter().flatten().collect::<Vec<_>>().join("\n");
        assert!(text.contains(part), "{sql}: {text}");
    }
    // A hint about tables that wait for a commit would be wrong here.
    let error = client.batch_execute("ROLLBACK; BEGIN; SELECT * FROM u");
    let error = error.await.unwrap_err();
    assert_eq!(error.as_db_error().unwrap().hint(), None);
    client.batch_execute("ROLLBACK").await.unwrap();
    let error = client.batch_execute("DROP VIEW t").await.unwrap_err();
    assert_eq!(error.as_db_error().unwrap().hint(), None);
}

/// Changes a row in a transaction, while somebody else changes it before the COMMIT.
#[tokio::test]
async fn changes_of_the_same_row_do_not_get_lost() {
    let server = Server::start(3);
    let (a, b) = (server.connect().await, server.connect().await);
    let run = async |client: &Client, sql: &str| client.batch_execute(sql).await.expect(sql);
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b int NOT NULL, c varchar(3))";
    run(&a, sql).await;
    let rows = async || text(&a, "SELECT a, b FROM t ORDER BY a").await.unwrap();
    let reset = "DELETE FROM t; INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'x')";
    run(&a, reset).await;

    // The transaction does the same as if it had started after the other one.
    for (change, other, after) in [
        (
            "UPDATE t SET b = b + 1",
            "UPDATE t SET b = 5 WHERE a = 2",
            "1|11 2|6",
        ),
        (
            "UPDATE t SET b = b * 2 WHERE a = 2 AND b >= 3; UPDATE t SET b = b + 1 WHERE a = 2",
            "UPDATE t SET b = b - 15 WHERE a = 2",
            "1|10 2|11",
        ),
        (
            "DELETE FROM t WHERE a = 1",
            "UPDATE t SET b = 5 WHERE a = 1",
            "2|20",
        ),
        (
            "UPDATE t SET b = b + 1 WHERE a = 1; DELETE FROM t WHERE b = 11",
            "UPDATE t SET b = 10, c = 'y' WHERE a = 1",
            "2|20",
        ),
        (
            "UPDATE t SET b = b + 1 WHERE a = 2",
            "DELETE FROM t WHERE a = 2; INSERT INTO t VALUES (2, 7)",
            "1|10 2|8",
        ),
        // It has read other rows only.
        (
            "UPDATE t SET b = b + 1 WHERE a = 2; SELECT b FROM t WHERE a = 1",
            "UPDATE t SET b = 0",
            "1|0 2|1",
        ),
    ] {
        run(&a, "BEGIN").await;
        run(&a, change).await;
        run(&b, other).await;
        run(&a, "COMMIT").await;
        assert_eq!(rows().await, after, "{change}");
        run(&a, reset).await;
    }

    // Here the client has been told something that is wrong now, or the change isn't possible any more.
    for (change, other, after) in [
        (
            "UPDATE t SET b = b - 15 WHERE a = 2 AND b >= 15",
            "UPDATE t SET b = 14 WHERE a = 2",
            "1|10 2|14",
        ),
        (
            "DELETE FROM t WHERE b = 10",
            "UPDATE t SET b = 11 WHERE a = 1",
            "1|11 2|20",
        ),
        (
            "UPDATE t SET b = 100 / (b - 5) WHERE a = 1",
            "UPDATE t SET b = 5 WHERE a = 1",
            "1|5 2|20",
        ),
        (
            "UPDATE t SET c = c || 'yz' WHERE a = 1",
            "UPDATE t SET c = 'xx' WHERE a = 1",
            "1|10 2|20",
        ),
        (
            "UPDATE t SET a = 3 WHERE a = 2",
            "DELETE FROM t WHERE a = 2",
            "1|10",
        ),
        ("UPDATE t SET b = 0", "DELETE FROM t WHERE a = 2", "1|10"),
        (
            "UPDATE t SET b = b + 1 WHERE a = 1 RETURNING b",
            "UPDATE t SET b = 5 WHERE a = 1",
            "1|5 2|20",
        ),
        (
            "UPDATE t SET b = b + 1 WHERE a = 1; SELECT b FROM t WHERE a = 1",
            "UPDATE t SET b = 5 WHERE a = 1",
            "1|5 2|20",
        ),
        (
            "UPDATE t SET b = b + 1 WHERE a = 1; SELECT count(*) FROM t WHERE b = 11",
            "UPDATE t SET b = 5 WHERE a = 1",
            "1|5 2|20",
        ),
        (
            "UPDATE t SET b = b + 1; SELECT x.a FROM t x JOIN t y ON x.b = y.a",
            "UPDATE t SET b = 1 WHERE a = 2",
            "1|10 2|1",
        ),
        (
            "UPDATE t SET b = t.b + 1 FROM t o WHERE o.a = 2 AND t.a = 1",
            "UPDATE t SET b = 5 WHERE a = 1",
            "1|5 2|20",
        ),
        (
            "DELETE FROM t USING t o WHERE o.a = 2 AND t.a = 1",
            "UPDATE t SET b = 5 WHERE a = 1",
            "1|5 2|20",
        ),
        // The second one left this row alone, and wouldn't now.
        (
            "UPDATE t SET b = b + 1 WHERE a = 1; DELETE FROM t WHERE b = 6",
            "UPDATE t SET b = 5 WHERE a = 1",
            "1|5 2|20",
        ),
        (
            "DELETE FROM t WHERE a = 1; INSERT INTO t VALUES (1, 0)",
            "UPDATE t SET b = 5 WHERE a = 1",
            "1|5 2|20",
        ),
    ] {
        run(&a, "BEGIN").await;
        run(&a, change).await;
        run(&b, other).await;
        let (code, message) = failure(&a, "COMMIT").await;
        assert_eq!(code, "40001", "{change}: {message}");
        assert!(message.contains("\"t\" (a)=("), "{message}");
        assert_eq!(rows().await, after, "{change}");
        run(&a, reset).await;
    }

    // Changes of other rows are no problem.
    run(&a, "BEGIN; UPDATE t SET b = b + 1 WHERE a = 1").await;
    run(&b, "UPDATE t SET b = b + 1 WHERE a = 2").await;
    run(&a, "COMMIT").await;
    assert_eq!(rows().await, "1|11 2|21");

    // A key that seemed to be free, for a row that is gone again.
    run(
        &a,
        "BEGIN; INSERT INTO t VALUES (2, 0); DELETE FROM t WHERE a = 2",
    )
    .await;
    let (code, message) = failure(&a, "COMMIT").await;
    assert_eq!(code, "23505", "{message}");
    run(
        &a,
        "BEGIN; INSERT INTO t VALUES (3, 0); DELETE FROM t WHERE a = 3",
    )
    .await;
    run(&a, "COMMIT").await;
    assert_eq!(rows().await, "1|11 2|21");

    let sql = "UPDATE t SET b = 7; UPDATE t SET b = b + a; DELETE FROM t WHERE b = 8";
    run(&a, sql).await;
    assert_eq!(rows().await, "2|9");
    let sql = "UPDATE t SET b = $1 WHERE a = $2 RETURNING b + $1";
    let found = a.query(sql, &[&30i32, &2i32]).await.unwrap();
    assert_eq!(found[0].get::<_, i32>(0), 60);
    let sql = "UPDATE t SET b = b + $1";
    assert_eq!(a.execute(sql, &[&1i32]).await.unwrap(), 1);
    assert_eq!(rows().await, "2|31");
}

/// Every transaction changes the same row, and others on all shards. None of them has to be sent again.
#[tokio::test(flavor = "multi_thread")]
async fn many_clients_can_change_one_row() {
    const CLIENTS: usize = 8;
    const ROUNDS: usize = 50;
    let server = Server::start(4);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b numeric(9, 2), n int); \
               CREATE TABLE entries (a int, client int, round int, PRIMARY KEY (a, client, round))";
    client.batch_execute(sql).await.unwrap();
    for a in 0..=CLIENTS {
        let sql = format!("INSERT INTO t VALUES ({a}, 1000, 0)");
        client.batch_execute(&sql).await.unwrap();
    }
    let work = (1..=CLIENTS).map(async |a| {
        let client = server.connect().await;
        for round in 0..ROUNDS {
            let sql = format!(
                "BEGIN; INSERT INTO entries VALUES (0, {a}, {round}), ({a}, {a}, {round}); \
                 UPDATE t SET b = b - 0.25, n = n + 1 WHERE a = {a} AND b >= 0.25; \
                 UPDATE t SET b = b + 0.25, n = n + 1 WHERE a = 0; COMMIT"
            );
            client.batch_execute(&sql).await.unwrap();
        }
    });
    futures::future::join_all(work).await;
    let all = CLIENTS * ROUNDS;
    let sql = "SELECT b, n FROM t WHERE a = 0";
    let expected = format!("{}.00|{all}", 1000 + all / 4);
    assert_eq!(text(&client, sql).await.unwrap(), expected);
    let sql = "SELECT sum(b), sum(n) FROM t";
    let expected = format!("{}.00|{}", 1000 * (CLIENTS + 1), 2 * all);
    assert_eq!(text(&client, sql).await.unwrap(), expected);
    let sql = "SELECT count(*) FROM entries";
    assert_eq!(text(&client, sql).await.unwrap(), (2 * all).to_string());
}

/// Many transactions add to the same rows in different ways, while others replace or read them.
#[tokio::test(flavor = "multi_thread")]
async fn additions_and_other_changes_of_a_row_mix() {
    const ROUNDS: usize = 200;
    let server = Server::start(4);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b numeric(9, 2) NOT NULL, n int, note text); \
               INSERT INTO t VALUES (1, 100, 0, ''), (2, 100, 0, ''), (3, 100, 0, ''), (4, 100, 0, '')";
    client.batch_execute(sql).await.unwrap();
    let add = async |i: usize| {
        let client = server.connect().await;
        for round in 0..ROUNDS {
            // The amounts add up to 0.
            let (one, other) = ((i + round) % 4 + 1, (i + round * 3 + 2) % 4 + 1);
            let sql = match round % 3 {
                0 => "UPDATE t SET b = b + CASE a WHEN 1 THEN -0.5 WHEN 2 THEN 1 ELSE -0.25 END, \
                      n = n + 1 WHERE a IN (4, 1, 3, 2) AND b > -100000"
                    .into(),
                _ if one == other => continue,
                1 => format!(
                    "BEGIN; UPDATE t SET b = b - 0.75, n = n + 2 WHERE a = {one}; \
                     UPDATE t SET n = 2 + n, b = 0.75 + b WHERE a = {other}; COMMIT"
                ),
                _ => format!(
                    "BEGIN; UPDATE t SET b = b - 0.75 WHERE a = {one}; \
                     UPDATE t SET b = b + 1 WHERE a = {other}; \
                     UPDATE t SET b = b - 0.25, n = n + 4 WHERE a = {other} AND b IS NOT NULL; COMMIT"
                ),
            };
            client.batch_execute(&sql).await.unwrap();
        }
    };
    // The shard can't do these together with others, but they still get their turn.
    let replace = async || {
        let client = server.connect().await;
        for round in 0..ROUNDS {
            let a = round % 4 + 1;
            let sql = format!(
                "BEGIN; UPDATE t SET b = b * 1, n = n + 4, note = '{round}' WHERE a = {a}; \
                 UPDATE t SET note = note || '' WHERE a = {}; COMMIT",
                a % 4 + 1
            );
            client.batch_execute(&sql).await.unwrap();
        }
    };
    // This one is told what comes out, so nobody else must have changed the row since.
    let returning = async || {
        let client = server.connect().await;
        let mut done = 0;
        for round in 0..ROUNDS {
            // Finds the row alone, or together with the others of its shard.
            let filter = if round % 2 == 0 { "" } else { "+ 0" };
            let a = round % 4 + 1;
            let sql =
                format!("BEGIN; UPDATE t SET n = n + 4 WHERE a {filter} = {a} RETURNING n; COMMIT");
            match client.batch_execute(&sql).await {
                Ok(()) => done += 1,
                Err(e) => {
                    assert_eq!(e.code().unwrap().code(), "40001", "{e}");
                    client.batch_execute("ROLLBACK").await.unwrap();
                }
            }
        }
        done
    };
    let read = async || {
        let client = server.connect().await;
        let mut last = 0;
        for _ in 0..ROUNDS {
            let sql = "SELECT sum(b), sum(n) FROM t";
            let row = text(&client, sql).await.unwrap();
            let (sum, n) = row.split_once('|').unwrap();
            assert_eq!(sum, "400.00");
            let n: i64 = n.parse().unwrap();
            assert!(n >= last && n % 4 == 0, "{last}, then {n}");
            last = n;
        }
    };
    let adders = futures::future::join_all((0..6).map(add));
    let (_, (), done, ()) = futures::join!(adders, replace(), returning(), read());
    let clients_rounds = (0..6).flat_map(|i| (0..ROUNDS).map(move |round| (i, round)));
    let made = clients_rounds
        .filter(|(i, round)| round % 3 == 0 || (i + round) % 4 != (i + round * 3 + 2) % 4);
    let expected = 4 * (made.count() + ROUNDS + done);
    let sql = "SELECT sum(b), sum(n) FROM t";
    let found = text(&client, sql).await.unwrap();
    assert_eq!(found, format!("400.00|{expected}"));
}

/// An amount that is spent by many at once is spent only as often as it is there.
#[tokio::test(flavor = "multi_thread")]
async fn a_condition_of_an_update_holds_at_the_commit() {
    let server = Server::start(2);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b int); INSERT INTO t VALUES (1, 100), (2, 0)";
    client.batch_execute(sql).await.unwrap();
    let work = (0..8).map(async |_| {
        let client = server.connect().await;
        let mut spent = 0;
        loop {
            client.batch_execute("BEGIN").await.unwrap();
            let sql = "UPDATE t SET b = b - 3 WHERE a = 1 AND b >= 3";
            if client.execute(sql, &[]).await.unwrap() == 0 {
                client.batch_execute("ROLLBACK").await.unwrap();
                return spent;
            }
            let sql = "UPDATE t SET b = b + 3 WHERE a = 2; COMMIT";
            match client.batch_execute(sql).await {
                Ok(()) => spent += 3,
                Err(e) => assert_eq!(e.code().unwrap().code(), "40001", "{e}"),
            }
        }
    });
    let spent: i32 = futures::future::join_all(work).await.iter().sum();
    assert_eq!(spent, 99);
    let sql = "SELECT a, b FROM t ORDER BY a";
    assert_eq!(text(&client, sql).await.unwrap(), "1|1 2|99");
}

/// Payments and reservations of the same account, on several shards, never take more than there is.
#[tokio::test(flavor = "multi_thread")]
async fn a_check_holds_whatever_many_clients_do() {
    let server = Server::start(3);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b bigint NOT NULL, held bigint NOT NULL,
                   CONSTRAINT enough CHECK (b - held >= 0), CHECK (held >= 0));
               INSERT INTO t VALUES (1, 300, 0), (2, 0, 0), (3, 0, 0), (4, 0, 0)";
    client.batch_execute(sql).await.unwrap();
    let work = (0..12).map(async |n| {
        let client = server.connect().await;
        let (mut spent, mut held, mut refused) = (0, 0, 0);
        while refused < 3 {
            let to = 2 + n % 3;
            let (change, amount) = if n % 4 == 0 {
                ("held = held + 2", 0)
            } else {
                ("b = b - 3", 3)
            };
            let sql = format!(
                "BEGIN; UPDATE t SET {change} WHERE a = 1;
                 UPDATE t SET b = b + {amount} WHERE a = {to}; COMMIT"
            );
            match client.batch_execute(&sql).await {
                Ok(()) if amount == 0 => held += 2,
                Ok(()) => spent += amount,
                Err(e) => {
                    let e = e.as_db_error().unwrap();
                    match e.code().code() {
                        // Somebody else was faster.
                        "40001" => {}
                        "23514" => {
                            assert!(e.message().contains("\"enough\""), "{e}");
                            refused += 1;
                        }
                        _ => panic!("{e}"),
                    }
                    client.batch_execute("ROLLBACK").await.unwrap();
                }
            }
        }
        (spent, held)
    });
    let done = futures::future::join_all(work).await;
    let spent: i64 = done.iter().map(|(spent, _)| *spent).sum();
    let held: i64 = done.iter().map(|(_, held)| *held).sum();
    assert!(spent > 0 && held > 0, "{spent} and {held}");
    let left = 300 - spent - held;
    assert!((0..3).contains(&left), "{left} are left");
    let sql = "SELECT b, held FROM t WHERE a = 1";
    let expected = format!("{}|{held}", 300 - spent);
    assert_eq!(text(&client, sql).await.unwrap(), expected);
    let sql = "SELECT sum(b) FROM t WHERE a > 1";
    assert_eq!(text(&client, sql).await.unwrap(), spent.to_string());
}

/// Many clients book payments and add them to totals that may not be there yet, on several shards.
#[tokio::test(flavor = "multi_thread")]
async fn totals_are_made_and_added_to_by_many_clients() {
    const ROUNDS: i64 = 60;
    const CLIENTS: i64 = 12;
    let server = Server::start(4);
    let client = server.connect().await;
    let sql = "CREATE TABLE payments (id bigint PRIMARY KEY, account int, day int, amount bigint);
               CREATE TABLE totals (account int, day int, total bigint NOT NULL,
                   payments int NOT NULL DEFAULT 1, note text, PRIMARY KEY (account, day))";
    client.batch_execute(sql).await.unwrap();
    let work = (0..CLIENTS).map(async |n| {
        let client = server.connect().await;
        for round in 0..ROUNDS {
            // All of them come to a new day at about the same time.
            let (id, day, amount) = (n * ROUNDS + round, round / 4, n + 1);
            let total = |account, amount, more: &str| {
                format!(
                    "INSERT INTO totals VALUES ({account}, {day}, {amount})
                     ON CONFLICT (account, day) DO UPDATE SET total = totals.total + excluded.total,
                     payments = totals.payments + 1{more}"
                )
            };
            // The last one isn't only an addition.
            let note = if n % 4 == 0 { ", note = 'again'" } else { "" };
            let sql = format!(
                "BEGIN; INSERT INTO payments VALUES ({id}, 1, {day}, {amount}); {}; {}; COMMIT",
                total(1, amount, note),
                total(2 + n % 3, -amount, ""),
            );
            // None of them has to try again.
            client.batch_execute(&sql).await.unwrap();
            // Neither has a statement by itself, even if it needs the row that it has seen.
            let sql = total(9, 1, "") + " RETURNING total";
            let mine: i64 = client.query_one(&sql, &[]).await.unwrap().get(0);
            assert!((1..=4 * CLIENTS).contains(&mine), "{mine}");
        }
    });
    futures::future::join_all(work).await;
    let ask = async |sql: &str| text(&client, sql).await.unwrap();
    let totals =
        ask("SELECT day, total, payments FROM totals WHERE account = 1 ORDER BY day").await;
    let sql = "SELECT day, sum(amount), count(*) FROM payments GROUP BY day ORDER BY day";
    assert_eq!(totals, ask(sql).await);
    let sql = "SELECT sum(total), sum(payments) FROM totals WHERE account < 9";
    assert_eq!(ask(sql).await, format!("0|{}", 2 * CLIENTS * ROUNDS));
    let sql = "SELECT min(total), max(total), count(*) FROM totals WHERE account = 9";
    let each = 4 * CLIENTS;
    assert_eq!(ask(sql).await, format!("{each}|{each}|{}", ROUNDS / 4));
}

/// Others delete a row and make it again, while many add to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_comes_and_goes_can_be_added_to() {
    const ROUNDS: i64 = 200;
    let server = Server::start(3);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, n bigint NOT NULL); INSERT INTO t VALUES (0, 0)";
    client.batch_execute(sql).await.unwrap();
    let add = (0..6).map(async |_| {
        let client = server.connect().await;
        for round in 0..ROUNDS {
            let a = 1 + round % 3;
            let sql = format!(
                "INSERT INTO t VALUES ({a}, 1), (0, 1) ON CONFLICT (a) DO UPDATE SET n = t.n + excluded.n"
            );
            assert_eq!(client.execute(&sql, &[]).await.unwrap(), 2);
        }
    });
    // Moves what has come together elsewhere.
    let take = async || {
        let client = server.connect().await;
        let mut taken = 0;
        // Where there is no row yet, this is quick, and on a busy machine it can be over before the first one comes.
        for round in 0..100 * ROUNDS {
            if round >= ROUNDS && taken > 0 {
                break;
            }
            let sql = format!("DELETE FROM t WHERE a = {} RETURNING n", 1 + round % 3);
            let row = client.query_opt(&sql, &[]).await.unwrap();
            taken += row.map_or(0, |row| row.get::<_, i64>(0));
        }
        taken
    };
    let (_, taken) = futures::join!(futures::future::join_all(add), take());
    assert!(taken > 0);
    let sql = "SELECT coalesce(sum(n), 0) FROM t WHERE a > 0";
    let left: i64 = text(&client, sql).await.unwrap().parse().unwrap();
    assert_eq!(taken + left, 6 * ROUNDS);
    let all = text(&client, "SELECT n FROM t WHERE a = 0").await.unwrap();
    assert_eq!(all, (6 * ROUNDS).to_string());
}

/// Two clients may take from either of two rows as long as there is enough on both together. Each of them
/// changes only one row and relies on the other.
#[tokio::test(flavor = "multi_thread")]
async fn what_was_read_for_update_is_still_so_at_the_commit() {
    let server = Server::start(3);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b int NOT NULL)";
    client.batch_execute(sql).await.unwrap();
    let mut both_made = [0; 2];
    for (i, lock) in ["", " FOR UPDATE"].into_iter().enumerate() {
        for round in 0..100 {
            let (one, other) = (2 * (round + 100 * i), 2 * (round + 100 * i) + 1);
            let sql = format!("INSERT INTO t VALUES ({one}, 50), ({other}, 50)");
            client.batch_execute(&sql).await.unwrap();
            let both_have_read = tokio::sync::Barrier::new(2);
            let take = async |from: usize| {
                let client = server.connect().await;
                client.batch_execute("BEGIN").await.unwrap();
                let sql = format!("SELECT b FROM t WHERE a IN ({one}, {other}){lock}");
                let rows = client.query(&sql, &[]).await.unwrap();
                let there: i32 = rows.iter().map(|row| row.get::<_, i32>(0)).sum();
                assert_eq!(there, 100);
                both_have_read.wait().await;
                let sql = format!("UPDATE t SET b = b - 80 WHERE a = {from}; COMMIT");
                if let Err(e) = client.batch_execute(&sql).await {
                    assert_eq!(e.code().unwrap().code(), "40001", "{e}");
                }
            };
            tokio::join!(take(one), take(other));
            let sql = format!("SELECT sum(b) FROM t WHERE a IN ({one}, {other})");
            match &*text(&client, &sql).await.unwrap() {
                "20" => {}
                "-60" => both_made[i] += 1,
                "100" => assert_eq!(i, 1, "nobody had a reason to fail"),
                other => panic!("{other} are left"),
            }
        }
    }
    assert_eq!(both_made, [100, 0]);
}

/// The rule was met when the statement ran, but not any more at the COMMIT.
#[tokio::test(flavor = "multi_thread")]
async fn a_check_is_made_again_at_the_commit() {
    let server = Server::start(2);
    let (a, b) = (server.connect().await, server.connect().await);
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b int CHECK (b >= 0), c text);
               INSERT INTO t VALUES (1, 10, 'x'), (2, 10, 'x')";
    a.batch_execute(sql).await.unwrap();
    // The second one isn't only an addition.
    for change in ["b = b - 8", "b = b - 8, c = 'y'"] {
        a.batch_execute("UPDATE t SET b = 10").await.unwrap();
        let sql = format!("BEGIN; UPDATE t SET {change}");
        a.batch_execute(&sql).await.unwrap();
        let sql = "UPDATE t SET b = 5 WHERE a = 2";
        b.batch_execute(sql).await.unwrap();
        assert_eq!(failure(&a, "COMMIT").await.0, "40001");
        // The next try finds out why.
        let (code, message) = failure(&a, &sql.replace('5', "-5")).await;
        assert_eq!(code, "23514");
        assert_eq!(
            message,
            "new row for relation \"t\" violates check constraint \"t_b_check\""
        );
        let rows = text(&a, "SELECT a, b, c FROM t ORDER BY a").await.unwrap();
        assert_eq!(rows, "1|10|x 2|5|x");
    }
}

/// A row that gets much larger before the COMMIT doesn't cost the server much.
#[tokio::test]
async fn an_update_of_a_row_that_has_grown_stays_cheap() {
    let server = Server::start(1);
    let (a, b) = (server.connect().await, server.connect().await);
    let sql = "CREATE TABLE t (a int PRIMARY KEY, c text); INSERT INTO t VALUES (1, '')";
    a.batch_execute(sql).await.unwrap();
    let many = "UPDATE t SET c = c || c; ".repeat(200);
    a.batch_execute(&format!("BEGIN; {many}")).await.unwrap();
    b.batch_execute("UPDATE t SET c = 'x'").await.unwrap();
    let (code, message) = failure(&a, "COMMIT").await;
    assert_eq!(code, "40001", "{message}");
    assert_eq!(text(&a, "SELECT c FROM t").await.unwrap(), "x");
}

/// The shards must not find a transaction too much work that the session has left to them. Otherwise it could
/// never be committed.
#[tokio::test(flavor = "multi_thread")]
async fn one_row_can_be_changed_thousands_of_times_in_a_transaction() {
    let server = Server::start(1);
    let client = server.connect().await;
    let columns: Vec<_> = (0..40).map(|i| format!("c{i} int")).collect();
    let sql = format!("CREATE TABLE t (a int PRIMARY KEY, {})", columns.join(", "));
    client.batch_execute(&sql).await.unwrap();
    let sql = "INSERT INTO t (a, c0) VALUES (1, 0)";
    client.batch_execute(sql).await.unwrap();
    let many = "UPDATE t SET c0 = c0 + 1; ".repeat(4_000);
    let sql = format!("BEGIN; {many}COMMIT");
    client.batch_execute(&sql).await.unwrap();
    assert_eq!(text(&client, "SELECT c0 FROM t").await.unwrap(), "4000");
}

/// Each column that an expression names costs as much as its value is long, also if little comes out.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_expression_about_a_row_that_has_grown_stays_cheap() {
    let server = Server::start(1);
    let (a, b) = (server.connect().await, server.connect().await);
    let sql = "CREATE TABLE t (a int PRIMARY KEY, n int, c text); INSERT INTO t VALUES (1, 0, '')";
    a.batch_execute(sql).await.unwrap();
    let sum = vec!["c"; 900].join(" || ");
    let sql = format!("BEGIN; UPDATE t SET n = length({sum})");
    a.batch_execute(&sql).await.unwrap();
    let long = "x".repeat(500_000);
    let sql = format!("UPDATE t SET c = '{long}'");
    b.batch_execute(&sql).await.unwrap();
    let started = Instant::now();
    let (code, message) = failure(&a, "COMMIT").await;
    assert_eq!(code, "40001", "{message}");
    // All of it would copy 200 GB.
    assert!(started.elapsed() < Duration::from_secs(5));
}

/// More than the shards should do at the commit, so the rows go there as they were computed.
#[tokio::test]
async fn very_long_updates_work_too() {
    let server = Server::start(1);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b int, c text)";
    client.batch_execute(sql).await.unwrap();
    let rows: Vec<_> = (0..1000).map(|a| format!("({a}, 0, '')")).collect();
    let sql = format!("INSERT INTO t VALUES {}", rows.join(", "));
    client.batch_execute(&sql).await.unwrap();
    let list: Vec<_> = (0..4000).map(|a| a.to_string()).collect();
    let sql = format!("UPDATE t SET b = b + 1 WHERE a IN ({})", list.join(", "));
    client.batch_execute(&sql).await.unwrap();
    let many = format!("BEGIN; {}COMMIT", "UPDATE t SET b = b + 1; ".repeat(100));
    client.batch_execute(&many).await.unwrap();
    let long = "x".repeat(50_000);
    let sql = format!("UPDATE t SET c = c || '{long}', b = b + 1 WHERE a < 260");
    client.batch_execute(&sql).await.unwrap();
    // Too large only together with what is there.
    let sql = format!("UPDATE t SET c = c || '{long}' WHERE a < 260");
    let (code, _) = failure(&client, &sql).await;
    assert_eq!(code, "54000");
    let sql = "SELECT b, length(c), count(*) FROM t GROUP BY b, length(c) ORDER BY b";
    assert_eq!(text(&client, sql).await.unwrap(), "101|0|740 102|50000|260");
}

/// Clients move amounts between rows of an ordinary table, while others add all of them up.
#[tokio::test]
async fn readers_see_all_of_a_change_or_nothing() {
    const ROWS: usize = 12;
    let server = Server::start(4);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b int, moves int)";
    client.batch_execute(sql).await.unwrap();
    for a in 0..ROWS {
        let sql = format!("INSERT INTO t VALUES ({a}, 100, 0)");
        client.batch_execute(&sql).await.unwrap();
    }
    let reads = std::cell::Cell::new(0);
    let writers = (0..6).map(async |n: usize| {
        let client = server.connect().await;
        let mut done = 0;
        for round in 0..6_000 {
            if round >= 60 && reads.get() > 10 {
                break; // On a busy machine, the reader needs longer.
            }
            let from = (n + round) * 5 % ROWS;
            let to = (n * 7 + round * round) % ROWS;
            let list = format!("IN ({from}, {to})");
            // By itself, a statement tries again until it works. A transaction doesn't.
            let sql = match round % 3 {
                _ if from == to => continue,
                0 => format!(
                    "UPDATE t SET moves = moves + 1, b = b + CASE a WHEN {to} THEN 1 ELSE -1 END \
                     WHERE a {list}"
                ),
                // The two rows get each other's amounts, and new keys for a moment.
                1 => {
                    format!("UPDATE t SET a = {from} + {to} - a, moves = moves + 1 WHERE a {list}")
                }
                _ => format!(
                    "BEGIN; UPDATE t SET b = b - 1, moves = moves + 1 WHERE a = {from}; \
                     UPDATE t SET b = b + 1, moves = moves + 1 WHERE a = {to}; COMMIT"
                ),
            };
            match client.batch_execute(&sql).await {
                Ok(()) => done += 2,
                Err(e) => {
                    assert_eq!(e.code().unwrap().code(), "40001", "{sql}: {e}");
                    assert!(sql.starts_with("BEGIN"), "{sql}");
                    let _ = client.batch_execute("ROLLBACK").await;
                }
            }
        }
        done
    });
    let is_over = std::cell::Cell::new(false);
    let reader = async {
        let client = server.connect().await;
        while !is_over.get() {
            let sql = "SELECT count(*), sum(b) FROM t";
            assert_eq!(text(&client, sql).await.unwrap(), "12|1200");
            let sql = "SELECT count(*), sum(y.b) FROM t x JOIN t y ON x.a = y.a AND x.b = y.b";
            assert_eq!(text(&client, sql).await.unwrap(), "12|1200");
            let sql = "SELECT count(*), (SELECT sum(b) FROM t), sum(y.b) = (SELECT sum(b) FROM t)
                       FROM (SELECT a, b FROM t ORDER BY b LIMIT 100) y
                       WHERE b IN (SELECT b FROM t)";
            assert_eq!(text(&client, sql).await.unwrap(), "12|1200|t");
            reads.set(reads.get() + 1);
        }
    };
    let writers = async {
        let done: i32 = futures::future::join_all(writers).await.iter().sum();
        is_over.set(true);
        done
    };
    let (done, ()) = tokio::join!(writers, reader);
    let reads = reads.get();
    assert!(reads > 10 && done > 100, "{reads} reads, {done} changes");
    let sql = "SELECT sum(moves) FROM t";
    assert_eq!(text(&client, sql).await.unwrap(), done.to_string());
}

/// A server that collected all the rows first could run out of memory.
#[tokio::test]
async fn a_change_of_too_many_rows_stops_at_once() {
    let server = Server::start(3);
    let client = server.connect().await;
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b int)";
    client.batch_execute(sql).await.unwrap();
    for first in [0, 260_000] {
        let last = first + 259_999;
        let sql = format!("INSERT INTO t SELECT n, 1 FROM generate_series({first}, {last}) n");
        client.batch_execute(&sql).await.unwrap();
    }
    for sql in ["UPDATE t SET b = 2", "DELETE FROM t"] {
        assert_eq!(failure(&client, sql).await.0, "54000");
        // Not only at the COMMIT.
        client.batch_execute("BEGIN").await.unwrap();
        assert_eq!(failure(&client, sql).await.0, "54000");
        client.batch_execute("ROLLBACK").await.unwrap();
    }
    let sql = "UPDATE t SET b = 2 WHERE a % 10 = 0";
    assert_eq!(client.execute(sql, &[]).await.unwrap(), 52_000);
    let sql = "SELECT count(*), sum(b) FROM t";
    assert_eq!(text(&client, sql).await.unwrap(), "520000|572000");
}

/// Each of these queries reads so many rows that it pauses many times. In between, everything that it
/// reads changes.
#[tokio::test(flavor = "multi_thread")]
async fn large_reads_see_one_time_while_everything_changes() {
    const ROWS: i64 = 40_000;
    const PURSES: i64 = 10;
    const CLIENTS: i64 = 4;
    for shards in [1, 3] {
        let server = Server::start(shards);
        let client = server.connect().await;
        let sql = "CREATE TABLE purses (id int PRIMARY KEY, n int)";
        client.batch_execute(sql).await.unwrap();
        for first in (0..ROWS).step_by(4_000) {
            let rows: Vec<_> = (first..first + 4_000)
                .map(|id| format!("({id}, 100)"))
                .collect();
            let sql = format!("INSERT INTO purses VALUES {}", rows.join(", "));
            client.batch_execute(&sql).await.unwrap();
        }
        client.batch_execute(LEDGER).await.unwrap();
        let (payer, bank) = (on_shard(1), on_shard(2));
        // So that this account's history is long.
        for _ in 0..30 {
            let ids: Vec<_> = (0..1_000).map(|_| Uuid::now_v7()).collect();
            let transfers = ids
                .iter()
                .map(|id| format!("('{id}', '{payer}', '{bank}', 1)"));
            let entries = ids
                .iter()
                .map(|id| format!("('{payer}', '{id}', -1), ('{bank}', '{id}', 1)"));
            let sql = format!(
                "INSERT INTO transfers VALUES {}; INSERT INTO entries VALUES {}",
                transfers.collect::<Vec<_>>().join(", "),
                entries.collect::<Vec<_>>().join(", ")
            );
            client.batch_execute(&sql).await.unwrap();
        }

        let is_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut workers = Vec::new();
        for number in 0..CLIENTS {
            let mut client = server.connect().await;
            let is_done = is_done.clone();
            workers.push(tokio::spawn(async move {
                let mut changes = 0;
                while !is_done.load(std::sync::atomic::Ordering::Relaxed) {
                    // Each client has its own rows, spread over the whole table.
                    let first = (changes % (ROWS / CLIENTS / PURSES)) * CLIENTS * PURSES + number;
                    let second = first + CLIENTS * (1 + changes % (PURSES - 1));
                    let both = client.transaction().await.unwrap();
                    for (id, by) in [(first, -1), (second, 1)] {
                        let sql = format!("UPDATE purses SET n = n + {by} WHERE id = {id}");
                        both.batch_execute(&sql).await.unwrap();
                    }
                    // Two transfers at once, so there is never an odd number of them.
                    for _ in 0..2 {
                        post(&both, [&payer, &bank], 1).await;
                    }
                    both.commit().await.unwrap();
                    changes += 1;
                }
                changes
            }));
        }
        let mut last = 0;
        for _ in 0..20 {
            let sql = "SELECT count(*), sum(n) FROM purses";
            let want = format!("{ROWS}|{}", ROWS * 100);
            assert_eq!(text(&client, sql).await.unwrap(), want);
            let sql = "SELECT sum(amount) FROM entries";
            assert_eq!(text(&client, sql).await.unwrap(), "0");
            for sql in [
                "SELECT count(*) FROM transfers".to_string(),
                format!("SELECT count(*) FROM entries WHERE account = '{payer}'"),
                format!("SELECT count(*) FROM entries WHERE account = '{bank}'"),
            ] {
                let count: u64 = text(&client, &sql).await.unwrap().parse().unwrap();
                assert!(
                    count >= last && count.is_multiple_of(2),
                    "{count} after {last}: {sql}"
                );
                last = count;
            }
        }
        is_done.store(true, std::sync::atomic::Ordering::Relaxed);
        let mut changes = 0;
        for worker in workers {
            changes += worker.await.unwrap();
        }
        assert!(changes > 50, "only {changes} changes were made meanwhile");
        let count = text(&client, "SELECT count(*) FROM transfers").await;
        assert_eq!(count.unwrap(), (30_000 + 2 * changes).to_string());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_is_a_statement_by_itself() {
    let server = Server::start(2);
    let client = server.connect().await;
    let dir = TempDir::new().unwrap();
    let folder = dir.path().join("it's here");
    let sql = format!(
        "BACKUP TO '{}'",
        folder.to_str().unwrap().replace('\'', "''")
    );
    // With the simple protocol and with a prepared statement.
    let answer = text(&client, &format!(" {sql} ; ")).await.unwrap();
    assert_eq!(answer.split('|').count(), 3, "{answer}");
    let commented = format!("-- every night\n /* a /* nested */ one */ {sql} -- done");
    let answer = text(&client, &commented).await.unwrap();
    assert_eq!(answer.split('|').count(), 3, "{answer}");
    let row = client.query_one(&sql, &[]).await.unwrap();
    assert_eq!(row.columns()[0].name(), "as_of");
    assert!(row.get::<_, SystemTime>("as_of") <= SystemTime::now());
    assert!(row.get::<_, i64>("bytes") >= 2 * 36);
    assert!(folder.join("BACKUP").exists());

    for (sql, code, message) in [
        ("BACKUP", "42601", "BACKUP TO"),
        ("backup to nowhere", "42601", "BACKUP TO"),
        ("BACKUP TO '/a' '/b'", "42601", "BACKUP TO"),
        ("BACKUP TO '/a'; SELECT 1", "42601", "BACKUP TO"),
        ("BACKUP TO 'here'", "22023", "absolute"),
        ("BACKUP TO '/missing/place'", "55000", "can't make"),
    ] {
        let (found, text) = failure(&client, sql).await;
        assert!(
            found == code && text.contains(message),
            "{sql}: {found} {text}"
        );
    }
    text(&client, "BEGIN").await.unwrap();
    let (code, _) = failure(&client, &sql).await;
    assert_eq!(code, "25001");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_execute_can_be_prepared_itself() {
    let server = Server::start(2);
    let client = server.connect().await;
    let run = async |sql: &str| client.batch_execute(sql).await.unwrap();
    run("CREATE TABLE t (a int PRIMARY KEY); INSERT INTO t VALUES (1); PREPARE x AS SELECT a FROM t").await;
    let statement = client.prepare("EXECUTE x").await.unwrap();
    let find = async || {
        let row = client.query_one(&statement, &[]).await;
        row.map(|row| row.get::<_, i32>(0))
    };
    assert_eq!(find().await.unwrap(), 1);
    // This gives the server another catalog.
    run("CREATE TABLE other (a int PRIMARY KEY)").await;
    assert_eq!(find().await.unwrap(), 1);
    run("DEALLOCATE x; PREPARE x AS SELECT a + 1 AS a FROM t").await;
    assert_eq!(find().await.unwrap(), 2);
    run("DEALLOCATE x").await;
    let code = |e: tokio_postgres::Error| e.code().unwrap().code().to_string();
    assert_eq!(code(find().await.unwrap_err()), "26000");
    run("PREPARE x AS SELECT 'a'").await;
    assert_eq!(code(find().await.unwrap_err()), "0A000");
}

/// A statement can begin with the old definition of a table and come to its rows when there is a new one. It must notice that,
/// and begin again.
#[tokio::test]
async fn a_table_that_is_altered_during_a_statement_is_planned_again() {
    let server = Server::start(3);
    let (one, two) = (server.connect().await, server.connect().await);
    let alter = async |started: Instant| {
        tokio::time::sleep(Duration::from_millis(400)).await;
        let sql = "BEGIN; ALTER TABLE t RENAME a TO c; ALTER TABLE t RENAME b TO a; ALTER TABLE t RENAME c TO b; COMMIT";
        two.batch_execute(sql).await.unwrap();
        started.elapsed()
    };
    for _ in 0..10 {
        let sql = "DROP TABLE IF EXISTS t; CREATE TABLE t (id int PRIMARY KEY, a int, b int); INSERT INTO t VALUES (1, 10, 20), (2, 11, 21)";
        one.batch_execute(sql).await.unwrap();
        let slow =
            "SELECT a, b FROM t WHERE (SELECT 1 WHERE pg_sleep(1) IS NOT NULL) = 1 ORDER BY id";
        let (rows, took) = tokio::join!(text(&one, slow), alter(Instant::now()));
        // Otherwise, a slow machine can have altered it after the statement.
        if took < Duration::from_secs(1) {
            assert_eq!(rows.unwrap(), "20|10 21|11");
            return;
        }
    }
    panic!("the table was never altered during the statement");
}

/// A transaction that has made a table goes on with the definitions of the others from then. If somebody adds a column to one
/// of these, everything after it in a join is somewhere else, so that must fail.
#[tokio::test]
async fn a_transaction_with_a_new_table_notices_added_columns() {
    let server = Server::start(3);
    let (one, two) = (server.connect().await, server.connect().await);
    let sql =
        "CREATE TABLE t (id int PRIMARY KEY, a int); CREATE TABLE u (id int PRIMARY KEY, b int)";
    one.batch_execute(sql).await.unwrap();
    let sql = "INSERT INTO t VALUES (1, 10), (2, 11); INSERT INTO u VALUES (1, 20), (2, 21)";
    one.batch_execute(sql).await.unwrap();
    for (n, (sql, expected)) in [
        (
            "SELECT a, b FROM t JOIN u USING (id) ORDER BY a",
            "10|20 11|21",
        ),
        (
            "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id) ORDER BY a",
            "10 11",
        ),
        ("DELETE FROM t WHERE a = 0 RETURNING a", ""),
        (
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id) RETURNING a",
            "",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let begin = "BEGIN; CREATE TABLE x (n int); ALTER TABLE x ADD m int";
        one.batch_execute(begin).await.unwrap();
        let ready = one.prepare("SELECT a FROM t").await.unwrap();
        let alter = format!("ALTER TABLE t ALTER a SET DEFAULT {n}");
        two.batch_execute(&alter).await.unwrap();
        // This changes no positions. What was planned before must notice it, too.
        assert_eq!(one.query(&ready, &[]).await.unwrap().len(), 2);
        if !expected.is_empty() {
            assert_eq!(text(&one, sql).await.unwrap(), expected);
        }
        let alter = format!("ALTER TABLE t ADD COLUMN new{n} text DEFAULT 'new'");
        two.batch_execute(&alter).await.unwrap();
        let error = text(&one, sql).await.unwrap_err();
        assert_eq!(
            error.code(),
            Some(&SqlState::T_R_SERIALIZATION_FAILURE),
            "{sql}"
        );
        one.batch_execute("ROLLBACK").await.unwrap();
    }
}

/// The planner has names with a zero byte, which would end the text in the message to the client.
#[tokio::test(flavor = "multi_thread")]
async fn errors_have_no_names_of_the_planner() {
    let server = Server::start(1);
    let client = server.connect().await;
    let sql = "CREATE TABLE lists (id int PRIMARY KEY, a int[])";
    client.batch_execute(sql).await.unwrap();
    for (sql, expected) in [
        (
            "INSERT END lists VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET a[3] = 1",
            "0A000",
        ),
        ("UPDATE lists SET a[1] = 2 b", "42601"),
        ("UPDATE lists SET a[1] = ()", "42601"),
        ("UPDATE lists SET a[1] = 1 LIMIT 1", "42601"),
    ] {
        let (code, message) = failure(&client, sql).await;
        assert_eq!(code, expected, "{sql}");
        assert!(!message.contains("put"), "{sql}: {message}");
    }
    // The client wrote this zero byte itself, so only the server leaves it out.
    let (code, message) = failure(&client, r"SELECT U&'a\0000b'").await;
    assert_eq!(
        (&*code, &*message),
        ("0A000", "the literal U&'ab' is not supported")
    );
}
