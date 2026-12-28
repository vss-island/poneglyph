//! Uses the database like an application would: over a socket, with an ordinary Postgres driver.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use poneglyph::{AccountId, Database, TransferId, Uuid};
use tempfile::TempDir;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Error, GenericClient, NoTls, SimpleQueryMessage};

/// A server in this process. Its threads run until the process ends.
struct Server {
    address: SocketAddr,
    database: Arc<Database>,
    _dir: TempDir,
}

impl Server {
    fn start(shards: u16) -> Self {
        let dir = TempDir::new().unwrap();
        let database = Arc::new(Database::create(dir.path().join("db"), shards).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let shared = database.clone();
        std::thread::spawn(move || poneglyph::serve(shared, listener));
        Self {
            address,
            database,
            _dir: dir,
        }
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

/// Opens two accounts, on shards 1 and 2 if there are that many. The first can't be overdrawn.
async fn two_accounts(client: &Client) -> [Uuid; 2] {
    let shards = [1, 2].map(poneglyph::ShardId);
    let ids = shards.map(|s| Uuid::from(AccountId::now_v7().on_shard(s)));
    let sql = "INSERT INTO accounts (id, ledger, balance_limit)
               VALUES ($1, 840, 'debits_within_credits'), ($2, 840, 'none')";
    assert_eq!(client.execute(sql, &[&ids[0], &ids[1]]).await.unwrap(), 2);
    ids
}

const TRANSFER: &str = "INSERT INTO transfers (id, debit_account, credit_account, amount)
                        VALUES ($1, $2, $3, CAST($4 AS bigint))";

async fn post(
    client: &impl GenericClient,
    [id, debit, credit]: [&Uuid; 3],
    amount: i64,
) -> Result<u64, Error> {
    client
        .execute(TRANSFER, &[id, debit, credit, &amount])
        .await
}

async fn balance(client: &Client, id: Uuid) -> i64 {
    let sql = "SELECT CAST(balance AS bigint) FROM accounts WHERE id = $1";
    client.query_one(sql, &[&id]).await.unwrap().get(0)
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
        (Type::BPCHAR, Type::TEXT),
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
    let refused = client.prepare_typed("SELECT $1", &[Type::JSON]).await;
    let error = refused.unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED));
}

#[tokio::test]
async fn a_transaction_moves_money_or_does_nothing() {
    let server = Server::start(4);
    let mut client = server.connect().await;
    let [wallet, bank] = two_accounts(&client).await;
    let ids = [(); 5].map(|()| Uuid::from(TransferId::now_v7()));

    // The money arrives and leaves in the same transaction.
    let transaction = client.transaction().await.unwrap();
    for (id, debit, credit, amount) in [
        (&ids[0], &bank, &wallet, 100),
        (&ids[1], &wallet, &bank, 30),
    ] {
        assert_eq!(
            post(&transaction, [id, debit, credit], amount)
                .await
                .unwrap(),
            1
        );
    }
    transaction.commit().await.unwrap();
    assert_eq!(balance(&client, wallet).await, 70);
    assert_eq!(balance(&client, bank).await, -70);

    // The second transfer is too large, which stops the first one too.
    let transaction = client.transaction().await.unwrap();
    for (id, amount) in [(&ids[2], 1), (&ids[3], 70)] {
        post(&transaction, [id, &wallet, &bank], amount)
            .await
            .unwrap();
    }
    let error = transaction.commit().await.unwrap_err();
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert_eq!(balance(&client, wallet).await, 70);

    // Dropping it rolls it back.
    let transaction = client.transaction().await.unwrap();
    post(&transaction, [&ids[4], &wallet, &bank], 1)
        .await
        .unwrap();
    drop(transaction);
    assert_eq!(balance(&client, wallet).await, 70);
    assert_eq!(
        text(&client, "SELECT count(*) FROM transfers")
            .await
            .unwrap(),
        "2"
    );
}

#[tokio::test]
async fn a_transfer_id_is_used_once() {
    let server = Server::start(4);
    let client = server.connect().await;
    let [wallet, bank] = two_accounts(&client).await;
    let id = Uuid::from(TransferId::now_v7());
    post(&client, [&id, &bank, &wallet], 5).await.unwrap();

    let again = post(&client, [&id, &bank, &wallet], 5).await;
    assert_eq!(again.unwrap_err().code(), Some(&SqlState::UNIQUE_VIOLATION));
    let retry = format!("{TRANSFER} ON CONFLICT (id) DO NOTHING");
    let again = client.execute(&retry, &[&id, &bank, &wallet, &5_i64]).await;
    assert_eq!(again.unwrap(), 0);
    // Another amount is not a retry, so this must not pass silently.
    let other = client.execute(&retry, &[&id, &bank, &wallet, &6_i64]).await;
    assert_eq!(other.unwrap_err().code(), Some(&SqlState::UNIQUE_VIOLATION));
    assert_eq!(balance(&client, wallet).await, 5);
}

#[tokio::test]
async fn the_ledger_enforces_its_rules() {
    let server = Server::start(3);
    let client = server.connect().await;
    let [wallet, bank] = two_accounts(&client).await;
    let transfer = |debit: &str, credit: &str, amount: &str| {
        format!("INSERT INTO transfers VALUES (uuidv7(), '{debit}', '{credit}', {amount})")
    };
    let (wallet, bank) = (wallet.to_string(), bank.to_string());
    let missing = Uuid::now_v7().to_string();
    let max = u128::MAX.to_string();
    for (sql, code) in [
        ("UPDATE transfers SET amount = 1".into(), "0A000"),
        ("UPDATE accounts SET ledger = 1".into(), "0A000"),
        ("DELETE FROM transfers".into(), "0A000"),
        ("DELETE FROM accounts".into(), "0A000"),
        ("TRUNCATE transfers".into(), "0A000"),
        ("DROP TABLE accounts".into(), "0A000"),
        (transfer(&wallet, &bank, "1"), "23514"),
        (transfer(&bank, &bank, "1"), "23514"),
        (transfer(&bank, &wallet, "0"), "23514"),
        (transfer(&bank, &wallet, "-5"), "23514"),
        (transfer(&bank, &wallet, "0.5"), "23514"),
        (transfer(&bank, &wallet, &format!("{max}0")), "22003"),
        (transfer(&bank, &wallet, "NULL"), "23502"),
        (transfer(&bank, &missing, "1"), "23503"),
        (
            "INSERT INTO transfers (debit_account) VALUES (uuidv7())".into(),
            "23502",
        ),
        (
            "INSERT INTO accounts (ledger, balance) VALUES (1, 5)".into(),
            "428C9",
        ),
        ("INSERT INTO accounts (ledger) VALUES (-1)".into(), "22003"),
        (
            "INSERT INTO accounts (ledger, balance_limit) VALUES (1, 'x')".into(),
            "23514",
        ),
        (
            format!("INSERT INTO accounts (id, ledger) VALUES ('{bank}', 7)"),
            "23505",
        ),
        (
            "INSERT INTO information_schema.tables VALUES (1)".into(),
            "0A000",
        ),
    ] {
        assert_eq!(failure(&client, &sql).await.0, code, "{sql}");
    }
    assert_eq!(
        text(&client, "SELECT count(*) FROM transfers")
            .await
            .unwrap(),
        "0"
    );

    // The largest amount is exact.
    client
        .simple_query(&transfer(&bank, &wallet, &max))
        .await
        .unwrap();
    let sql = "SELECT sum(amount), max(amount) - 1 FROM transfers";
    let expected = format!("{max}|{}", u128::MAX - 1);
    assert_eq!(text(&client, sql).await.unwrap(), expected);
    let sql = format!("SELECT balance FROM accounts WHERE id = '{bank}'");
    assert_eq!(text(&client, &sql).await.unwrap(), format!("-{max}"));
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
        ("SELECT count(*) FROM (VALUES (1)) x", ""),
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
async fn transfers_count_once_and_can_be_found_by_account() {
    let server = Server::start(4);
    let client = server.connect().await;
    let ids: Vec<_> = (0..8)
        .map(|n| Uuid::from(AccountId::now_v7().on_shard(poneglyph::ShardId(n % 4))))
        .collect();
    for id in &ids {
        let sql = "INSERT INTO accounts (id, ledger) VALUES ($1, 1)";
        client.execute(sql, &[id]).await.unwrap();
    }
    for n in 0..64 {
        let (debit, credit) = (ids[n % 8], ids[(n / 8 + n + 1) % 8]);
        if debit != credit {
            let id = Uuid::from(TransferId::now_v7());
            post(&client, [&id, &debit, &credit], n as i64 + 1)
                .await
                .unwrap();
        }
    }
    let sql = "SELECT count(*), sum(amount) FROM transfers";
    let sum: usize = (0..56).map(|n| n + 1).sum();
    assert_eq!(text(&client, sql).await.unwrap(), format!("56|{sum}"));
    assert_eq!(
        text(&client, "SELECT sum(balance) FROM accounts")
            .await
            .unwrap(),
        "0"
    );
    for id in ids {
        let sql = format!(
            "SELECT count(*), sum(CASE WHEN credit_account = '{id}' THEN amount ELSE -amount END)
             FROM transfers WHERE debit_account = '{id}' OR credit_account = '{id}'"
        );
        let scanned = text(&client, &sql).await.unwrap();
        // The same, from the account's own shard.
        let side = |side| {
            format!(
                "SELECT count(*), coalesce(sum(amount), 0) FROM transfers WHERE {side} = '{id}'"
            )
        };
        let mut total = (0, 0);
        for (name, sign) in [("debit_account", -1), ("credit_account", 1)] {
            let result = text(&client, &side(name)).await.unwrap();
            let (count, sum) = result.split_once('|').unwrap();
            total.0 += count.parse::<i64>().unwrap();
            total.1 += sign * sum.parse::<i64>().unwrap();
        }
        assert_eq!(scanned, format!("{}|{}", total.0, total.1));
        assert_eq!(balance(&client, id).await, total.1);
    }
}

/// Conditions on an account and a time decide what is read, and must not change the result.
#[tokio::test]
async fn an_account_statement_has_the_right_rows() {
    let server = Server::start(3);
    let client = server.connect().await;
    let [a, b] = two_accounts(&client).await;
    for n in 1..=40 {
        let (debit, credit) = if n % 3 == 0 { (a, b) } else { (b, a) };
        post(&client, [&Uuid::now_v7(), &debit, &credit], n)
            .await
            .unwrap();
    }
    let nth = async |n: usize| {
        let sql = "SELECT posted_at FROM transfers ORDER BY posted_at LIMIT 1";
        text(&client, &format!("{sql} OFFSET {n}")).await.unwrap()
    };
    let (early, late) = (nth(9).await, nth(29).await);
    let mut conditions: Vec<_> = ["=", "<>", "<", "<=", ">", ">="]
        .iter()
        .flat_map(|op| {
            [
                format!("posted_at {op} '{early}'"),
                format!("'{early}' {op} posted_at"),
            ]
        })
        .collect();
    conditions.push("true".into());
    conditions.push(format!("posted_at BETWEEN '{early}' AND '{late}'"));
    conditions.push(format!("NOT posted_at BETWEEN '{early}' AND '{late}'"));
    conditions.push(format!("posted_at > '{early}' AND posted_at < '{late}'"));
    conditions.push(format!("posted_at > '{late}' AND posted_at < '{early}'"));
    let mut rows = 0;
    for condition in &conditions {
        for column in ["debit_account", "credit_account"] {
            for rest in [
                "ORDER BY posted_at",
                "ORDER BY posted_at DESC LIMIT 5",
                "ORDER BY 2 DESC LIMIT 3 OFFSET 2",
                "ORDER BY amount DESC LIMIT 4",
                "AND amount > 10 ORDER BY posted_at LIMIT 3",
            ] {
                let query = |column: &str| {
                    let what = "SELECT amount, posted_at FROM transfers";
                    format!("{what} WHERE {column} = '{a}' AND {condition} {rest}")
                };
                // The account's history is not used if the column is hidden in an expression.
                let plain = query(&format!("coalesce({column}, id)"));
                let found = text(&client, &query(column)).await.unwrap();
                assert_eq!(
                    found,
                    text(&client, &plain).await.unwrap(),
                    "{condition} {rest}"
                );
                rows += found.matches('|').count();
            }
        }
    }
    assert!(rows > 500, "{rows} rows");
}

#[tokio::test]
async fn a_failed_transaction_has_to_be_rolled_back() {
    let server = Server::start(2);
    let client = server.connect().await;
    client
        .batch_execute("CREATE TABLE t (a int PRIMARY KEY)")
        .await
        .unwrap();
    client.batch_execute("BEGIN").await.unwrap();
    let sql = "INSERT INTO t VALUES (1); INSERT INTO accounts (ledger) VALUES (1)";
    client.batch_execute(sql).await.unwrap();
    assert_eq!(text(&client, "SELECT a FROM t").await.unwrap(), "1");
    // It can't see its own writes in the ledger yet, so it must not pretend that there are none.
    let sql = "SELECT * FROM accounts";
    assert_eq!(failure(&client, sql).await.0, "0A000");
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
    let sql = "BEGIN ISOLATION LEVEL SERIALIZABLE";
    assert_eq!(failure(&client, sql).await.0, "0A000");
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
        "SELECT DISTINCT b FROM t",
        "SELECT * FROM t NATURAL JOIN accounts",
        "SELECT * FROM (SELECT 1) x",
        "SELECT (SELECT 1)",
        "SELECT * FROM t WHERE a IN (SELECT 1)",
        "WITH x AS (SELECT 1) SELECT * FROM t",
        "SELECT 1 UNION SELECT 2",
        "SELECT * FROM t FOR UPDATE",
        "SELECT * FROM t TABLESAMPLE BERNOULLI (1)",
        "SELECT * FROM t FETCH FIRST 1 ROWS ONLY",
        "SELECT count(DISTINCT b) FROM t",
        "SELECT sum(a) FILTER (WHERE a > 1) FROM t",
        "SELECT row_number() OVER () FROM t",
        "SELECT * INTO u FROM t",
        "INSERT INTO t SELECT 1, 'x'",
        "INSERT INTO t VALUES (1, 'x') ON CONFLICT (a) DO UPDATE SET b = 'y'",
        "CREATE TABLE u (a int PRIMARY KEY, b float)",
        "CREATE TABLE u (a int PRIMARY KEY, b int UNIQUE)",
        "CREATE TABLE u (a int PRIMARY KEY, b int CHECK (b > 0))",
        "CREATE TABLE u (a int PRIMARY KEY REFERENCES t (a))",
        "CREATE TEMPORARY TABLE u (a int PRIMARY KEY)",
        "CREATE TABLE u AS SELECT 1",
        "CREATE INDEX i ON t (b)",
        "SELECT varchar(1) 'abc'",
        "INSERT INTO t (other.a) VALUES (1)",
        "ALTER TABLE t ADD COLUMN c int",
        "SAVEPOINT x",
        "SET TIME ZONE 'Asia/Kolkata'",
        "COPY t FROM STDIN",
        "LISTEN x",
    ] {
        assert_eq!(failure(&client, sql).await.0, "0A000", "{sql}");
    }
    assert_eq!(failure(&client, "CREATE TABLE u (a int)").await.0, "42P16");
    for (sql, code) in [
        ("SELECT other.t.a FROM t", "42P01"),
        ("SELECT other.t.* FROM t", "42P01"),
        ("SET other.timezone = 'UTC'", "42704"),
        ("SET search_path TO information_schema", "0A000"),
        ("SELECT +true", "42883"),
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
    assert_eq!(text(&client, sql).await.unwrap(), "accounts t transfers");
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
    assert_eq!(
        failure(&client, "INSERT INTO three VALUES (1)").await.0,
        "42P01"
    );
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
    assert_eq!(failure(&client, &selects).await.0, "0A000");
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
    let ids: Vec<_> = (0..6)
        .map(|n| Uuid::from(AccountId::now_v7().on_shard(poneglyph::ShardId(n % 4))))
        .collect();
    let bank = Uuid::now_v7();
    let sql = "INSERT INTO accounts (id, ledger, balance_limit) VALUES ($1, 1, $2)";
    client.execute(sql, &[&bank, &"none"]).await.unwrap();
    for id in &ids {
        client
            .execute(sql, &[id, &"debits_within_credits"])
            .await
            .unwrap();
        let first = Uuid::from(TransferId::now_v7());
        client
            .execute(TRANSFER, &[&first, &bank, id, &20_i64])
            .await
            .unwrap();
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
                let transaction = client.transaction().await.unwrap();
                for pair in path.windows(2).filter(|p| p[0] != p[1]) {
                    let id = Uuid::from(TransferId::now_v7());
                    let amount = (n % 17) as i64 + 1;
                    post(&transaction, [&id, &pair[0], &pair[1]], amount)
                        .await
                        .unwrap();
                    posted += 1;
                }
                if let Err(e) = transaction.commit().await {
                    assert_eq!(e.code(), Some(&SqlState::CHECK_VIOLATION), "{e}");
                    posted -= path.windows(2).filter(|p| p[0] != p[1]).count();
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
            let mut past = Vec::new();
            while working.strong_count() > 0 {
                // The money doesn't change while it is on its way from one account to another.
                let sql = "SELECT sum(balance), sum(CASE WHEN balance > 0 THEN balance END)
                           FROM accounts";
                assert_eq!(text(&client, sql).await.unwrap(), "0|120");
                let sql = "SELECT count(*) FROM transfers";
                let count = text(&client, sql).await.unwrap().parse().unwrap();
                assert!(count >= last);
                last = count;
                // Accounts and transfers are read at the same time, on all shards.
                let sql = "SELECT a.id, a.debits_posted, sum(t.amount)
                           FROM accounts a JOIN transfers t ON t.debit_account = a.id
                           GROUP BY a.id, a.debits_posted HAVING sum(t.amount) <> a.debits_posted";
                assert_eq!(text(&client, sql).await.unwrap(), "");
                let now = text(&client, "SELECT now()").await.unwrap();
                let sql = format!("SELECT id, balance FROM accounts_at('{now}') ORDER BY id");
                past.push((text(&client, &sql).await.unwrap(), sql));
            }
            past
        }
    });
    let mut posted = 6;
    for worker in workers {
        posted += worker.await.unwrap();
    }
    assert!(posted > 6);
    drop(working);
    // What was answered about a time while others were writing stays true.
    let past = auditor.await.unwrap();
    assert!(past.len() > 5);
    for (answer, sql) in &past {
        assert_eq!(text(&client, sql).await.unwrap(), *answer);
    }
    let sql = "SELECT count(*) FROM transfers";
    assert_eq!(text(&client, sql).await.unwrap(), posted.to_string());
    let sql = "SELECT sum(balance), sum(debits_pending) FROM accounts";
    assert_eq!(text(&client, sql).await.unwrap(), "0|0");
    let sql = "SELECT count(*) FROM accounts WHERE balance < 0";
    assert_eq!(text(&client, sql).await.unwrap(), "1"); // The bank
    // The Rust functions see the same.
    let balance = server
        .database
        .ledger()
        .account(bank.into())
        .unwrap()
        .unwrap();
    assert_eq!(balance.debits_posted, 120);
}

/// The clocks of the shards differ, by seconds between machines. A time that one of them has already
/// reached is the past on all of them.
#[tokio::test]
async fn a_time_that_any_shard_has_reached_is_the_past() {
    let server = Server::start(3);
    let client = server.connect().await;
    let ids = [0, 0, 1, 1].map(|s| AccountId::now_v7().on_shard(poneglyph::ShardId(s)));
    let [a, b, c, d] = ids.map(Uuid::from);
    for id in [a, b, c, d] {
        let sql = format!("INSERT INTO accounts (id, ledger) VALUES ('{id}', 1)");
        text(&client, &sql).await.unwrap();
    }
    // This read sets the clock of the first shard ahead.
    let ahead = SystemTime::now() + Duration::from_secs(30);
    let ahead = ahead.duration_since(SystemTime::UNIX_EPOCH).unwrap();
    let ledger = server.database.ledger();
    ledger
        .totals_at(ids[0], ahead.as_nanos() as u64)
        .unwrap()
        .unwrap();
    // On the shard of the accounts, so that the shards don't hear of each other's time.
    let id = |shard| Uuid::from(AccountId::now_v7().on_shard(poneglyph::ShardId(shard)));
    let first = id(0);
    post(&client, [&first, &a, &b], 1).await.unwrap();
    let sql = format!("SELECT posted_at FROM transfers WHERE id = '{first}'");
    let time = text(&client, &sql).await.unwrap();

    let sql = format!("SELECT balance FROM accounts_at('{time}') WHERE id = '{d}'");
    let before = text(&client, &sql).await.unwrap();
    assert_eq!(before, "0");
    post(&client, [&id(1), &c, &d], 1).await.unwrap();
    assert_eq!(text(&client, &sql).await.unwrap(), before);
}

#[tokio::test]
async fn the_time_of_past_balances_can_be_a_parameter() {
    let server = Server::start(3);
    let client = server.connect().await;
    let [a, b] = two_accounts(&client).await;
    let id = Uuid::from(TransferId::now_v7());
    post(&client, [&id, &b, &a], 5).await.unwrap();
    let sql = "SELECT posted_at FROM transfers";
    let posted: SystemTime = client.query_one(sql, &[]).await.unwrap().get(0);
    let sql = "SELECT CAST(balance AS bigint) FROM accounts_at($2) WHERE id = $1";
    let statement = client.prepare(sql).await.unwrap();
    assert_eq!(statement.params(), [Type::UUID, Type::TIMESTAMPTZ]);
    // The transfer counts from exactly the time that it shows.
    let before = posted - Duration::from_micros(1);
    for (time, balance) in [(before, 0), (posted, 5)] {
        let row = client.query_one(&statement, &[&a, &time]).await.unwrap();
        assert_eq!(row.get::<_, i64>(0), balance);
    }
    // Too many levels are refused, as anywhere else.
    let sql = format!(
        "SELECT * FROM accounts_at(now(){})",
        "::timestamptz".repeat(5_000)
    );
    assert_eq!(failure(&client, &sql).await.0, "54001");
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
    // The rows of the result need too much memory, and those on the way are too many.
    for (sql, state) in [
        ("SELECT x.a, y.a FROM t x, t y", "53200"),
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
    ] {
        let state = failure(&client, sql).await.0;
        assert_eq!(state, "53200", "{sql}");
    }
    // What a query has used is free again after it, also if it has failed.
    let sql = "SELECT a, length(s) FROM t, big ORDER BY 1 DESC LIMIT 1";
    assert_eq!(text(&client, sql).await.unwrap(), "2999|200000");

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
    let [wallet, bank] = two_accounts(&client).await;
    client
        .batch_execute(
            "CREATE TABLE orders (id uuid PRIMARY KEY, transfer uuid NOT NULL, note varchar(9));
             CREATE TABLE more (a int, b int DEFAULT 5, PRIMARY KEY (b, a))",
        )
        .await
        .unwrap();
    let id = Uuid::from(TransferId::now_v7());
    // A row and a transfer in one transaction.
    client.batch_execute("BEGIN").await.unwrap();
    post(&client, [&id, &bank, &wallet], 12).await.unwrap();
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
    assert_eq!(balance(&client, wallet).await, 12);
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
        (
            "INSERT INTO transfers (id) VALUES (NULL)",
            "sending the transfer again",
        ),
        ("SELECT true + 1", "boolean + integer"),
        ("SELECT lower(1)", "lower(integer)"),
        ("SELECT lower(NULL, 1.5)", "lower(unknown, numeric)"),
        ("TRUNCATE t", "Use DELETE"),
        ("TRUNCATE accounts", "The ledger only ever grows"),
        ("UPDATE t SET a = 'x'", "integer"),
        ("UPDATE t SET a = now()", "column \"a\""),
        ("UPDATE t SET c = NULL", "column \"c\" of relation \"t\""),
        ("UPDATE accounts SET code = 1", "The ledger only ever grows"),
        ("DELETE FROM transfers", "The ledger only ever grows"),
        ("CREATE TABLE u (a int)", "needs a primary key"),
        ("CREATE TABLE u (a float PRIMARY KEY)", "Use numeric"),
        (
            "CREATE TABLE u (a double precision PRIMARY KEY)",
            "Use numeric",
        ),
        (
            "CREATE TABLE u (a timestamp PRIMARY KEY)",
            "Use timestamptz",
        ),
        ("CREATE TABLE u (a json PRIMARY KEY)", "The types are"),
        (
            "BEGIN; CREATE TABLE u (a int PRIMARY KEY); INSERT INTO u VALUES (1)",
            "has committed",
        ),
        (
            "ROLLBACK; BEGIN; SELECT * FROM u",
            "relation \"u\" does not exist",
        ),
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
    let error = client.batch_execute("DROP TABLE t").await.unwrap_err();
    assert_eq!(error.as_db_error().unwrap().hint(), None);
}

/// The rows are read by the UPDATE, and may be different by the time of the COMMIT.
#[tokio::test]
async fn changes_of_the_same_row_do_not_get_lost() {
    let server = Server::start(3);
    let (a, b) = (server.connect().await, server.connect().await);
    let run = async |client: &Client, sql: &str| client.batch_execute(sql).await.expect(sql);
    let sql = "CREATE TABLE t (a int PRIMARY KEY, b int)";
    run(&a, sql).await;
    let rows = async || text(&a, "SELECT a, b FROM t ORDER BY a").await.unwrap();
    run(&a, "INSERT INTO t VALUES (1, 10), (2, 20)").await;

    for (change, other, after) in [
        (
            "UPDATE t SET b = b + 1",
            "UPDATE t SET b = 5 WHERE a = 2",
            "1|10 2|5",
        ),
        (
            "DELETE FROM t WHERE a = 1",
            "UPDATE t SET b = 5 WHERE a = 1",
            "1|5 2|20",
        ),
        (
            "UPDATE t SET a = 3 WHERE a = 2",
            "DELETE FROM t WHERE a = 2",
            "1|10",
        ),
        // The row that is there now isn't the one that it has read.
        (
            "UPDATE t SET b = 0 WHERE a = 2",
            "DELETE FROM t WHERE a = 2; INSERT INTO t VALUES (2, 20)",
            "1|10 2|20",
        ),
    ] {
        run(&a, "BEGIN").await;
        run(&a, change).await;
        run(&b, other).await;
        let (code, message) = failure(&a, "COMMIT").await;
        assert_eq!(code, "40001", "{change}: {message}");
        assert!(message.contains("\"t\" (a)=("), "{message}");
        assert_eq!(rows().await, after, "{change}");
        run(&a, "DELETE FROM t; INSERT INTO t VALUES (1, 10), (2, 20)").await;
    }

    // Changes of other rows are no problem, nor are those of rows that were only looked at.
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
    let writers = (0..6).map(async |n: usize| {
        let client = server.connect().await;
        let mut done = 0;
        for round in 0..60 {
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
        let mut count = 0;
        while !is_over.get() {
            let sql = "SELECT count(*), sum(b) FROM t";
            assert_eq!(text(&client, sql).await.unwrap(), "12|1200");
            let sql = "SELECT count(*), sum(y.b) FROM t x JOIN t y ON x.a = y.a AND x.b = y.b";
            assert_eq!(text(&client, sql).await.unwrap(), "12|1200");
            count += 1;
        }
        count
    };
    let writers = async {
        let done: i32 = futures::future::join_all(writers).await.iter().sum();
        is_over.set(true);
        done
    };
    let (done, reads) = tokio::join!(writers, reader);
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
    for part in 0..6 {
        let rows: Vec<_> = (0..10_000)
            .map(|n| format!("({}, 1)", part * 10_000 + n))
            .collect();
        let sql = format!("INSERT INTO t VALUES {}", rows.join(", "));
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
    assert_eq!(client.execute(sql, &[]).await.unwrap(), 6_000);
    let sql = "SELECT count(*), sum(b) FROM t";
    assert_eq!(text(&client, sql).await.unwrap(), "60000|66000");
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
        let [_, bank] = two_accounts(&client).await;
        let payer = Uuid::from(AccountId::now_v7());
        let sql = "INSERT INTO accounts (id, ledger, balance_limit) VALUES ($1, 840, 'none')";
        client.execute(sql, &[&payer]).await.unwrap();
        // So that this account's history is long.
        for _ in 0..30 {
            let rows: Vec<_> = (0..1_000)
                .map(|_| format!("('{}', '{payer}', '{bank}', 1)", Uuid::now_v7()))
                .collect();
            let rows = rows.join(", ");
            let sql = "INSERT INTO transfers (id, debit_account, credit_account, amount)";
            client
                .batch_execute(&format!("{sql} VALUES {rows}"))
                .await
                .unwrap();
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
                        post(&both, [&Uuid::now_v7(), &payer, &bank], 1)
                            .await
                            .unwrap();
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
            let sql = "SELECT sum(balance) FROM accounts";
            assert_eq!(text(&client, sql).await.unwrap(), "0");
            for sql in [
                "SELECT count(*) FROM transfers".to_string(),
                format!("SELECT count(*) FROM transfers WHERE debit_account = '{payer}'"),
                format!("SELECT count(*) FROM transfers WHERE credit_account = '{bank}'"),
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
