//! Asks the same thing in several ways, which must give the same answer.
//!
//! This needs no other database to compare with. A wrong answer shows up because the ways go through
//! different code: another number of shards, text or binary, constants or parameters, before or after
//! a restart, and a lookup by key or a search through every row.

mod common;

use common::book::id;
use common::query::{Constants, Generator, random_table, random_transaction};
use common::{Answer, OnPanic, Protocol, Rng, Server, ask, sorted, state};
use tokio_postgres::Client;

const TABLES: u64 = 12;
const QUERIES: usize = 60;

/// One part of a query can fail while another way to run it never gets to that part.
fn is_data_error(answer: &Answer) -> bool {
    answer.as_ref().is_err_and(|code| code.starts_with("22"))
}

async fn load(client: &Client, statements: &[String]) {
    for sql in statements {
        ask(client, sql, Protocol::Simple).await.expect(sql);
    }
}

/// Runs the same transactions on both.
async fn change(a: &Client, b: &Client, seed: u64) {
    let table = format!("r{seed}");
    let mut rng = Rng(seed);
    for _ in 0..20 {
        let statements = random_transaction(&mut rng, &table);
        let is_alone = statements.len() == 1;
        let _note = OnPanic(format!("seed {seed}: {statements:#?}"));
        let both = async |sql: &str| {
            let a = ask(a, sql, Protocol::Simple).await;
            (a, ask(b, sql, Protocol::Simple).await)
        };
        if !is_alone {
            both("BEGIN").await.0.unwrap();
        }
        let mut end = "COMMIT";
        for query in &statements {
            let (x, y) = both(&query.sql).await;
            if x.is_ok() != y.is_ok() {
                // Only a query can leave out rows that it doesn't need.
                assert!(query.can_fail && query.sql.contains("SELECT"));
                assert!(is_data_error(&x) || is_data_error(&y), "{x:?} {y:?}");
                end = "ROLLBACK";
                if is_alone && !query.sql.starts_with("SELECT") {
                    // Only one of them has changed its rows.
                    both(&format!("DELETE FROM {table}")).await.0.unwrap();
                }
                break;
            }
            if x.is_ok() {
                assert_eq!(x.map(sorted), y.map(sorted));
            }
        }
        if !is_alone {
            let (x, y) = both(end).await;
            assert_eq!(x, y);
        }
        let sql = format!("SELECT * FROM {table} ORDER BY k");
        let (x, y) = both(&sql).await;
        assert_eq!(x, y);
    }
}

fn seeds() -> std::ops::Range<u64> {
    let first = common::first_seed();
    first..first + TABLES * common::scale()
}

#[tokio::test]
async fn setups_do_not_change_answers() {
    let (one, five) = (Server::start(1), Server::start_on_disk(5));
    let (one, on_five) = (one.connect().await, five.connect().await);
    for seed in seeds() {
        let statements = random_table(&mut Rng(seed), &format!("r{seed}"));
        load(&one, &statements).await;
        load(&on_five, &statements).await;
        change(&one, &on_five, seed).await;
    }
    let restarted = five.restarted(); // Has the files, so it must outlive the connection.
    let restarted_client = restarted.connect().await;

    let mut answered = 0;
    for seed in seeds() {
        let table = format!("r{seed}");
        let mut rng = Rng(!seed);
        for _ in 0..QUERIES {
            let same_choices = Rng(rng.0);
            let query = Generator::new(&mut rng, &table, Constants::Literals).query();
            let mut again = same_choices;
            let with_params = Generator::new(&mut again, &table, Constants::Parameters).query();
            let _note = OnPanic(format!("seed {seed}: {}", query.sql));

            let sql = &query.sql;
            let params = common::extended(&on_five, &with_params.sql, &with_params.params).await;
            let answers = [
                ask(&one, sql, Protocol::Simple).await,
                ask(&one, sql, Protocol::Extended).await,
                ask(&on_five, sql, Protocol::Simple).await,
                ask(&restarted_client, sql, Protocol::Simple).await,
                params.map(|(rows, _)| rows).map_err(|e| state(&e)),
            ];
            let answers = answers.map(|a| match query.unordered {
                true => a.map(sorted),
                false => a,
            });
            for other in &answers[1..] {
                let excused =
                    query.can_fail && (is_data_error(&answers[0]) || is_data_error(other));
                assert!(excused || *other == answers[0], "{answers:#?}");
            }
            answered += usize::from(answers[0].is_ok());
        }
    }
    assert!(
        answered > QUERIES * seeds().count() / 2,
        "most queries fail"
    );
}

/// Each row meets a condition, or its opposite, or the condition is null. The database may find the
/// rows of the first case with a lookup, but it has to compute the condition in the select list.
#[tokio::test]
async fn a_condition_splits_a_table_into_three() {
    let server = Server::start(4);
    let client = server.connect().await;
    let mut checked = 0;
    for seed in seeds() {
        let table = format!("r{seed}");
        let mut rng = Rng(seed);
        load(&client, &random_table(&mut rng, &table)).await;
        for _ in 0..QUERIES {
            let p = Generator::new(&mut rng, &table, Constants::Literals).filter();
            let _note = OnPanic(format!("seed {seed}: {p}"));
            let keys = async |filter: &str| {
                let sql = format!("SELECT k FROM {table} WHERE {filter}");
                ask(&client, &sql, Protocol::Simple).await.map(sorted)
            };
            let true_for = keys(&p).await;
            let parts = [
                true_for.clone(),
                keys(&format!("NOT ({p})")).await,
                keys(&format!("({p}) IS NULL")).await,
            ];
            let sql = format!("SELECT k FROM {table}");
            let all = ask(&client, &sql, Protocol::Simple).await.unwrap();
            let sql = format!("SELECT k, ({p}) IS TRUE FROM {table}");
            let computed = ask(&client, &sql, Protocol::Extended).await;
            if parts.iter().chain([&computed]).any(is_data_error) {
                continue;
            }
            let parts = parts.map(|p| p.unwrap()).concat();
            assert_eq!(sorted(parts), sorted(all));

            let computed = computed.unwrap().into_iter().filter(|row| row[1] == "t");
            let computed: Vec<_> = computed.map(|row| vec![row[0].clone()]).collect();
            assert_eq!(sorted(computed), true_for.unwrap());
            checked += 1;
        }
    }
    assert!(
        checked > QUERIES * seeds().count() / 2,
        "most conditions fail"
    );
}

/// A condition on the first columns of a key reads only a part of the table, in order. `(…) IS TRUE`
/// hides it from the planner, so the database looks at every row and sorts them. The same goes for
/// indexes.
#[tokio::test]
async fn ways_to_find_rows_agree() {
    const VALUES: [(&str, &[&str]); 9] = [
        ("smallint", &["-300", "-1", "0", "1", "2", "255", "256"]),
        ("integer", &["-70000", "-1", "0", "1", "2", "255", "256"]),
        (
            "bigint",
            &["-5000000000", "-1", "0", "1", "2", "255", "5000000000"],
        ),
        (
            "numeric",
            &[
                "-10.5", "-1", "0", "0.05", "0.5", "1.0", "1.00", "9", "10", "100",
            ],
        ),
        ("text", &["", " ", "a", "ab", "a b", "b", "é"]),
        ("boolean", &["true", "false"]),
        (
            "uuid",
            &[
                "00000000-0000-0000-0000-000000000000",
                "0194d3c0-0000-7000-8000-00000000000a",
                "0194d3c0-0000-7000-8000-00000000000b",
                "ffffffff-ffff-ffff-ffff-ffffffffffff",
            ],
        ),
        (
            "timestamptz",
            &[
                "1969-12-31 23:59:59+00",
                "1970-01-01 00:00:00+00",
                "2026-12-28 12:00:00+00",
                "2026-12-28 12:00:00.000001+00",
            ],
        ),
        (
            "date",
            &[
                "0001-01-01",
                "1969-12-31",
                "1970-01-01",
                "2026-12-28",
                "10000-01-01",
            ],
        ),
    ];
    let mut found = 0;
    for seed in seeds() {
        let mut rng = Rng(seed);
        let shards = 1 + (seed % 5) as u16;
        let server = match seed % 2 {
            0 => Server::start(shards),
            _ => Server::start_on_disk(shards),
        };
        let client = server.connect().await;
        let count = 1 + rng.below(3);
        let types: Vec<_> = (0..count).map(|_| rng.pick(&VALUES)).collect();
        let constant = |rng: &mut Rng, column: usize| {
            let (ty, values) = types[column];
            format!("CAST('{}' AS {ty})", rng.pick(values))
        };
        let columns = types.iter().enumerate();
        let columns = columns
            .map(|(i, (ty, _))| format!("c{i} {ty}"))
            .collect::<Vec<_>>();
        let key: Vec<_> = (0..count).map(|i| format!("c{i}")).collect();
        let key = key.join(", ");
        let place = match rng.below(3) {
            0 => format!(" PARTITION BY HASH (c{})", rng.below(count)),
            1 => format!(" PARTITION BY HASH ({key})"),
            _ => String::new(),
        };
        let columns = columns.join(", ");
        let create = format!("CREATE TABLE t ({columns}, v int, PRIMARY KEY ({key})){place}");
        load(&client, &[create]).await;
        let insert = |rng: &mut Rng, v: usize| {
            let values: Vec<_> = (0..count).map(|i| constant(rng, i)).collect();
            format!("INSERT INTO t VALUES ({}, {v})", values.join(", "))
        };
        let indexes = rng.below(4);
        let indexed_at: Vec<_> = (0..indexes).map(|_| rng.below(81)).collect();
        for v in 0..80 {
            for _ in indexed_at.iter().filter(|at| **at == v) {
                let mut columns: Vec<_> = (0..count).map(|i| format!("c{i}")).collect();
                columns.insert(rng.below(count + 1), "v".into());
                columns.rotate_left(rng.below(count + 1));
                columns.truncate(1 + rng.below(count + 1));
                let index = format!("CREATE INDEX ON t ({})", columns.join(", "));
                load(&client, &[index]).await;
            }
            // Many of these are there already.
            let _ = ask(&client, &insert(&mut rng, v), Protocol::Simple).await;
        }
        for round in 0..QUERIES {
            // Some of the queries see changes that aren't committed yet.
            if round % 10 == 0 {
                load(&client, &["BEGIN".into()]).await;
                for _ in 0..rng.below(8) {
                    let v = rng.below(80);
                    load(&client, &[format!("DELETE FROM t WHERE v = {v}")]).await;
                    let sql = format!("UPDATE t SET v = v + 100 WHERE v = {}", rng.below(80));
                    load(&client, &[sql]).await;
                }
            }
            let mut conditions = Vec::new();
            for column in 0..count {
                let c = format!("c{column}");
                let op = rng.pick(&["<", "<=", ">", ">="]);
                let [x, y, z] = [(); 3].map(|()| constant(&mut rng, column));
                conditions.push(match rng.below(9) {
                    0 | 1 => format!("{c} = {x}"),
                    2 => format!("{x} = {c}"),
                    3 => format!("{c} IN ({x}, {y}, {x}, NULL)"),
                    4 => format!("{c} {op} {x}"),
                    5 => format!("{x} {op} {c} AND {c} <> {y}"),
                    6 => format!("{c} BETWEEN {x} AND {y}"),
                    7 => format!("{c} {op} {x} AND {c} {op} {y} AND {c} < {z}"),
                    _ => continue,
                });
            }
            if count > 1 && rng.one_in(3) {
                // Not always as many as in the key, or in its order.
                let mut columns: Vec<_> = (0..count).collect();
                if rng.one_in(4) {
                    columns.rotate_left(1);
                }
                columns.truncate(2 + rng.below(count - 1));
                let names: Vec<_> = columns.iter().map(|i| format!("c{i}")).collect();
                let names = names.join(", ");
                let row = |rng: &mut Rng| {
                    let values: Vec<_> = columns.iter().map(|i| constant(rng, *i)).collect();
                    values.join(", ")
                };
                let op = rng.pick(&["<", "<=", ">", ">="]);
                if rng.one_in(2) {
                    conditions.clear();
                }
                conditions.push(match rng.below(4) {
                    0 | 1 => format!("({names}) {op} ({})", row(&mut rng)),
                    2 => format!(
                        "({}) {op} ({names}) AND ({names}) > ({})",
                        row(&mut rng),
                        row(&mut rng)
                    ),
                    _ => {
                        let rows = 1 + rng.below(10);
                        let rows: Vec<_> =
                            (0..rows).map(|_| format!("({})", row(&mut rng))).collect();
                        format!("({names}) IN ({})", rows.join(", "))
                    }
                });
            }
            if conditions.is_empty() || rng.one_in(4) {
                conditions.push(format!("v < {}", rng.below(200)));
            }
            let p = conditions.join(" AND ");
            let mut order: Vec<_> = (0..count).map(|i| format!("c{i}")).collect();
            let direction = rng.pick(&["", " DESC"]);
            if rng.one_in(3) {
                order.rotate_left(1);
            }
            if rng.one_in(4) {
                order.insert(rng.below(count + 1), "v".into());
            }
            let mut order: Vec<_> = order.iter().map(|c| format!("{c}{direction}")).collect();
            if rng.one_in(4) {
                order[0] = order[0].replace(" DESC", "") + rng.pick(&["", " DESC"]);
            }
            let order = order.join(", ");
            let limit = match rng.below(3) {
                0 => String::new(),
                1 => format!(" LIMIT {}", rng.below(12)),
                _ => format!(" LIMIT {} OFFSET {}", rng.below(12), rng.below(12)),
            };
            let _note = OnPanic(format!(
                "seed {seed}: ({key}){place} {p} ORDER BY {order}{limit}"
            ));
            for sql in [
                format!("SELECT * FROM t WHERE $ ORDER BY @{limit}"),
                "SELECT count(*), sum(v) FROM t WHERE $".into(),
                "SELECT a.v, b.v FROM t AS a JOIN t AS b ON a.c0 = b.c0 AND a.v <= b.v \
                 WHERE a.v IN (SELECTED) ORDER BY 1, 2"
                    .replace("SELECTED", &format!("{}, {}", rng.below(80), rng.below(80))),
            ] {
                let mut answers = Vec::new();
                for filter in [p.clone(), format!("({p}) IS TRUE")] {
                    let sql = sql.replace('$', &filter);
                    // `coalesce` hides that the order is that of the key.
                    let sql = match answers.is_empty() {
                        true => sql.replace('@', &order),
                        false => {
                            let hidden = sql.replace("a.c0 = b.c0", "(a.c0 = b.c0) IS TRUE");
                            let columns = (0..count).fold(order.clone(), |order, i| {
                                order.replace(&format!("c{i}"), &format!("coalesce(c{i}, NULL)"))
                            });
                            let columns = columns.replace('v', "coalesce(v, NULL)");
                            hidden.replace('@', &columns)
                        }
                    };
                    answers.push(ask(&client, &sql, Protocol::Extended).await.unwrap());
                }
                assert_eq!(answers[0], answers[1], "{sql}");
                found += answers[0].len();
            }
            if round % 10 == 9 {
                load(&client, &["ROLLBACK".into()]).await;
            }
        }
    }
    assert!(
        found > QUERIES * seeds().count(),
        "most queries find nothing"
    );
}

/// Joins fetch the rows with certain keys, or compare the values of whole tables. If `(…) IS TRUE`
/// hides the condition, they have to try all pairs.
#[tokio::test]
async fn ways_to_join_a_ledger_agree() {
    const TABLES: &str = "
        CREATE TABLE accounts (id uuid PRIMARY KEY, balance bigint);
        CREATE TABLE transfers (id uuid PRIMARY KEY, debit uuid, credit uuid, amount bigint);
        CREATE TABLE entries (
            account uuid, id uuid, amount bigint, balance bigint, PRIMARY KEY (account, id)
        )";
    for seed in seeds() {
        let mut rng = Rng(seed);
        let shards = 1 + (seed % 5) as u16;
        let server = match seed % 2 {
            0 => Server::start(shards),
            _ => Server::start_on_disk(shards),
        };
        let client = server.connect().await;
        let mut balances = [0; 6];
        let accounts: Vec<_> = (0..6).map(|n| id(n as u16, n)).collect();
        let (mut transfers, mut entries) = (Vec::new(), Vec::new());
        let mut ids = Vec::new();
        for n in 0..120 {
            let debit = rng.below(accounts.len());
            let credit = (debit + 1 + rng.below(accounts.len() - 1)) % accounts.len();
            let amount = 1 + rng.below(9) as i64;
            let id = id(n, 100 + u64::from(n));
            let (from, to) = (accounts[debit], accounts[credit]);
            transfers.push(format!("('{id}', '{from}', '{to}', {amount})"));
            for (account, amount) in [(debit, -amount), (credit, amount)] {
                balances[account] += amount;
                let (account, balance) = (accounts[account], balances[account]);
                entries.push(format!("('{account}', '{id}', {amount}, {balance})"));
            }
            ids.push(id);
        }
        let accounts_now = accounts.iter().zip(balances);
        let accounts_now = accounts_now.map(|(id, balance)| format!("('{id}', {balance})"));
        load(&client, &[TABLES.into()]).await;
        for (table, rows) in [
            ("accounts", accounts_now.collect()),
            ("transfers", transfers),
            ("entries", entries),
        ] {
            load(
                &client,
                &[format!("INSERT INTO {table} VALUES {}", rows.join(", "))],
            )
            .await;
        }

        let mut rows = 0;
        for _ in 0..QUERIES {
            let kind = rng.pick(&["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]);
            let (table, on) = rng.pick(&[
                ("accounts", "a.id = t.debit"),
                ("accounts", "t.credit = a.id"),
                ("accounts", "a.id = t.debit AND t.amount > 4"),
                ("accounts", "a.id = t.debit AND a.balance > 0"),
                ("accounts", "t.debit = a.id AND t.credit = b.id"),
                ("entries", "a.id = t.id AND a.account = t.debit"),
                ("entries", "a.id = t.id AND a.account = b.id"),
                ("entries", "a.account = t.credit AND a.id <= t.id"),
            ]);
            let filter = rng
                .pick(&[
                    "",
                    "WHERE a.id = '{A}'",
                    "WHERE t.debit = '{A}' AND b.id <> '{B}'",
                    "WHERE t.credit = '{A}' AND t.id <= '{T}'",
                    "WHERE b.id = '{B}' AND a.id IN ('{A}', '{B}', '{T}')",
                    "WHERE t.id IS NULL OR a.id = '{A}'",
                    "WHERE t.id = '{T}'",
                ])
                .replace("{A}", &rng.pick(&accounts).to_string())
                .replace("{B}", &rng.pick(&accounts).to_string())
                .replace("{T}", &rng.pick(&ids).to_string());
            let mut answers = Vec::new();
            for on in [on.to_string(), format!("({on}) IS TRUE")] {
                let sql = format!(
                    "SELECT a.id, a.balance, b.id, b.balance, t.id, t.amount FROM accounts b
                     CROSS JOIN transfers t {kind} {table} a ON {on} {filter}"
                );
                let _note = OnPanic(sql.clone());
                answers.push(sorted(
                    ask(&client, &sql, Protocol::Extended).await.unwrap(),
                ));
            }
            assert!(answers[0] == answers[1], "{kind} {on} {filter}");
            rows += answers[0].len();
        }
        assert!(rows > 1_000, "{rows} rows");
    }
}
