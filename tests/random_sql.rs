//! Asks the same thing in several ways, which must give the same answer.
//!
//! This needs no other database to compare with. A wrong answer shows up because the ways go through
//! different code: another number of shards, text or binary, constants or parameters, before or after
//! a restart, and a lookup by key or a search through every row.

mod common;

use common::query::{Constants, Generator, random_table, random_transaction};
use common::{Answer, OnPanic, Protocol, Rng, Server, ask, sorted, state};
use poneglyph::{AccountId, ShardId, Uuid};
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
                assert!(query.can_fail && query.sql.starts_with("SELECT"));
                end = "ROLLBACK";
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
/// hides it from the planner, so the database looks at every row and sorts them.
#[tokio::test]
async fn ways_to_find_rows_agree() {
    const VALUES: [(&str, &[&str]); 8] = [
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
        for v in 0..80 {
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

/// A search for transfers can use an id, an account or a range of times, and read them in order.
/// `(…) IS TRUE` hides all of that from the planner, so the database looks at every transfer.
#[tokio::test]
async fn ways_to_find_transfers_agree() {
    for seed in seeds() {
        let mut rng = Rng(seed);
        let shards = 1 + (seed % 5) as u16;
        let server = match seed % 2 {
            0 => Server::start(shards),
            _ => Server::start_on_disk(shards),
        };
        let client = server.connect().await;
        let id = |kind: u128, n: usize| {
            let id = AccountId(kind << 100 | (n as u128) << 16);
            Uuid::from(id.on_shard(ShardId(n as u16 % shards)))
        };
        let accounts: Vec<_> = (0..6).map(|n| id(1, n)).collect();
        let rows: Vec<_> = accounts
            .iter()
            .map(|a| format!("('{a}', 1, 'none')"))
            .collect();
        let columns = "accounts (id, ledger, balance_limit)";
        load(
            &client,
            &[format!("INSERT INTO {columns} VALUES {}", rows.join(","))],
        )
        .await;
        let mut count = 0;
        while count < 120 {
            // Transfers of one statement have the same time.
            let rows: Vec<_> = (0..1 + rng.below(5))
                .map(|_| {
                    count += 1;
                    let debit = rng.below(accounts.len());
                    let credit = (debit + 1 + rng.below(accounts.len() - 1)) % accounts.len();
                    let (debit, credit) = (accounts[debit], accounts[credit]);
                    let amount = 1 + rng.below(9);
                    format!("('{}', '{debit}', '{credit}', {amount})", id(2, count))
                })
                .collect();
            load(
                &client,
                &[format!("INSERT INTO transfers VALUES {}", rows.join(","))],
            )
            .await;
        }
        let sql = "SELECT posted_at FROM transfers";
        let times = ask(&client, sql, Protocol::Simple).await.unwrap().concat();

        ways_to_join_the_ledger_agree(&client, &mut rng, &accounts, &times).await;
        balances_of_the_past_add_up(&client, &accounts, &times).await;
        for _ in 0..QUERIES {
            let conditions: Vec<_> = (0..1 + rng.below(4))
                .map(|_| {
                    let account = rng.pick(&accounts);
                    let time = rng.pick(&times);
                    let op = rng.pick(&["=", "<", "<=", ">", ">=", "<>"]);
                    match rng.below(9) {
                        0 | 1 => format!("debit_account = '{account}'"),
                        2 => format!("credit_account = '{account}'"),
                        3 => format!("'{account}' = debit_account"),
                        4 => format!("id = '{}'", id(2, 1 + rng.below(count + 2))),
                        5 => format!("posted_at {op} '{time}'"),
                        6 => format!("'{time}' {op} posted_at"),
                        7 => format!("posted_at BETWEEN '{time}' AND '{}'", rng.pick(&times)),
                        _ => format!("amount {op} {}", rng.below(10)),
                    }
                })
                .collect();
            let glue = if rng.one_in(8) { " OR " } else { " AND " };
            let p = conditions.join(glue);
            let direction = rng.pick(&["", " DESC"]);
            let limit = match rng.below(3) {
                0 => format!(" LIMIT {}", rng.below(12)),
                1 => format!(" LIMIT {} OFFSET {}", rng.below(12), rng.below(12)),
                _ => String::new(),
            };
            let _note = OnPanic(format!("seed {seed}: {p}{direction}{limit}"));
            for (output, tail) in [
                (
                    "id, debit_account, credit_account, amount, posted_at",
                    String::new(),
                ),
                (
                    "count(*), sum(amount), min(posted_at), max(posted_at)",
                    String::new(),
                ),
                // Transfers with the same time can come in any order, so only the times count.
                (
                    "posted_at",
                    format!(" ORDER BY posted_at{direction}{limit}"),
                ),
                ("id", format!(" ORDER BY posted_at{direction}, id{limit}")),
                ("id", format!(" ORDER BY id{direction}{limit}")),
            ] {
                let mut answers = Vec::new();
                for filter in [p.clone(), format!("({p}) IS TRUE")] {
                    let sql = format!("SELECT {output} FROM transfers WHERE {filter}{tail}");
                    let rows = ask(&client, &sql, Protocol::Extended).await.unwrap();
                    answers.push(if tail.is_empty() { sorted(rows) } else { rows });
                }
                assert_eq!(answers[0], answers[1], "{output}{tail}");
            }
        }
    }
}

/// Joins fetch the rows with certain keys, or compare the values of whole tables. If `(…) IS TRUE`
/// hides the condition, they have to try all pairs.
async fn ways_to_join_the_ledger_agree(
    client: &Client,
    rng: &mut Rng,
    accounts: &[Uuid],
    times: &[String],
) {
    let mut rows = 0;
    for _ in 0..QUERIES / 2 {
        let accounts_then = format!("accounts_at('{}')", rng.pick(times));
        let accounts_table = rng.pick(&["accounts", &accounts_then]);
        let kind = rng.pick(&["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]);
        let on = rng.pick(&[
            "a.id = t.debit_account",
            "t.credit_account = a.id",
            "a.id = t.debit_account AND t.amount > 4",
            "a.id = t.debit_account AND a.balance > 0",
            "t.debit_account = a.id AND t.credit_account = b.id",
        ]);
        let (account, other) = (rng.pick(accounts), rng.pick(accounts));
        let filter = rng
            .pick(&[
                "",
                "WHERE a.id = '{A}'",
                "WHERE t.debit_account = '{A}' AND b.id <> '{B}'",
                "WHERE t.credit_account = '{A}' AND t.posted_at <= '{T}'",
                "WHERE b.id = '{B}' AND a.id IN ('{A}', '{B}')",
                "WHERE t.id IS NULL OR a.id = '{A}'",
            ])
            .replace("{A}", &account.to_string())
            .replace("{B}", &other.to_string())
            .replace("{T}", &rng.pick(times));
        let mut answers = Vec::new();
        for on in [on.to_string(), format!("({on}) IS TRUE")] {
            let sql = format!(
                "SELECT a.id, a.balance, b.id, b.balance, t.id, t.amount FROM accounts b
                 CROSS JOIN transfers t {kind} {accounts_table} a ON {on} {filter}"
            );
            let _note = OnPanic(sql.clone());
            answers.push(sorted(ask(client, &sql, Protocol::Extended).await.unwrap()));
        }
        assert!(answers[0] == answers[1], "{kind} {on} {filter}");
        rows += answers[0].len();
    }
    assert!(rows > 1_000, "{rows} rows");
}

/// `accounts_at` gives what one gets by adding up the transfers until then.
async fn balances_of_the_past_add_up(client: &Client, accounts: &[Uuid], times: &[String]) {
    let sql = "SELECT debit_account, credit_account, amount, posted_at FROM transfers";
    let transfers = ask(client, sql, Protocol::Simple).await.unwrap();
    for time in times.iter().step_by(7) {
        let mut expected = Vec::new();
        for account in accounts {
            let account = account.to_string();
            let total = |side: usize| -> u32 {
                // All times have the same length, so their texts have the same order.
                let counts = |t: &&Vec<String>| t[side] == account && t[3] <= *time;
                let amounts = transfers.iter().filter(counts);
                amounts.map(|t| t[2].parse::<u32>().unwrap()).sum()
            };
            let (debits, credits) = (total(0), total(1));
            let balance = i64::from(credits) - i64::from(debits);
            let numbers = [balance, debits.into(), credits.into()].map(|n| n.to_string());
            let row = [std::slice::from_ref(&account), &numbers[..]].concat();
            let sql = format!(
                "SELECT id, balance, debits_posted, credits_posted FROM accounts_at('{time}')"
            );
            let one = format!("{sql} WHERE id = '{account}'");
            let one = ask(client, &one, Protocol::Extended).await.unwrap();
            assert_eq!(one, std::slice::from_ref(&row), "{time}");
            expected.push(row);
            if expected.len() == accounts.len() {
                let all = ask(client, &sql, Protocol::Extended).await.unwrap();
                assert_eq!(sorted(all), sorted(expected.clone()), "{time}");
            }
        }
    }
}
