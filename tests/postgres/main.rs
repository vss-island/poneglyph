//! Compares Poneglyph with a real Postgres.
//!
//! These tests need a server, so they only run when asked:
//!
//! ```sh
//! PONEGLYPH_TEST_POSTGRES="host=127.0.0.1 user=postgres" cargo test --test postgres -- --ignored
//! ```

mod alters;
#[path = "../common/mod.rs"]
mod common;
mod matrix;

use std::fmt::Write;
use std::path::Path;

use common::query::{Constants, Generator, random_table, random_transaction};
use common::slt::{Connection, scripts, visible};
use common::{Answer, Protocol, Rng, Server, ask, connect_postgres};
use sqllogictest::{
    DefaultColumnType, ExpectedError, QueryExpect, Record, RecordOutput, Runner, StatementExpect,
    parse_file,
};

/// Set this to write new answers of Postgres into the scripts.
fn updating() -> bool {
    std::env::var_os("PONEGLYPH_UPDATE_SLT").is_some()
}

#[tokio::test]
#[ignore = "needs Postgres"]
async fn written_scripts_have_the_answers_of_postgres() {
    // Scripts look at the types of all schemas, so those of an earlier run would be in the way.
    let client = connect_postgres("script", true).await;
    let old = "SELECT 'DROP SCHEMA ' || quote_ident(nspname) || ' CASCADE' FROM pg_namespace \
               WHERE starts_with(nspname, 'poneglyph_test_script')";
    for row in client.query(old, &[]).await.unwrap() {
        client.batch_execute(row.get(0)).await.unwrap();
    }
    for script in scripts("") {
        let name = script.file_stem().unwrap().to_str().unwrap();
        let schema = format!("script_{name}");
        drop(connect_postgres(&schema, true).await);
        let mut runner = Runner::new(async || {
            Ok(Connection {
                client: connect_postgres(&schema, false).await,
                engine: "postgres",
                protocol: Protocol::Simple,
            })
        });
        if updating() {
            let records = parse_file::<DefaultColumnType>(&script).unwrap();
            let mut text = String::new();
            for mut record in records {
                let output = runner.apply_record(record.clone()).await;
                put_answer(&mut record, output);
                writeln!(text, "{record}").unwrap();
            }
            std::fs::write(&script, text.trim_end().to_string() + "\n").unwrap();
        } else if let Err(e) = runner.run_file_async(&script).await {
            panic!("{}", e.display(false));
        }
    }
}

/// Replaces what a script expects with what happened.
fn put_answer(record: &mut Record<DefaultColumnType>, output: RecordOutput<DefaultColumnType>) {
    let code = |e: &(dyn std::error::Error + 'static)| {
        let e = e.downcast_ref::<tokio_postgres::Error>().unwrap();
        ExpectedError::SqlState(common::state(e))
    };
    match (record, output) {
        (Record::Statement { expected, .. }, RecordOutput::Statement { count, error }) => {
            *expected = match (error, &expected) {
                (Some(e), _) => StatementExpect::Error(code(&*e)),
                (None, StatementExpect::Count(_)) => StatementExpect::Count(count),
                (None, _) => StatementExpect::Ok,
            }
        }
        (Record::Query { expected, .. }, RecordOutput::Query { rows, error, .. }) => {
            match (error, expected) {
                (Some(e), expected) => *expected = QueryExpect::Error(code(&*e)),
                (None, QueryExpect::Results { results, .. }) => {
                    *results = rows.iter().map(|row| row.join(" ")).collect();
                }
                (None, QueryExpect::Error(_)) => panic!("a query that should fail has a result"),
            }
        }
        _ => {}
    }
}

/// The generated scripts are what `matrix.rs` makes, with the answers that Postgres gives now.
#[tokio::test]
#[ignore = "needs Postgres"]
async fn generated_scripts_have_the_answers_of_postgres() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/slt/generated");
    for group in matrix::groups() {
        let postgres = connect_postgres(group.name, true).await;
        let mut script = format!(
            "# {}\n# Made by tests/postgres/matrix.rs with the answers of Postgres. Don't edit it.\n",
            group.about
        );
        for sql in &group.statements {
            let sql = sql.trim_end();
            let answer = ask(&postgres, sql, Protocol::Simple).await;
            let kind = if sql.starts_with("SELECT") {
                "query"
            } else {
                "statement"
            };
            let _ = match (answer, kind) {
                (Err(code), _) => write!(script, "\n{kind} error ({code})\n{sql}\n"),
                (Ok(_), "statement") => write!(script, "\nstatement ok\n{sql}\n"),
                (Ok(rows), _) => {
                    let row = |row: &Vec<String>| {
                        let row: Vec<_> = row.iter().map(|v| visible(v)).collect();
                        row.join(" ") + "\n"
                    };
                    let rows: String = rows.iter().map(row).collect();
                    write!(script, "\nquery ?\n{sql}\n----\n{rows}")
                }
            };
        }
        let path = dir.join(group.name).with_extension("slt");
        if updating() {
            std::fs::write(path, script).unwrap();
        } else {
            let old = std::fs::read_to_string(&path).unwrap_or_default();
            let same = old == script;
            assert!(
                same,
                "{} is out of date, see tests/slt/README.md",
                path.display()
            );
        }
    }
}

fn is_data_error(answer: &Answer) -> bool {
    answer.as_ref().is_err_and(|code| code.starts_with("22"))
}

/// A few of the random statements have more than 100 queries in them, which is too many for Poneglyph.
fn is_too_long(sql: &str, answer: &Answer) -> bool {
    *answer == Err("54001".into()) && sql.matches("SELECT").count() > 100
}

/// Runs the same random statements on both, and collects what differs.
async fn compare_random(nonsense: bool, seeds: u64, queries: usize) {
    let server = Server::start(3);
    let client = server.connect().await;
    let schema = if nonsense { "nonsense" } else { "random" };
    let postgres = connect_postgres(schema, true).await;
    let mut problems = Vec::new();
    let (mut answered, mut one_failed, mut refused) = (0, 0, 0);
    let first = common::first_seed();
    for seed in first..first + seeds * common::scale() {
        let mut rng = Rng(seed);
        let table = format!("r{seed}");
        for sql in random_table(&mut rng, &table) {
            let want = ask(&postgres, &sql, Protocol::Simple).await;
            assert_eq!(ask(&client, &sql, Protocol::Simple).await, want, "{sql}");
        }
        for _ in 0..queries {
            let mut generator = Generator::new(&mut rng, &table, Constants::Literals);
            if nonsense {
                generator = generator.with_nonsense();
            }
            let query = generator.query();
            let mut want = ask(&postgres, &query.sql, Protocol::Simple).await;
            let mut got = ask(&client, &query.sql, Protocol::Extended).await;
            if query.unordered {
                want = want.map(common::sorted);
                got = got.map(common::sorted);
            }
            match (&want, &got) {
                _ if want == got => {
                    answered += usize::from(want.is_ok());
                    continue;
                }
                // Either one may skip or reorder the part that fails.
                _ if query.can_fail && (is_data_error(&want) || is_data_error(&got)) => {
                    one_failed += 1;
                    continue;
                }
                _ if is_too_long(&query.sql, &got) => {
                    refused += usize::from(want.is_ok());
                    continue;
                }
                // Refusing what Postgres allows is safe, and `matrix.rs` covers the ordinary cases.
                (_, Err(code)) if nonsense && code.starts_with("42") => {
                    refused += usize::from(want.is_ok());
                    continue;
                }
                _ => {}
            }
            let sql = &query.sql;
            problems.push(format!(
                "seed {seed}: {sql}\n  Postgres:  {want:?}\n  Poneglyph: {got:?}"
            ));
        }
    }
    println!("{answered} answers, {one_failed} times only one failed, {refused} refused");
    let count = problems.len();
    problems.truncate(20);
    assert!(count == 0, "{count} differences:\n{}", problems.join("\n"));
    assert!(answered > one_failed, "too few queries have an answer");
}

#[tokio::test]
#[ignore = "needs Postgres"]
async fn random_queries_have_the_answers_of_postgres() {
    compare_random(false, 40, 100).await;
}

/// Now and then an operand has the wrong type. What Postgres refuses, Poneglyph must refuse too.
#[tokio::test]
#[ignore = "needs Postgres"]
async fn nonsense_is_refused_as_in_postgres() {
    compare_random(true, 20, 100).await;
}

/// Runs the same random transactions on both. Each reads what it has written itself.
#[tokio::test]
#[ignore = "needs Postgres"]
async fn random_changes_have_the_results_of_postgres() {
    const TRANSACTIONS: usize = 60;
    let server = Server::start(3);
    let client = server.connect().await;
    let postgres = connect_postgres("changes", true).await;
    let (mut committed, mut failed, mut changed) = (0, 0, 0);
    let first = common::first_seed();
    for seed in first..first + 40 * common::scale() {
        let mut rng = Rng(seed);
        let table = format!("r{seed}");
        for sql in random_table(&mut rng, &table) {
            for client in [&postgres, &client] {
                ask(client, &sql, Protocol::Simple).await.expect(&sql);
            }
        }
        for _ in 0..TRANSACTIONS {
            let statements = random_transaction(&mut rng, &table);
            let end = rng.pick(&["COMMIT", "COMMIT", "COMMIT", "ROLLBACK"]);
            let is_alone = statements.len() == 1;
            let (begin, end) = match is_alone {
                true => ("SELECT 1", "SELECT 1"),
                false => ("BEGIN", end),
            };
            let both = async |sql: &str| {
                let want = ask(&postgres, sql, Protocol::Simple).await;
                (want, ask(&client, sql, Protocol::Extended).await)
            };
            let _ = both(begin).await;
            let mut has_failed = false;
            for query in &statements {
                let sql = &query.sql;
                let (want, got) = both(sql).await;
                let _note = common::OnPanic(format!("seed {seed}: {sql}"));
                if let (Ok(want), Ok(got)) = (&want, &got) {
                    let (mut want, mut got) = (want.clone(), got.clone());
                    if query.unordered {
                        (want, got) = (common::sorted(want), common::sorted(got));
                    }
                    assert_eq!(got, want);
                    changed += usize::from(sql.contains("RETURNING") && !want.is_empty());
                    continue;
                }
                // Poneglyph may only find at COMMIT that a key is taken, and it doesn't mind if two
                // rows of one statement swap their keys.
                let is_taken = |answer: &Answer| *answer == Err("23505".into());
                let excused = is_too_long(sql, &got)
                    || query.can_fail && (is_data_error(&want) || is_data_error(&got));
                assert!(
                    want == got || excused || is_taken(&want),
                    "{want:?} {got:?}"
                );
                has_failed = true;
                break;
            }
            if has_failed {
                let _ = both("ROLLBACK").await;
                failed += 1;
                if is_alone {
                    // One of them may have done it.
                    let sql = format!("SELECT * FROM {table} ORDER BY k");
                    let (want, got) = both(&sql).await;
                    if want != got {
                        let _ = both(&format!("DELETE FROM {table}")).await;
                    }
                }
                continue;
            }
            let _note = common::OnPanic(format!("seed {seed}: {statements:#?}"));
            let (want, got) = both(end).await;
            assert_eq!(got, want);
            committed += 1;
            let (want, got) = both(&format!("SELECT * FROM {table} ORDER BY k")).await;
            assert_eq!(got, want);
        }
    }
    println!("{committed} transactions, {failed} failed, {changed} statements changed something");
    assert!(committed > failed, "most transactions fail");
}
