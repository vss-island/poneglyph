//! Changes tables at random in both databases, and uses them in between.

use tokio_postgres::Client;

use crate::common::{
    OnPanic, Protocol, Rng, Server, ask, connect_postgres, first_seed, scale, sorted,
};

const TABLES: [&str; 3] = ["t", "u", "v"];
const COLUMNS: [&str; 4] = ["a", "b", "c", "\"E\""];

fn column(rng: &mut Rng) -> &'static str {
    match rng.one_in(12) {
        true => "id",
        false => rng.pick(&COLUMNS),
    }
}

fn constant(rng: &mut Rng) -> String {
    let small = rng.below(12);
    match rng.below(12) {
        0 => "NULL".into(),
        1 => "40000".into(),
        2 => "3000000000".into(),
        3 => "'text'".into(),
        4 => "true".into(),
        5 => "12.25".into(),
        6 => "'2026-12-28'".into(),
        7..=9 => format!("'{small}'"),
        _ => small.to_string(),
    }
}

fn data_type(rng: &mut Rng) -> &'static str {
    rng.pick(&[
        "smallint",
        "int",
        "bigint",
        "text",
        "varchar(3)",
        "varchar(5)",
        "numeric(4, 2)",
        "numeric(6, 2)",
        "numeric",
        "date",
        "boolean",
    ])
}

fn condition(rng: &mut Rng, table: &str, column: &str) -> String {
    match rng.below(4) {
        0 => format!("{column} IS NOT NULL"),
        1 => format!("{table}.{column} <> {}", constant(rng)),
        2 => format!("{column} > {}", rng.below(5)),
        _ => format!("{column} IS NULL OR {column} IN ({}, 5, 6)", constant(rng)),
    }
}

fn new_column(rng: &mut Rng, table: &str) -> String {
    let name = column(rng);
    let mut sql = format!("{name} {}", data_type(rng));
    if rng.one_in(2) {
        sql += &format!(" DEFAULT {}", constant(rng));
    }
    if rng.one_in(4) {
        sql += " NOT NULL";
    }
    if rng.one_in(5) {
        sql += &format!(" CHECK ({})", condition(rng, table, name));
    }
    if rng.one_in(5) {
        sql += &format!(" REFERENCES {}{}", rng.pick(&TABLES), rng.pick(&DEFERRALS));
    }
    sql
}

const DEFERRALS: [&str; 4] = ["", "", " DEFERRABLE", " DEFERRABLE INITIALLY DEFERRED"];

fn create(rng: &mut Rng, table: &str) -> String {
    let id = rng.pick(&["smallint", "int", "bigint"]);
    let mut sql = format!("CREATE TABLE {table} (id {id} PRIMARY KEY");
    for _ in 0..1 + rng.below(4) {
        sql += &format!(", {}", new_column(rng, table));
    }
    if rng.one_in(3) {
        let (a, b) = (column(rng), column(rng));
        sql += &format!(", CONSTRAINT two CHECK ({a} IS NOT NULL OR {table}.{b} IS NULL)");
    }
    if rng.one_in(3) {
        // Poneglyph leaves out a constraint on the primary key, with its name.
        sql += &format!(", CONSTRAINT one UNIQUE ({})", rng.pick(&COLUMNS));
    }
    if rng.one_in(4) {
        sql += &format!(", UNIQUE ({}, {})", column(rng), column(rng));
    }
    sql + ")"
}

/// The names that Postgres gives, and some others.
fn constraint(rng: &mut Rng, table: &str) -> String {
    let column = column(rng).trim_matches('"');
    match rng.below(6) {
        0 => format!("\"{table}_{column}_check\""),
        1 => format!("\"{table}_{column}_fkey\""),
        2 => format!("\"{table}_{column}_key\""),
        3 => "one".into(),
        4 => "two".into(),
        _ => "three".into(),
    }
}

fn alter(rng: &mut Rng) -> String {
    let table = rng.pick(&TABLES);
    let rename = match rng.below(12) {
        0 | 1 => Some(format!("RENAME TO {}", rng.pick(&TABLES))),
        2 | 3 => Some(format!("RENAME {} TO {}", column(rng), column(rng))),
        4 => {
            let (old, new) = (constraint(rng, table), constraint(rng, table));
            Some(format!("RENAME CONSTRAINT {old} TO {new}"))
        }
        _ => None,
    };
    if let Some(rename) = rename {
        return format!("ALTER TABLE {table} {rename}");
    }
    if rng.one_in(3) {
        let column = column(rng);
        let name = match rng.one_in(2) {
            true => format!("CONSTRAINT {} ", constraint(rng, table)),
            false => String::new(),
        };
        let unchecked = rng.pick(&["", "", " NOT VALID"]);
        let change = match rng.below(12) {
            0 | 1 => format!("ALTER {column} SET NOT NULL"),
            2..=4 => {
                let condition = condition(rng, table, column);
                format!("ADD {name}CHECK ({condition}){unchecked}")
            }
            5 | 6 => {
                let other = rng.pick(&TABLES);
                let deferral = rng.pick(&DEFERRALS);
                format!("ADD {name}FOREIGN KEY ({column}) REFERENCES {other}{deferral}{unchecked}")
            }
            7 => format!("VALIDATE CONSTRAINT {}", constraint(rng, table)),
            8 => format!("ADD {name}UNIQUE ({column}, {})", self::column(rng)),
            9 => format!("ADD {} {} {name}UNIQUE", self::column(rng), data_type(rng)),
            _ => format!("ADD {name}UNIQUE ({column})"),
        };
        return format!("ALTER TABLE {table} {change}");
    }
    let count = 1 + rng.below(3) / 2 * (1 + rng.below(2));
    let changes = (0..count).map(|_| {
        let name = column(rng);
        match rng.below(14) {
            0..=4 => format!("ADD {}", new_column(rng, table)),
            5 | 6 => format!("DROP {name}"),
            7 => format!("DROP COLUMN IF EXISTS {name}"),
            8 => format!("ALTER {name} SET DEFAULT {}", constant(rng)),
            9 => format!("ALTER {name} DROP DEFAULT"),
            10 => format!("ALTER {name} DROP NOT NULL"),
            11 | 12 => format!("ALTER {name} TYPE {}", data_type(rng)),
            _ => format!("DROP CONSTRAINT {}", constraint(rng, table)),
        }
    });
    let changes = changes.collect::<Vec<_>>().join(", ");
    format!("ALTER TABLE {table} {changes}")
}

fn change_tables(rng: &mut Rng) -> String {
    let table = rng.pick(&TABLES);
    let index = rng.pick(&["i", "j"]);
    match rng.below(16) {
        0 | 1 => create(rng, table),
        2 => format!("DROP TABLE {table}"),
        3 => format!("DROP TABLE {table} CASCADE"),
        4 | 5 => {
            let (a, b) = (column(rng), column(rng));
            format!("CREATE INDEX {index} ON {table} ({a}, {b})")
        }
        6 => format!("DROP INDEX {index}"),
        7 => format!(
            "ALTER INDEX {index} RENAME TO {}",
            rng.pick(&["i", "j", "one"])
        ),
        _ => alter(rng),
    }
}

fn use_rows(rng: &mut Rng) -> String {
    let table = rng.pick(&TABLES);
    let (a, b) = (column(rng), column(rng));
    let (x, y, id) = (constant(rng), constant(rng), rng.below(12));
    match rng.below(12) {
        0..=3 => format!("INSERT INTO {table} (id) VALUES ({id})"),
        4 | 5 => format!("INSERT INTO {table} (id, {a}) VALUES ({id}, {x})"),
        6 => format!("INSERT INTO {table} VALUES ({id}, {x}, {y})"),
        7 => format!("UPDATE {table} SET {a} = {x} WHERE {b} = {y}"),
        8 => format!("UPDATE {table} SET {a} = {b} WHERE id = {id}"),
        9 => format!("UPDATE {table} SET {a} = {a} + 1 WHERE id = {id}"),
        10 => format!("DELETE FROM {table} WHERE id = {id}"),
        _ => format!(
            "INSERT INTO {table} (id, {a}) VALUES ({id}, {x}) ON CONFLICT (id) DO UPDATE SET {b} = excluded.{b}"
        ),
    }
}

/// What a client can see of the tables.
async fn compare(one: &Client, postgres: &Client, rng: &mut Rng) {
    for table in TABLES {
        let (a, x) = (column(rng), constant(rng));
        for sql in [
            format!("SELECT * FROM {table}"),
            format!("SELECT * FROM {table} WHERE {a} = {x}"),
            format!("SELECT x.id, y.* FROM {table} x JOIN {table} y ON x.{a} = y.{a}"),
            format!(
                "SELECT column_name, is_nullable FROM information_schema.columns
                 WHERE table_name = '{table}' AND table_schema = current_schema()"
            ),
        ] {
            let mine = ask(one, &sql, Protocol::Simple).await.map(sorted);
            let other = ask(postgres, &sql, Protocol::Simple).await.map(sorted);
            if let (Err(_), Err(_)) = (&mine, &other) {
                continue;
            }
            assert_eq!(mine, other, "{sql}");
        }
    }
}

#[tokio::test]
#[ignore = "needs Postgres"]
async fn altered_tables_are_like_those_of_postgres() {
    let (mut done, mut failed, mut refused) = (0, 0, 0);
    let first = first_seed();
    for seed in first..first + 40 * scale() {
        let mut rng = Rng(seed);
        let mut server = Server::start_on_disk(1 + rng.below(4) as u16);
        let mut one = server.connect().await;
        let postgres = connect_postgres("alters", true).await;
        let mut log = Vec::new();
        for table in TABLES {
            log.push(format!(
                "CREATE TABLE {table} (id int PRIMARY KEY, a int, b text)"
            ));
            for client in [&one, &postgres] {
                ask(client, log.last().unwrap(), Protocol::Simple)
                    .await
                    .unwrap();
            }
        }
        for _ in 0..80 {
            if rng.one_in(40) {
                server = server.restarted();
                one = server.connect().await;
            }
            // Changes of tables and rows can't always be in one transaction, and rows that are there already are
            // only found at the COMMIT.
            let is_change = rng.one_in(2);
            let count = match is_change && rng.one_in(3) {
                true => 2 + rng.below(3),
                false => 1,
            };
            let statement = |_| match is_change {
                true => change_tables(&mut rng),
                false => use_rows(&mut rng),
            };
            let mut statements: Vec<_> = (0..count).map(statement).collect();
            if count > 1 {
                statements.insert(0, "BEGIN".into());
                statements.push(rng.pick(&["COMMIT", "COMMIT", "ROLLBACK"]).into());
            }
            for sql in statements {
                log.push(sql.clone());
                let _note = OnPanic(format!("seed {seed}: {}", log.join(";\n")));
                let on_postgres = async |sql| ask(&postgres, sql, Protocol::Simple).await;
                let mine = ask(&one, &sql, Protocol::Simple).await;
                if count == 1 {
                    on_postgres("BEGIN").await.unwrap();
                }
                let other = on_postgres(&sql).await;
                // A statement with several mistakes can fail for any of them. And a default that doesn't fit is
                // refused at once, but Postgres takes it if there are no rows.
                let has = |part| sql.contains(part);
                let has_several = sql.starts_with("ALTER TABLE")
                    && (has(", ADD ") || has(", ALTER ") || has(", DROP "));
                let is_mistake = |code: &String| {
                    let is = |class| code.starts_with(class);
                    is("0A") || is("22") || is("42") || is("23")
                };
                // Postgres drops columns before it makes the other changes.
                let is_needed = |code: &String| has_several && code == "2BP01";
                let is_early = is_change && sql.contains("DEFAULT");
                let is_excused = match (&mine, &other) {
                    (Err(code), _) if code == "0A000" => true,
                    (Err(a), Err(b)) => is_mistake(a) && (is_mistake(b) || is_needed(b)),
                    // A new column can't break its CHECK in a table without rows, but Poneglyph doesn't look.
                    (Err(code), Ok(_)) if code == "23514" => is_change && sql.contains("CHECK"),
                    // Poneglyph can look at a foreign key again that isn't valid yet.
                    (Err(code), Ok(_)) if code == "23503" => {
                        !is_change && !sql.starts_with("DELETE")
                    }
                    (Err(code), Ok(_)) => is_early && code.starts_with("22"),
                    // Postgres computes constants also if it finds no row to put them into.
                    (Ok(_), Err(code)) => sql.starts_with("UPDATE") && code.starts_with("22"),
                    _ => false,
                };
                if !is_excused {
                    assert_eq!(mine, other, "{sql}");
                } else if mine != other && mine != Err("0A000".into()) {
                    println!("{mine:?} instead of {other:?}: {sql}");
                }
                match &mine {
                    Ok(_) => done += 1,
                    Err(code) if code == "0A000" => refused += 1,
                    Err(_) => failed += 1,
                }
                if count == 1 {
                    let end = if mine.is_ok() && other.is_ok() {
                        "COMMIT"
                    } else {
                        "ROLLBACK"
                    };
                    on_postgres(end).await.unwrap();
                }
                if mine.is_err() {
                    log.pop();
                    if count > 1 && sql != "COMMIT" {
                        log.push("ROLLBACK".into());
                        ask(&one, "ROLLBACK", Protocol::Simple).await.unwrap();
                        on_postgres("ROLLBACK").await.unwrap();
                    }
                    break;
                }
            }
            let _note = OnPanic(format!("seed {seed}: {}", log.join(";\n")));
            compare(&one, &postgres, &mut rng).await;
        }
    }
    println!("{done} statements done, {failed} failed, {refused} not supported");
    assert!(done > 500);
}
