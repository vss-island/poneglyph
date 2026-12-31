//! Runs the SQL in the documentation, so that readers can trust it.
//!
//! The blocks marked `sql` of a page run one after another, on a new database for each page. A block marked
//! `text` right after one has what its last statement answers, as `psql` shows it: the rows, or the
//! error with its code. Other blocks have to succeed. Blocks marked `sql,ignore` don't run.

mod common;

use std::path::{Path, PathBuf};

use common::Server;
use tokio_postgres::{Client, SimpleQueryMessage};

/// A block of code, without its indentation.
struct Block {
    line: usize,
    language: String,
    code: String,
    /// Whether only empty lines are between this block and the one before.
    follows: bool,
}

fn blocks(page: &str) -> Vec<Block> {
    let mut blocks = Vec::<Block>::new();
    let mut open = None;
    let mut follows = false;
    for (i, line) in page.lines().enumerate() {
        let text = line.trim_start();
        if let Some(indentation) = open {
            if text == "```" {
                open = None;
                follows = true;
            } else {
                let code = &mut blocks.last_mut().unwrap().code;
                *code += line.get(indentation..).unwrap_or_default();
                *code += "\n";
            }
        } else if let Some(language) = text.strip_prefix("```") {
            open = Some(line.len() - text.len());
            blocks.push(Block {
                line: i + 1,
                language: language.into(),
                code: String::new(),
                follows,
            });
        } else if !text.is_empty() {
            follows = false;
        }
    }
    assert!(open.is_none(), "a block of code has no end");
    blocks
}

/// The statements of a block. In the documentation, each one ends at the end of a line or before a comment.
fn statements(code: &str) -> Vec<String> {
    let mut statements = vec![String::new()];
    for line in code.lines() {
        let line = line.split("--").next().unwrap().trim_end();
        let statement = statements.last_mut().unwrap();
        *statement += line;
        *statement += "\n";
        if line.ends_with(';') {
            statements.push(String::new());
        }
    }
    let rest = statements.pop().unwrap();
    assert!(rest.trim().is_empty(), "this has no semicolon: {rest}");
    statements
}

/// Rows as `psql` shows them, but without the spaces that align them: names, then values.
async fn answer(client: &Client, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let messages = client.simple_query(sql).await.map_err(|e| {
        let e = e.as_db_error().expect("the server did not answer");
        format!("ERROR:  {}: {}", e.code().code(), e.message())
    })?;
    let mut rows = Vec::new();
    for message in messages {
        match message {
            SimpleQueryMessage::RowDescription(columns) => {
                rows.push(columns.iter().map(|c| c.name().to_string()).collect());
            }
            SimpleQueryMessage::Row(row) => {
                let values = (0..row.len()).map(|i| row.get(i).unwrap_or_default().to_string());
                rows.push(values.collect());
            }
            _ => {}
        }
    }
    Ok(rows)
}

fn shown(text: &str) -> Vec<Vec<String>> {
    let is_row = |line: &&str| !line.starts_with("--") && *line != "(0 rows)";
    let cells = |line: &str| line.split('|').map(|c| c.trim().to_string()).collect();
    text.lines().filter(is_row).map(cells).collect()
}

async fn run(path: &Path) -> usize {
    let page = std::fs::read_to_string(path).unwrap();
    let blocks = blocks(&page);
    if !blocks.iter().any(|b| b.language == "sql") {
        return 0;
    }
    let server = Server::start(4);
    let client = server.connect().await;
    let mut count = 0;
    for (i, block) in blocks.iter().enumerate() {
        if block.language != "sql" {
            continue;
        }
        let place = format!("{}:{}", path.display(), block.line);
        let expected = blocks.get(i + 1);
        let expected = expected.filter(|b| b.follows && b.language == "text");
        let mut statements = statements(&block.code);
        let last = statements.pop().unwrap();
        for sql in statements {
            if let Err(e) = answer(&client, &sql).await {
                panic!("{place}: {e}\n{sql}");
            }
        }
        let found = answer(&client, &last).await;
        match (found, expected.map(|b| b.code.as_str())) {
            (Ok(_), None) => {}
            (Err(e), Some(text)) if text.starts_with("ERROR:") => {
                assert_eq!(e, text.trim_end(), "{place}");
            }
            (Ok(rows), Some(text)) => {
                // Those of EXPLAIN begin with spaces.
                let trimmed = |row: Vec<String>| row.iter().map(|c| c.trim().into()).collect();
                let rows: Vec<Vec<String>> = rows.into_iter().map(trimmed).collect();
                assert_eq!(rows, shown(text), "{place}");
            }
            (Err(e), _) => panic!("{place}: {e}\n{last}"),
        }
        count += 1;
    }
    // Some pages end with an example of a failed transaction.
    let _ = client.simple_query("ROLLBACK").await;
    count
}

fn pages(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            pages(&path, found);
        } else if path.extension().is_some_and(|e| e == "md") {
            found.push(path);
        }
    }
}

fn docs() -> Vec<PathBuf> {
    let mut found = Vec::new();
    pages(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("docs"),
        &mut found,
    );
    found.sort();
    found
}

#[tokio::test]
async fn the_sql_in_the_docs_does_what_they_say() {
    let mut count = 0;
    for page in docs() {
        count += run(&page).await;
    }
    assert!(count > 50, "only {count} examples were found");
}

/// The page shows the files that readers can load, so the test above also tries those.
#[test]
fn the_ledger_template_is_on_its_page() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let page = std::fs::read_to_string(dir.join("docs/guides/ledger-template.md")).unwrap();
    for file in ["schema.sql", "chart.sql", "rights.sql", "statements.sql"] {
        let sql = std::fs::read_to_string(dir.join("templates/ledger").join(file)).unwrap();
        assert!(
            page.contains(&format!("```sql\n{sql}```")),
            "{file} differs"
        );
    }
}

/// Kozuki makes no page for a file that isn't in the summary, and doesn't say so.
#[test]
fn every_page_is_in_the_summary() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs");
    let summary = std::fs::read_to_string(dir.join("SUMMARY.md")).unwrap();
    for page in docs() {
        let name = page.strip_prefix(&dir).unwrap().to_str().unwrap();
        if name != "SUMMARY.md" {
            assert!(
                summary.contains(&format!("({name})")),
                "{name} is not there"
            );
        }
    }
}

/// Links to other pages and to their headings.
#[test]
fn links_in_the_docs_lead_somewhere() {
    let mut pages = docs();
    pages.push(Path::new(env!("CARGO_MANIFEST_DIR")).join("README.md"));
    for page in pages {
        let text = std::fs::read_to_string(&page).unwrap();
        for link in text.split("](").skip(1) {
            let link = link.split(')').next().unwrap();
            if link.contains("://") {
                continue;
            }
            let (file, heading) = link.split_once('#').unwrap_or((link, ""));
            let target = match file {
                "" => page.clone(),
                file => page.parent().unwrap().join(file),
            };
            assert!(target.exists(), "{}: {link} leads nowhere", page.display());
            if heading.is_empty() {
                continue;
            }
            let content = std::fs::read_to_string(&target).unwrap();
            let headings = content.lines().filter(|l| l.starts_with('#'));
            let mut anchors = headings.map(|l| anchor(l.trim_start_matches('#')));
            assert!(
                anchors.any(|a| a == heading),
                "{}: {link} has no such heading",
                page.display()
            );
        }
    }
}

/// What Kozuki and GitHub make of a heading.
fn anchor(heading: &str) -> String {
    let heading = heading.trim().to_lowercase();
    let kept = heading.chars().filter_map(|c| match c {
        ' ' => Some('-'),
        c if c.is_alphanumeric() || c == '-' || c == '_' => Some(c),
        _ => None,
    });
    kept.collect()
}
