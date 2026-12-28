//! Lets the sqllogictest runner use a connection.

use std::path::{Path, PathBuf};

use sqllogictest::{AsyncDB, DBOutput, DefaultColumnType};
use tokio_postgres::Client;

use super::Protocol;

/// Scripts separate columns with a space and ignore more of them, so a text needs quotes if it is
/// empty or has a space in it.
pub fn visible(value: &str) -> String {
    let is_time = value.len() >= 22 && value.ends_with("+00") && value.as_bytes()[10] == b' ';
    if value.is_empty() || value.contains(char::is_whitespace) && !is_time {
        return format!("{value:?}");
    }
    value.into()
}

pub struct Connection {
    pub client: Client,
    pub engine: &'static str,
    pub protocol: Protocol,
}

#[async_trait::async_trait]
impl AsyncDB for Connection {
    type Error = tokio_postgres::Error;
    type ColumnType = DefaultColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<DefaultColumnType>, Self::Error> {
        let (rows, count) = match self.protocol {
            Protocol::Simple => super::simple(&self.client, sql).await?,
            Protocol::Extended => super::extended(&self.client, sql, &[]).await?,
        };
        let Some(first) = rows.first() else {
            return Ok(DBOutput::StatementComplete(count));
        };
        Ok(DBOutput::Rows {
            types: vec![DefaultColumnType::Any; first.len()],
            rows: rows
                .into_iter()
                .map(|row| row.into_iter().map(|v| visible(&v)).collect())
                .collect(),
        })
    }

    async fn shutdown(&mut self) {}

    fn engine_name(&self) -> &str {
        self.engine
    }

    fn error_sql_state(e: &Self::Error) -> Option<String> {
        Some(super::state(e))
    }
}

/// The scripts in a directory below `tests/slt`.
pub fn scripts(dir: &str) -> Vec<PathBuf> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/slt")
        .join(dir);
    let files = std::fs::read_dir(dir).unwrap().map(|f| f.unwrap().path());
    let mut scripts: Vec<_> = files
        .filter(|path| path.extension().is_some_and(|e| e == "slt"))
        .collect();
    scripts.sort();
    assert!(!scripts.is_empty(), "the scripts are missing");
    scripts
}
