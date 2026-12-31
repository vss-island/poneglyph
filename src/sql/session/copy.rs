//! Running `COPY`. The rows of `COPY … FROM STDIN` come in messages after the statement, so it stays open meanwhile.

use std::sync::Arc;

use sqlparser::ast::Statement;

use super::{Open, Outcome, Part, Session, tables_changed};
use crate::shard::MAX_TRANSACTION;
use crate::sql::copy::CopyReader;
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::interrupt::{self, Interrupt};
use crate::sql::ledger_error;
use crate::sql::name::Name;
use crate::sql::plan::{CopyFrom, CopyTo, Insert};
use crate::sql::settings::COPY_IN_PARTS;
use crate::sql::value::Value;
use crate::types::{Reject, Write};

/// How many rows and bytes are inserted together.
const MAX_ROWS: usize = 1_000;
const MAX_BYTES: usize = 128 << 10;

/// A `COPY … FROM STDIN` that waits for its rows.
pub(super) struct Copy {
    table: Name,
    /// Inserts one row, whose values are the parameters. Without values if the parameters are the row.
    insert: Insert,
    reader: CopyReader,
    now: Value,
    rows: Vec<Vec<Value>>,
    /// How much the reader had read when `rows` was empty, and the line it was at.
    read: usize,
    line: u64,
    /// How many rows are inserted, and how much their writes take.
    count: usize,
    size: usize,
    /// Whether they are committed from time to time.
    in_parts: bool,
    /// The statements after it in the same script, if there is one.
    rest: Option<Vec<Arc<Statement>>>,
    /// That of the statement, which goes on until all rows are there.
    interrupt: Option<Interrupt>,
}

/// Runs a part of the work of a `COPY`.
async fn within<T>(interrupt: Option<Interrupt>, work: impl Future<Output = T>) -> T {
    match interrupt {
        Some(interrupt) => interrupt::with(interrupt, work).await,
        None => work.await,
    }
}

/// Why a `COPY` failed, and where.
#[derive(Debug)]
pub(crate) struct CopyError {
    pub error: SqlError,
    pub place: Option<String>,
}

impl From<SqlError> for CopyError {
    fn from(error: SqlError) -> Self {
        Self { error, place: None }
    }
}

impl Session {
    /// Must be asked before anything of it runs, because that can be a change.
    fn check_can_copy(&self) -> Result<(), SqlError> {
        match self.can_copy {
            true => Ok(()),
            false => {
                let error = SqlError::unsupported("COPY without a server");
                Err(error.hint("Use SELECT and INSERT."))
            }
        }
    }

    pub(super) async fn copy_to(&mut self, copy: &CopyTo) -> Result<Outcome, SqlError> {
        self.check_can_copy()?;
        match Box::pin(self.run_plan(&copy.rows, &[])).await? {
            Outcome::Rows { columns, rows, .. } => Ok(Outcome::CopyOut {
                format: copy.format.clone(),
                columns,
                rows,
            }),
            _ => Err(SqlError::unsupported("COPY of a statement without rows")),
        }
    }

    pub(super) fn start_copy(&mut self, copy: &CopyFrom) -> Result<Outcome, SqlError> {
        self.check_can_copy()?;
        self.check_writable_to(&copy.insert.table, "COPY FROM")?;
        self.check_not_altered(&copy.insert.table)?;
        let insert = copy.insert.knowing(|function| self.know(function));
        let mut insert = insert.unwrap_or_else(|| Insert::clone(&copy.insert));
        let is_param =
            |(index, value): (usize, &Expr)| matches!(value, Expr::Param(i) if *i == index);
        let values = insert.values.iter().flatten().flatten();
        if values.enumerate().all(is_param) {
            insert.values = None;
        }
        let in_parts = self.settings().copies_in_parts() && self.transaction.is_none();
        if !in_parts {
            self.transaction.get_or_insert_with(|| Open {
                only_inserts: true,
                ..Open::new(true, &self.numbers)
            });
        }
        self.copy = Some(Copy {
            table: insert.table.name.clone(),
            insert,
            reader: CopyReader::new(copy.format.clone(), copy.columns.clone()),
            now: self.now(),
            rows: Vec::new(),
            read: 0,
            line: 0,
            count: 0,
            size: 0,
            in_parts,
            rest: None,
            interrupt: Interrupt::current(),
        });
        Ok(Outcome::CopyIn {
            is_binary: copy.format.is_binary(),
            columns: copy.columns.len(),
        })
    }

    /// Keeps the statements after a `COPY … FROM STDIN` until it has its rows.
    pub(super) fn wait_for_copy(&mut self, rest: &[Part<'_>]) {
        let rest = rest.iter().filter_map(|part| match part {
            Part::Parsed(statement) => Some(statement.clone()),
            // Only scripts without COPY have been planned before.
            Part::Planned(prepared, _) => prepared.statement.clone(),
        });
        if let Some(copy) = &mut self.copy {
            let rest: Vec<_> = rest.collect();
            // They can read the rows.
            if let Some(open) = &mut self.transaction
                && !rest.is_empty()
            {
                open.only_inserts = false;
            }
            copy.rest = Some(rest);
        }
    }

    /// Takes rows from the client. After an error, the `COPY` has ended.
    pub async fn copy_data(&mut self, data: &[u8]) -> Result<(), CopyError> {
        let mut copy = self.copy.take().ok_or_else(no_copy)?;
        let interrupt = copy.interrupt.clone();
        let result = within(interrupt, self.read_copy(&mut copy, data, false)).await;
        self.end_failed(&copy, result)?;
        self.copy = Some(copy);
        Ok(())
    }

    /// Ends the `COPY`, and runs the statements after it. There can be another one.
    pub async fn end_copy(&mut self) -> (Vec<Outcome>, Option<CopyError>) {
        let mut outcomes = Vec::new();
        let result = self.finish_copy(&mut outcomes).await;
        (outcomes, result.err())
    }

    async fn finish_copy(&mut self, outcomes: &mut Vec<Outcome>) -> Result<(), CopyError> {
        let mut copy = self.copy.take().ok_or_else(no_copy)?;
        let interrupt = copy.interrupt.clone();
        let work = async {
            self.read_copy(&mut copy, &[], true).await?;
            match copy.rows.is_empty() {
                true => Ok(()),
                false => self.write_copy(&mut copy).await,
            }
        };
        let result = within(interrupt.clone(), work).await;
        self.end_failed(&copy, result)?;
        // A default can have set some.
        self.keep_changed_settings();
        let done = Outcome::Changed {
            tag: "COPY",
            count: copy.count,
        };
        let Some(rest) = copy.rest.take() else {
            if self.transaction.as_ref().is_some_and(|t| t.implicit) {
                let result = within(interrupt, self.commit()).await.map(|_| ());
                let result = result.map_err(|e| self.or_altered(e, &copy.table));
                self.guard(result)?;
            }
            if self.transaction.is_none() {
                self.publish();
            }
            outcomes.push(done);
            return Ok(());
        };
        outcomes.push(done);
        let rest: Vec<_> = rest.into_iter().map(Part::Parsed).collect();
        let result = self.run_each(&rest, true, outcomes).await;
        Ok(self.guard(result)?)
    }

    /// Ends the `COPY` because the client says so.
    pub fn stop_copy(&mut self, why: &str) -> CopyError {
        let message = format!("COPY from stdin failed: {why}");
        let error = SqlError::new(code::CANCELED, message);
        match self.copy.take() {
            Some(copy) => {
                let result = self.end_failed(&copy, Err(error));
                result.err().unwrap_or_else(|| no_copy().into())
            }
            None => no_copy().into(),
        }
    }

    /// Without BEGIN, a missing table can also mean that somebody has altered it since the COPY began.
    fn or_altered(&self, error: SqlError, table: &Name) -> SqlError {
        match error.code == code::NO_TABLE && self.catalog().table(table).is_some() {
            true => tables_changed(),
            false => error,
        }
    }

    fn end_failed(&mut self, copy: &Copy, result: Result<(), SqlError>) -> Result<(), CopyError> {
        let Err(mut error) = result else {
            return Ok(());
        };
        error = self.without_hidden_values(error);
        self.fail();
        error = self.or_altered(error, &copy.table);
        if copy.in_parts && copy.count > 0 {
            let hint = format!("The first {} rows are in the table.", copy.count);
            error.hint = Some(match &error.hint {
                // It says that nothing was written.
                Some(_) if error.code == code::SERIALIZATION => hint.into(),
                Some(other) => format!("{hint} {other}").into(),
                None => hint.into(),
            });
        }
        let (table, line) = (&copy.table, copy.reader.line);
        let place = match copy.line + 1 {
            first if first < line => format!("COPY {table}, lines {first} to {line}"),
            _ => format!("COPY {table}, line {line}"),
        };
        let place = match copy.reader.column {
            Some(index) => format!("{place}, column {}", copy.reader.name(index)),
            None => place,
        };
        let place = (line > 0).then_some(place);
        Err(CopyError { error, place })
    }

    async fn read_copy(
        &mut self,
        copy: &mut Copy,
        data: &[u8],
        is_last: bool,
    ) -> Result<(), SqlError> {
        interrupt::check()?;
        copy.reader.push(data)?;
        loop {
            let before = copy.line;
            // An error of a value is about this line.
            copy.line = copy.reader.line;
            let Some(row) = copy.reader.next(is_last)? else {
                copy.line = before;
                return Ok(());
            };
            copy.line = before;
            copy.rows.push(row);
            if copy.rows.len() >= MAX_ROWS || copy.reader.read - copy.read >= MAX_BYTES {
                self.write_copy(copy).await?;
            }
        }
    }

    /// Inserts the rows that have been read.
    async fn write_copy(&mut self, copy: &mut Copy) -> Result<(), SqlError> {
        let rows = std::mem::take(&mut copy.rows);
        let count = rows.len();
        let before = self.writes().len();
        match copy.insert.values.as_ref().and_then(|rows| rows.first()) {
            None => self.insert_given(&copy.insert, &[], rows).await?,
            Some(template) => {
                let values = rows.iter().map(|row| {
                    let values = template.iter().map(|value| match value {
                        Expr::Param(index) => Expr::Const(row[*index].clone()),
                        value => {
                            let mut value = value.clone();
                            value.fill(row, &copy.now);
                            value
                        }
                    });
                    values.collect()
                });
                let insert = Insert {
                    values: Some(values.collect()),
                    ..copy.insert.clone()
                };
                self.insert(&insert, &[]).await?
            }
        };
        if !copy.in_parts {
            let new = self.writes().iter().skip(before);
            let new = new.map(|write| match write {
                Write::InsertRow { key, value } => key.key.len() + value.len(),
                _ => 0,
            });
            copy.size += new.sum::<usize>();
            // The commit would fail, so the client needn't send the rest.
            if copy.size > MAX_TRANSACTION {
                let hint = format!(
                    "With SET {COPY_IN_PARTS} = on, a COPY outside of a transaction commits after \
                     every {MAX_ROWS} rows. If it fails, those from before stay."
                );
                return Err(ledger_error(Reject::TransactionTooLarge.into()).hint(hint));
            }
        }
        copy.count += count;
        copy.read = copy.reader.read;
        copy.line = copy.reader.line;
        Ok(())
    }

    fn writes(&self) -> &[Write] {
        let open = self.transaction.as_ref();
        open.map(|open| &open.writes.writes[..]).unwrap_or_default()
    }
}

fn no_copy() -> SqlError {
    SqlError::new(code::PROTOCOL, "there is no COPY that needs data")
}
