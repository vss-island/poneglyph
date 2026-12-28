//! One client's connection: its transaction, and running statements in it.
//!
//! Writes are kept until COMMIT and then sent to the ledger together. So a transaction never holds
//! up others while its client thinks, and problems such as a missing account show up at COMMIT.
//!
//! A session runs on the threads of the server's runtime. Waiting for a commit blocks none of them,
//! so that thousands of clients can wait for the same disk sync at little cost.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::task::block_in_place;

use super::catalog::{Table, TableId};
use super::error::{SqlError, code};
use super::insert::{self, NewRow};
use super::plan::{self, Insert, OutputColumn, Plan, plan};
use super::value::{Type, Value};
use super::{Database, ledger_error, read_error, select};
use crate::types::{CommitReceipt, Error, Reject, Transaction, Write};

pub(crate) struct Session {
    db: Arc<Database>,
    transaction: Option<Open>,
}

/// A transaction that has not ended.
struct Open {
    /// Started by several statements in one message, instead of BEGIN.
    implicit: bool,
    failed: bool,
    read_only: bool,
    started_at: Value,
    writes: Transaction,
    /// What each write is for, for error messages.
    sources: Vec<Source>,
    written: HashSet<TableId>,
}

enum Source {
    /// A row, with the values of all its columns.
    Row(Arc<Table>, Vec<Value>),
    /// The name of a new table.
    Table(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Status {
    Idle,
    InTransaction,
    Failed,
}

/// A statement that is ready to run with parameters.
#[derive(Clone, Debug)]
pub(crate) struct Prepared {
    /// `None` if there was no statement in the text.
    plan: Option<Plan>,
    pub params: Vec<Type>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Outcome {
    Rows {
        /// The command's name, without the number of rows.
        tag: &'static str,
        columns: Vec<OutputColumn>,
        rows: Vec<Vec<Value>>,
    },
    Done(&'static str),
    Inserted(usize),
    Empty,
}

impl Prepared {
    /// The columns of the result, or `None` if there are no rows.
    pub fn columns(&self) -> Option<Vec<OutputColumn>> {
        match self.plan.as_ref()? {
            Plan::Select(select) => Some(select.columns.clone()),
            Plan::Insert(insert) => Some(insert.returning.as_ref()?.columns.clone()),
            Plan::Show { name, .. } => Some(show_columns(name)),
            _ => None,
        }
    }
}

fn show_columns(name: &str) -> Vec<OutputColumn> {
    vec![OutputColumn {
        name: name.into(),
        ty: Type::Text,
    }]
}

impl Open {
    fn new(implicit: bool) -> Self {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let now = now.map_or(0, |t| t.as_nanos() as u64);
        Self {
            implicit,
            failed: false,
            read_only: false,
            started_at: Value::from_nanos(now),
            writes: Transaction::new(),
            sources: Vec::new(),
            written: HashSet::new(),
        }
    }
}

impl Session {
    pub fn new(db: Arc<Database>) -> Self {
        Self {
            db,
            transaction: None,
        }
    }

    pub fn status(&self) -> Status {
        match &self.transaction {
            None => Status::Idle,
            Some(open) if open.failed => Status::Failed,
            Some(_) => Status::InTransaction,
        }
    }

    /// Must be called after an error that did not come from this session.
    pub fn fail(&mut self) {
        match &mut self.transaction {
            Some(open) if open.implicit => self.transaction = None,
            Some(open) => {
                open.failed = true;
                open.writes = Transaction::new();
            }
            None => {}
        }
    }

    /// Fails the transaction if a part of it failed.
    fn guard<T>(&mut self, result: Result<T, SqlError>) -> Result<T, SqlError> {
        if result.is_err() {
            self.fail();
        }
        result
    }

    /// Runs all statements in the text. Also returns the results from before an error.
    ///
    /// Several statements are one transaction, unless they contain BEGIN or COMMIT.
    pub async fn run_script(&mut self, sql: &str) -> (Vec<Outcome>, Option<SqlError>) {
        let mut outcomes = Vec::new();
        let result = self.run_statements(sql, &mut outcomes).await;
        let result = self.guard(result);
        if outcomes.is_empty() && result.is_ok() {
            outcomes.push(Outcome::Empty);
        }
        (outcomes, result.err())
    }

    async fn run_statements(
        &mut self,
        sql: &str,
        outcomes: &mut Vec<Outcome>,
    ) -> Result<(), SqlError> {
        let statements = plan::parse(sql)?;
        let several = statements.len() > 1;
        for statement in &statements {
            if several && self.transaction.is_none() {
                self.transaction = Some(Open::new(true));
            }
            let prepared = self.prepare_parsed(Some(statement), &[])?;
            if !prepared.params.is_empty() {
                let message = "there is no parameter $1";
                return Err(SqlError::new(code::NO_PARAMETER, message));
            }
            outcomes.push(self.run(&prepared, &[]).await?);
        }
        if self.transaction.as_ref().is_some_and(|t| t.implicit) {
            self.commit().await?;
        }
        Ok(())
    }

    /// Prepares one statement. `types` are the parameter types that the client knows.
    pub fn prepare(&mut self, sql: &str, types: &[Option<Type>]) -> Result<Prepared, SqlError> {
        let prepared = plan::parse(sql).and_then(|statements| {
            if statements.len() > 1 {
                let message = "cannot insert multiple commands into a prepared statement";
                return Err(SqlError::new(code::SYNTAX, message));
            }
            self.prepare_parsed(statements.first(), types)
        });
        self.guard(prepared)
    }

    fn prepare_parsed(
        &self,
        statement: Option<&sqlparser::ast::Statement>,
        types: &[Option<Type>],
    ) -> Result<Prepared, SqlError> {
        let mut params = types.to_vec();
        let mut planned = statement.map(|s| plan(s, &self.db.catalog(), &mut params));
        if let (Some(statement), Some(Err(e))) = (statement, &planned)
            && e.code == code::NO_TABLE
            && self.db.has_other_nodes
        {
            // It may have been made on another node.
            block_in_place(|| self.db.reload_catalog()).map_err(read_error)?;
            params = types.to_vec();
            planned = Some(plan(statement, &self.db.catalog(), &mut params));
        }
        let ends = matches!(planned, Some(Ok(Plan::Commit | Plan::Rollback)) | None);
        if self.status() == Status::Failed && !ends {
            return Err(failed_transaction());
        }
        let plan = planned.transpose().map_err(|e| match &self.transaction {
            Some(open) if e.code == code::NO_TABLE && open.creates_any() => e.hint(
                "A table can only be used after the transaction that creates it has committed.",
            ),
            _ => e,
        })?;
        Ok(Prepared {
            plan,
            params: params
                .into_iter()
                .map(|t| t.unwrap_or(Type::Text))
                .collect(),
        })
    }

    pub async fn execute(
        &mut self,
        prepared: &Prepared,
        params: &[Value],
    ) -> Result<Outcome, SqlError> {
        let result = self.run(prepared, params).await;
        self.guard(result)
    }

    async fn run(&mut self, prepared: &Prepared, params: &[Value]) -> Result<Outcome, SqlError> {
        let Some(plan) = &prepared.plan else {
            return Ok(Outcome::Empty);
        };
        let failed = self.status() == Status::Failed;
        if failed && !matches!(plan, Plan::Commit | Plan::Rollback) {
            return Err(failed_transaction());
        }
        match plan {
            Plan::Begin { read_only } => {
                // Like Postgres, BEGIN in a transaction does nothing.
                let open = self.transaction.get_or_insert_with(|| Open::new(false));
                open.implicit = false;
                open.read_only |= read_only;
                Ok(Outcome::Done("BEGIN"))
            }
            Plan::Rollback => {
                self.transaction = None;
                Ok(Outcome::Done("ROLLBACK"))
            }
            // A failed transaction can't be committed, and the answer has to say so.
            Plan::Commit if failed => {
                self.transaction = None;
                Ok(Outcome::Done("ROLLBACK"))
            }
            Plan::Commit => {
                self.commit().await?;
                Ok(Outcome::Done("COMMIT"))
            }
            Plan::Accepted(tag) => Ok(Outcome::Done(tag)),
            Plan::SetTransaction { read_only } => {
                if let (Some(open), Some(read_only)) = (&mut self.transaction, read_only) {
                    if open.read_only && !read_only {
                        let message = "a read-only transaction can't be made read-write";
                        return Err(SqlError::new(code::ACTIVE_TRANSACTION, message));
                    }
                    open.read_only = *read_only;
                }
                Ok(Outcome::Done("SET"))
            }
            Plan::Show { name, value } => Ok(Outcome::Rows {
                tag: "SHOW",
                columns: show_columns(name),
                rows: vec![vec![Value::Text(value.clone())]],
            }),
            Plan::CreateTable {
                table,
                if_not_exists,
            } => {
                self.create_table(table, *if_not_exists).await?;
                Ok(Outcome::Done("CREATE TABLE"))
            }
            Plan::Select(select) => {
                let written = self.transaction.as_ref().and_then(|open| {
                    let mut tables = select.tables.iter().map(|from| &from.table);
                    tables.find(|table| open.has_written(table.id))
                });
                if let Some(table) = written {
                    let what = format!("reading \"{}\" after writing to it", table.name);
                    return Err(
                        SqlError::unsupported(format!("{what} in the same transaction"))
                            .hint("Read before you write, or after COMMIT."),
                    );
                }
                let now = self.now();
                // This waits for the shards, and may have many rows to sort.
                let rows = block_in_place(|| select::run(&self.db, select, params, &now))?;
                Ok(Outcome::Rows {
                    tag: "SELECT",
                    columns: select.columns.clone(),
                    rows,
                })
            }
            Plan::Insert(insert) => self.insert(insert, params).await,
        }
    }

    fn now(&self) -> Value {
        match &self.transaction {
            Some(open) => open.started_at.clone(),
            None => Open::new(true).started_at,
        }
    }

    fn check_writable(&self, what: &str) -> Result<(), SqlError> {
        if self.transaction.as_ref().is_some_and(|t| t.read_only) {
            let message = format!("cannot execute {what} in a read-only transaction");
            return Err(SqlError::new(code::READ_ONLY, message));
        }
        Ok(())
    }

    async fn create_table(&mut self, table: &Table, if_not_exists: bool) -> Result<(), SqlError> {
        self.check_writable("CREATE TABLE")?;
        let name = &table.name;
        let alone = self.transaction.is_none();
        let open = self.transaction.get_or_insert_with(|| Open::new(true));
        if self.db.catalog().table(name).is_some() || open.creates(name) {
            if !if_not_exists {
                return Err(table_exists(name));
            }
            if alone {
                self.transaction = None;
            }
            return Ok(());
        }
        if !if_not_exists {
            open.writes.must_be_new.insert(open.writes.len());
        }
        let first = open.writes.is_empty();
        open.writes.writes.push(Write::CreateTable {
            name: name.as_str().into(),
            definition: table.encode(),
        });
        open.sources.push(Source::Table(name.clone()));
        // A script that creates tables usually goes on to fill them, which takes a table that
        // exists. So unless the script has BEGIN, the table is made at once.
        if open.implicit && first {
            self.commit().await?;
        }
        Ok(())
    }

    async fn insert(&mut self, insert: &Insert, params: &[Value]) -> Result<Outcome, SqlError> {
        self.check_writable("INSERT")?;
        let now = self.now();
        let rows = insert::rows(insert, params, &now)?;
        let alone = self.transaction.is_none();
        if !alone && insert.skip_existing && insert.returning.is_some() {
            // The rows that will be skipped are only known at COMMIT.
            return Err(SqlError::unsupported(
                "ON CONFLICT DO NOTHING with RETURNING in a transaction",
            ));
        }
        // Before anything is written, because an error has to mean that nothing was. It isn't known
        // yet which rows ON CONFLICT will skip, so theirs count too.
        let mut output = Vec::new();
        if let Some(returning) = &insert.returning {
            for NewRow { values, .. } in &rows {
                let mut row = Vec::new();
                for e in &returning.output {
                    let mut e = e.clone();
                    e.fill(params, &now);
                    row.push(e.eval(&|i| values[i].clone())?);
                }
                output.push(row);
            }
        }
        // Without a transaction, the statement is one by itself.
        let open = self.transaction.get_or_insert_with(|| Open::new(true));
        open.written.insert(insert.table.id);
        let count = rows.len();
        for NewRow { write, values } in rows {
            if !insert.skip_existing {
                open.writes.must_be_new.insert(open.writes.writes.len());
            }
            open.writes.writes.push(write);
            open.sources.push(Source::Row(insert.table.clone(), values));
        }
        let mut skipped = HashSet::new();
        if alone {
            let receipt = self.commit().await?;
            skipped.extend(receipt.duplicates.iter().map(|d| d.index));
        }
        let Some(returning) = &insert.returning else {
            return Ok(Outcome::Inserted(count - skipped.len()));
        };
        let mut index = 0..;
        output.retain(|_| index.next().is_some_and(|i| !skipped.contains(&i)));
        Ok(Outcome::Rows {
            tag: "INSERT 0",
            columns: returning.columns.clone(),
            rows: output,
        })
    }

    /// Ends the transaction and makes its writes.
    async fn commit(&mut self) -> Result<CommitReceipt, SqlError> {
        let nothing = CommitReceipt {
            posted_at: 0,
            duplicates: Vec::new(),
        };
        let Some(open) = self.transaction.take() else {
            return Ok(nothing);
        };
        if open.writes.is_empty() {
            return Ok(nothing);
        }
        let Open {
            writes, sources, ..
        } = open;
        let result = self.db.ledger.commit_async(writes).await;
        let result = result.map_err(|e| {
            let exists = "duplicate key value violates the primary key of";
            match &e {
                Error::Rejected(Reject::AlreadyExists(index)) => match &sources[*index] {
                    Source::Row(table, values) => {
                        let key = insert::describe_key(table, values);
                        let message = format!("{exists} \"{}\" {key}", table.name);
                        SqlError::new(code::UNIQUE, message)
                    }
                    Source::Table(name) => table_exists(name),
                },
                Error::Rejected(Reject::AccountConflict(id)) => {
                    let message = format!("{exists} \"accounts\" (id)=({id})");
                    SqlError::new(code::UNIQUE, message)
                        .hint("The account exists with another ledger or balance limit.")
                }
                Error::Rejected(Reject::TransferConflict(id)) => {
                    let message = format!("{exists} \"transfers\" (id)=({id})");
                    SqlError::new(code::UNIQUE, message)
                        .hint("The id belongs to a different transfer.")
                }
                Error::Unavailable { .. } => ledger_error(e)
                    .hint("When the shard is back, send the same rows with the same ids again."),
                _ => ledger_error(e),
            }
        });
        if result.is_ok() && sources.iter().any(|s| matches!(s, Source::Table(_))) {
            // If this fails, the shard has stopped. The commit still counts, and the next
            // statement will notice.
            let _ = block_in_place(|| self.db.reload_catalog());
        }
        result
    }
}

impl Open {
    fn creates_any(&self) -> bool {
        let mut sources = self.sources.iter();
        sources.any(|s| matches!(s, Source::Table(_)))
    }

    fn creates(&self, name: &str) -> bool {
        let mut sources = self.sources.iter();
        sources.any(|s| matches!(s, Source::Table(table) if table == name))
    }

    fn has_written(&self, table: TableId) -> bool {
        match table {
            // A transfer changes accounts.
            TableId::Accounts | TableId::AccountsAt => [TableId::Accounts, TableId::Transfers]
                .iter()
                .any(|t| self.written.contains(t)),
            table => self.written.contains(&table),
        }
    }
}

fn table_exists(name: &str) -> SqlError {
    let message = format!("relation \"{name}\" already exists");
    SqlError::new(code::DUPLICATE_TABLE, message)
}

fn failed_transaction() -> SqlError {
    let message = "current transaction is aborted, commands ignored until end of transaction block";
    SqlError::new(code::FAILED_TRANSACTION, message)
}
