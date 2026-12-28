//! One client's connection: its transaction, and running statements in it.
//!
//! Writes are kept until COMMIT and then sent to the shards together. So a transaction never holds
//! up others while its client thinks, and problems such as a duplicate key show up at COMMIT.
//!
//! A session runs on the threads of the server's runtime. Waiting for a commit blocks none of them,
//! so that thousands of clients can wait for the same disk sync at little cost.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::task::block_in_place;

use super::catalog::{Table, TableId, encode_row};
use super::change::{self, Found, OwnRow, OwnRows, Step};
use super::error::{SqlError, code};
use super::insert::{self, NewRow};
use super::plan::{self, Change, Insert, OutputColumn, Plan, Returning, plan};
use super::value::{Type, Value};
use super::{Database, ledger_error, read_error, select};
use crate::types::{CommitReceipt, Error, Reject, RowKey, Transaction, Write};

/// How long an UPDATE or DELETE without BEGIN tries again when others change the same rows.
const MAX_RETRY: Duration = Duration::from_secs(10);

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
    /// The tables that it can't read any more, because the result of its writes isn't known yet.
    written: HashSet<TableId>,
    /// Its rows in all tables.
    own: OwnRows,
}

enum Source {
    /// A row, with the values of all its columns.
    Row(Arc<Table>, Vec<Value>),
    /// The name of a new table.
    Table(String),
}

impl Source {
    fn describe(&self) -> String {
        match self {
            Self::Row(table, values) => insert::describe_key(table, values),
            Self::Table(name) => format!("\"{name}\""),
        }
    }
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
    Changed {
        /// The command's name, without the number of rows.
        tag: &'static str,
        count: usize,
    },
    Empty,
}

impl Prepared {
    fn without_params(plan: Plan) -> Self {
        Self {
            plan: Some(plan),
            params: Vec::new(),
        }
    }

    /// The columns of the result, or `None` if there are no rows.
    pub fn columns(&self) -> Option<Vec<OutputColumn>> {
        match self.plan.as_ref()? {
            Plan::Select(select) => Some(select.columns.clone()),
            Plan::Insert(insert) => Some(insert.returning.as_ref()?.columns.clone()),
            Plan::Change(change) => Some(change.returning.as_ref()?.columns.clone()),
            Plan::Show { name, .. } => Some(show_columns(name)),
            Plan::Backup(_) => Some(backup_columns()),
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

fn backup_columns() -> Vec<OutputColumn> {
    let columns = [
        ("as_of", Type::Timestamptz),
        ("bytes", Type::Int8),
        ("new_bytes", Type::Int8),
    ];
    let columns = columns.map(|(name, ty)| OutputColumn {
        name: name.into(),
        ty,
    });
    columns.into()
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
            own: OwnRows::default(),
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
        if let Some(plan) = plan::backup(sql) {
            outcomes.push(self.run(&Prepared::without_params(plan?), &[]).await?);
            return Ok(());
        }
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
        if let Some(plan) = plan::backup(sql) {
            return self.guard(plan.map(Prepared::without_params));
        }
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
            Plan::Backup(folder) => {
                if self.transaction.is_some() {
                    let message = "BACKUP can't run in a transaction";
                    return Err(SqlError::new(code::ACTIVE_TRANSACTION, message));
                }
                // This copies files, which can take minutes.
                let receipt = block_in_place(|| self.db.ledger.back_up(folder));
                let receipt = receipt.map_err(read_error)?;
                let bytes = |n: u64| Value::Int(n as i64);
                Ok(Outcome::Rows {
                    tag: "BACKUP",
                    columns: backup_columns(),
                    rows: vec![vec![
                        Value::from_nanos(receipt.as_of),
                        bytes(receipt.bytes),
                        bytes(receipt.new_bytes),
                    ]],
                })
            }
            Plan::CreateTable {
                table,
                if_not_exists,
            } => {
                self.create_table(table, *if_not_exists).await?;
                Ok(Outcome::Done("CREATE TABLE"))
            }
            Plan::Select(select) => {
                for table in &select.tables {
                    self.check_readable(table)?;
                }
                let own = self.transaction.as_ref().map(|open| &open.own);
                let nothing = OwnRows::default();
                let own = own.unwrap_or(&nothing);
                let now = self.now();
                // This waits for the shards, and may have many rows to sort.
                let rows = block_in_place(|| select::run(&self.db, select, params, &now, own))?;
                if let Some(open) = &mut self.transaction {
                    let looked_at = open.own.take_looked_at();
                    open.pin(looked_at);
                }
                Ok(Outcome::Rows {
                    tag: "SELECT",
                    columns: select.columns.clone(),
                    rows,
                })
            }
            Plan::Insert(insert) => self.insert(insert, params).await,
            Plan::Change(change) => self.change(change, params).await,
        }
    }

    /// Whether the transaction can still read a table.
    fn check_readable(&self, table: &Table) -> Result<(), SqlError> {
        let open = self.transaction.as_ref();
        if open.is_none_or(|open| !open.written.contains(&table.id)) {
            return Ok(());
        }
        let what = format!("reading \"{}\" after writing to it", table.name);
        Err(
            SqlError::unsupported(format!("{what} in the same transaction")).hint(
                "Which rows ON CONFLICT DO NOTHING skips is only known at COMMIT. Read before it, or \
                 after COMMIT.",
            ),
        )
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
        let mut output = match &insert.returning {
            Some(returning) => {
                let rows = rows.iter().map(|row| &row.values);
                returned(returning, rows, params, &now)?
            }
            None => Vec::new(),
        };
        // Without a transaction, the statement is one by itself.
        let open = self.transaction.get_or_insert_with(|| Open::new(true));
        let mut count = rows.len();
        for NewRow {
            key,
            stored,
            values,
        } in rows
        {
            let source = Source::Row(insert.table.clone(), values);
            let own = open.own.get(&key);
            if insert.skip_existing && own.is_some_and(|own| own.value.is_some()) {
                count -= 1;
                continue;
            }
            if own.is_some() || !insert.skip_existing {
                open.insert_row(key, stored, source)?;
                continue;
            }
            open.written.insert(insert.table.id);
            open.writes
                .writes
                .push(Write::InsertRow { key, value: stored });
            open.sources.push(source);
        }
        let mut skipped = HashSet::new();
        if alone {
            let receipt = self.commit().await?;
            skipped.extend(receipt.duplicates.iter().map(|d| d.index));
        }
        let Some(returning) = &insert.returning else {
            return Ok(Outcome::Changed {
                tag: "INSERT 0",
                count: count - skipped.len(),
            });
        };
        let mut index = 0..;
        output.retain(|_| index.next().is_some_and(|i| !skipped.contains(&i)));
        Ok(Outcome::Rows {
            tag: "INSERT 0",
            columns: returning.columns.clone(),
            rows: output,
        })
    }

    async fn change(&mut self, change: &Change, params: &[Value]) -> Result<Outcome, SqlError> {
        self.check_writable(change.command())?;
        self.check_readable(&change.table)?;
        let now = self.now();
        let alone = self.transaction.is_none();
        let started = Instant::now();
        loop {
            // Like Postgres, a statement by itself then changes the rows that are there now.
            match self.try_change(change, params, &now, alone).await {
                Err(e)
                    if alone && e.code == code::SERIALIZATION && started.elapsed() < MAX_RETRY =>
                {
                    self.transaction = None;
                }
                result => return result,
            }
        }
    }

    async fn try_change(
        &mut self,
        change: &Change,
        params: &[Value],
        now: &Value,
        alone: bool,
    ) -> Result<Outcome, SqlError> {
        let open = self.transaction.get_or_insert_with(|| Open::new(true));
        let returning = change.returning.as_ref();
        // This waits for the shards, and there may be many rows.
        let (count, output) = block_in_place(|| {
            let found = change::find(&self.db, change, params, now, &open.own)?;
            let count = found.len();
            let output = returning.map(|returning| {
                let rows = found.iter().map(|row| row.new.as_ref().unwrap_or(&row.old));
                returned(returning, rows, params, now)
            });
            let output = output.transpose()?;
            // If the client sees the new rows, they have to be exactly these.
            let step = match returning {
                Some(_) => None,
                None => Step::new(change, params, now),
            };
            open.change_rows(&change.table, found, step)?;
            Ok::<_, SqlError>((count, output))
        })?;
        if alone {
            self.commit().await?;
        }
        Ok(match (returning, output) {
            (Some(returning), Some(rows)) => Outcome::Rows {
                tag: change.command(),
                columns: returning.columns.clone(),
                rows,
            },
            _ => Outcome::Changed {
                tag: change.command(),
                count,
            },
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
        let is_change =
            |write: &Write| matches!(write, Write::ChangeRow { .. } | Write::Update { .. });
        let has_changes = writes.writes.iter().any(is_change);
        let result = self.db.ledger.commit(writes).await;
        let result = result.map_err(|e| match &e {
            Error::Rejected(Reject::AlreadyExists(index)) => match &sources[*index] {
                row @ Source::Row(..) => row_exists(&row.describe()),
                Source::Table(name) => table_exists(name),
            },
            Error::Rejected(Reject::RowChanged(index)) => {
                let row = sources[*index].describe();
                let message = format!("another transaction has changed {row}");
                SqlError::new(code::SERIALIZATION, message)
                    .hint("Nothing was written. Run the whole transaction again.")
            }
            // An UPDATE such as `n = n + 1` would do its work twice.
            Error::Unavailable { .. } if has_changes => ledger_error(e).hint(
                "All of the transaction was made, or nothing. When the shard is back, look which \
                 before you run it again.",
            ),
            Error::Unavailable { .. } => ledger_error(e)
                .hint("When the shard is back, send the same rows with the same keys again."),
            _ => ledger_error(e),
        });
        if result.is_ok() && sources.iter().any(|s| matches!(s, Source::Table(_))) {
            // If this fails, the shard has stopped. The commit still counts, and the next
            // statement will notice.
            let _ = block_in_place(|| self.db.reload_catalog());
        }
        result
    }
}

/// Computes RETURNING for these rows.
fn returned<'a>(
    returning: &Returning,
    rows: impl Iterator<Item = &'a Vec<Value>>,
    params: &[Value],
    now: &Value,
) -> Result<Vec<Vec<Value>>, SqlError> {
    let mut exprs = returning.output.clone();
    exprs.iter_mut().for_each(|e| e.fill(params, now));
    let rows = rows.map(|values| {
        let row = exprs.iter().map(|e| e.eval(&|i| values[i].clone()));
        row.collect()
    });
    rows.collect()
}

impl Open {
    /// Notes what an UPDATE or DELETE does to the rows that it has found. With a `step`, the shards can
    /// do it again at the commit.
    fn change_rows(
        &mut self,
        table: &Arc<Table>,
        found: Vec<Found>,
        step: Option<Step>,
    ) -> Result<(), SqlError> {
        let TableId::User(number) = table.id else {
            unreachable!("only ordinary tables can be changed");
        };
        // A row that it has left alone could need the change by the time of the commit.
        let mut looked_at = self.own.take_looked_at();
        let step = step.and_then(|step| Some((step.len()?, Arc::new(step))));
        let number_of_step = self.writes.steps.len() as u32;
        let mut moved = Vec::new();
        for Found {
            old,
            new,
            posted_at,
        } in found
        {
            let key = table.row_key(number, &old);
            let work = step
                .as_ref()
                .map(|(len, step)| len + step.work(&old, new.as_deref()));
            let stays = new
                .as_ref()
                .is_some_and(|new| table.row_key(number, new) == key);
            let (value, new) = match new {
                Some(new) if stays => (Some(encode_row(&new)), None),
                new => (None, new),
            };
            let mut source = Source::Row(table.clone(), old);
            if let (Some((_, step)), Some(work)) = (&step, work) {
                match self.update_row(&key, posted_at, &value, (number_of_step, work), source) {
                    Ok(()) => {
                        looked_at.remove(&key);
                        self.writes.steps.insert(number_of_step, step.clone());
                        continue;
                    }
                    Err(unused) => source = unused,
                }
            }
            self.write_row(key, posted_at, value, source);
            moved.extend(new);
        }
        self.pin(looked_at);
        // Only now are all keys free that this statement gives up.
        for new in moved {
            let (key, value) = (table.row_key(number, &new), encode_row(&new));
            self.insert_row(key, value, Source::Row(table.clone(), new))?;
        }
        Ok(())
    }

    /// Adds a row that must not exist yet.
    fn insert_row(
        &mut self,
        key: RowKey,
        value: Arc<[u8]>,
        source: Source,
    ) -> Result<(), SqlError> {
        match self.own.get(&key) {
            Some(OwnRow { value: Some(_), .. }) => {
                return Err(row_exists(&source.describe()));
            }
            Some(_) => self.write_row(key, None, Some(value), source),
            None => {
                let write = self.writes.len();
                let own = OwnRow {
                    write,
                    value: Some(value.clone()),
                    open: None,
                };
                self.own.put(key.clone(), own);
                self.writes.must_be_new.insert(write);
                self.writes.writes.push(Write::InsertRow { key, value });
                self.sources.push(source);
            }
        }
        Ok(())
    }

    /// Lets the shard change a row at the commit. `value` is what comes out as far as is known now, and the
    /// step comes with the work that it is for the shard. Gives back `source` if this row has to be written with
    /// [`Self::write_row`] instead.
    fn update_row(
        &mut self,
        key: &RowKey,
        posted_at: Option<u64>,
        value: &Option<Arc<[u8]>>,
        (step, work): (u32, usize),
        source: Source,
    ) -> Result<(), Source> {
        let (write, open) = match self.own.get(key) {
            None => (self.writes.len(), posted_at),
            Some(own) => (own.write, own.open),
        };
        if open.is_none() || !self.own.leave_to_shard(work) {
            return Err(source);
        }
        match self.writes.writes.get_mut(write) {
            Some(Write::Update { steps, .. }) => steps.push(step),
            Some(other) => unreachable!("{other:?} is not open"),
            None => {
                self.writes.writes.push(Write::Update {
                    key: key.clone(),
                    steps: vec![step],
                });
                self.sources.push(source);
            }
        }
        let own = OwnRow {
            write,
            value: value.clone(),
            open,
        };
        self.own.put(key.clone(), own);
        Ok(())
    }

    /// Makes the transaction depend on the versions of these rows that it has read.
    fn pin(&mut self, rows: HashSet<RowKey>) {
        for key in rows {
            let own = self.own.get(&key).expect("it was looked at");
            // The same statement can have replaced it since.
            if own.open.is_none() {
                continue;
            }
            let row = OwnRow {
                write: own.write,
                value: own.value.clone(),
                open: None,
            };
            self.writes.writes[row.write] = Write::ChangeRow {
                key: key.clone(),
                expected: own.open,
                value: row.value.clone(),
            };
            self.own.put(key, row);
        }
    }

    /// Replaces or deletes a row. Unless the transaction has written it already, `expected` is the
    /// posting time of the row that this is about.
    fn write_row(
        &mut self,
        key: RowKey,
        expected: Option<u64>,
        value: Option<Arc<[u8]>>,
        source: Source,
    ) {
        // One write says what all changes of a row come to.
        let (write, expected) = match self.own.get(&key) {
            Some(own) => match &self.writes.writes[own.write] {
                Write::ChangeRow { expected, .. } => (own.write, *expected),
                _ => (own.write, own.open),
            },
            None => (self.writes.len(), expected),
        };
        let own = OwnRow {
            write,
            value: value.clone(),
            open: None,
        };
        self.own.put(key.clone(), own);
        let change = Write::ChangeRow {
            key,
            expected,
            value,
        };
        if write < self.writes.len() {
            self.writes.writes[write] = change;
        } else {
            self.writes.writes.push(change);
            self.sources.push(source);
        }
    }

    fn creates_any(&self) -> bool {
        let mut sources = self.sources.iter();
        sources.any(|s| matches!(s, Source::Table(_)))
    }

    fn creates(&self, name: &str) -> bool {
        let mut sources = self.sources.iter();
        sources.any(|s| matches!(s, Source::Table(table) if table == name))
    }
}

fn row_exists(row: &str) -> SqlError {
    let message = format!("duplicate key value violates the primary key of {row}");
    SqlError::new(code::UNIQUE, message)
}

fn table_exists(name: &str) -> SqlError {
    let message = format!("relation \"{name}\" already exists");
    SqlError::new(code::DUPLICATE_TABLE, message)
}

fn failed_transaction() -> SqlError {
    let message = "current transaction is aborted, commands ignored until end of transaction block";
    SqlError::new(code::FAILED_TRANSACTION, message)
}

#[cfg(test)]
mod tests;
