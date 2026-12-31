//! One client's connection: its transaction, and running statements in it.
//!
//! Writes are kept until COMMIT and then sent to the shards together. So a transaction never holds
//! up others while its client thinks, and problems such as a duplicate key show up at COMMIT.
//!
//! A session runs on the threads of the server's runtime. Waiting for a commit blocks none of them,
//! so that thousands of clients can wait for the same disk sync at little cost.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sqlparser::ast::Statement;
use tokio::task::block_in_place;

use super::about::About;
use super::addition::load_row;
use super::advisory::{self, Noted};
use super::catalog::{
    self, Catalog, Column, Edition, Limit, NewIndex, Pending, Reference, Table, encode_row,
};
use super::change::{self, Found, MAX_WORK, OwnMark, OwnRow, OwnRows, Step, Version};
use super::channels::{Event, Listening};
use super::clients::Client;
use super::copy::CopyFormat;
use super::enums::{self, type_exists};
use super::error::{NamedRow, SqlError, code};
use super::expr::Expr;
use super::insert::{self, NewRow};
use super::interrupt::{self, Interrupt};
use super::memory::Reserved;
use super::name::Name;
use super::needs::{self, Need};
use super::plan::{
    self, AlterPlan, Altered, Change, Conflict, Constraint, DropKind, DropPlan, ExplainPlan,
    IfTaken, IndexPlan, Insert, MAX_CHANGED, NewReference, NewUnique, OnCommit, OnConflict, Only,
    OutputColumn, Plan, Returning, Select, SelectForUpdate, SetChange, TableChange, Unchecked,
    plan,
};
use super::rights::{Kind, Rights, Role};
use super::select::subquery::Answers;
use super::sequence::{NewSequence, Numbers, Sequence};
use super::settings::{IS_READ_ONLY, IS_SUPERUSER, SESSION_USER, Settings, no_setting};
use super::system::{CatalogFunction, Known};
use super::templates::{Search, StatementSearch, can_repeat};
use super::undo::{Groups, Undo};
use super::user;
use super::value::{Type, Value};
use super::{Database, USER, ledger_error, read_error, select};
use crate::actor::now;
use crate::numbers::{StepNumber, TableNumber, Time};
use crate::positions::Positions;
use crate::record::{Key, TABLES_SHARD};
use crate::types::{
    CommitReceipt, Error, Redefined, Reject, RowKey, RowRange, Transaction, Unreferenced,
    Version as TableVersion, Versions, Write,
};
use cascade::{Events, Followed, Gone, Target, gone_from_uniques};
use copy::Copy;
use deferred::{Deferred, DeferredMark};
use new_tables::NewNumbers;
pub(super) use new_tables::next_view;
use sequences::{check_defaults, drop_from_column, needed_sequences};
use settings::{KnownPath, SetHere};
use temporary::{Temporary, check_types_last};
use unique::{not_unique, values_of};
use views::{check_views, renew_tables_of_views, views_to_drop, views_without_columns};
use with_changes::Parts;

pub(crate) use copy::CopyError;
use cursors::Cursors;
pub(super) use temporary::TakenSchemas;

/// How long an UPDATE or DELETE without BEGIN tries again when others change the same rows.
const MAX_RETRY: Duration = Duration::from_secs(10);
/// How often a query with `SKIP LOCKED` or `NOWAIT` reads the rows, until nobody has changed them since.
const MAX_TRIES_FOR_ROWS: usize = 20;
/// How many rows a transaction must have changed to be worth a thread that frees what is known about them.
const MIN_LEFT: usize = 10_000;
/// How often to look at the old rows for a new constraint while others keep altering the table.
const MAX_CHECKS: usize = 10;

/// How many rows a transaction can change without having read them, and how many if they can be long.
const MAX_UNREAD: usize = 1_000;
const MAX_UNREAD_LONG: usize = 16;
/// The most characters of a value that isn't long.
const MAX_SHORT: u32 = 1_000;

pub(crate) struct Session {
    db: Arc<Database>,
    transaction: Option<Open>,
    /// Whether the statement can run again if a guess of [`Open::change_unread`] was wrong.
    can_guess: bool,
    /// Whether it has done so since.
    has_guessed: bool,
    /// Whether the statement that runs now is one of several in one message.
    is_in_script: bool,
    numbers: Arc<Numbers>,
    _locks: advisory::OfSession,
    _listening: Listening,
    /// Those of `PREPARE`, by their names.
    named: HashMap<String, Arc<Prepared>>,
    /// Those that no transaction ends.
    cursors: Cursors,
    /// The `COPY` that gets rows now.
    copy: Option<Copy>,
    settings: Settings,
    /// The role that the last statement ran for, and for which tables it was looked up.
    acting: Option<((Edition, u64), Role)>,
    /// Where the last statement has looked for names.
    path: Mutex<Option<KnownPath>>,
    temporary: Temporary,
    /// Those from when the client had connected.
    first_settings: Settings,
    /// Says when a statement has to end.
    client: Arc<Client>,
    /// Whether there is a client that can send and get the rows of a `COPY`.
    can_copy: bool,
    /// The sessions on the same thread have one each, and the thread itself. `None` if the thread is for this session alone.
    neighbours: Option<Arc<()>>,
}

/// How many changes a transaction can note for its savepoints. Each takes some 100 bytes, and shares the values of its row
/// with others. What changes again after the same savepoint counts once.
const MAX_NOTED: usize = 500_000;

/// A transaction that has not ended.
struct Open {
    savepoints: Vec<Savepoint>,
    /// Started by several statements in one message, instead of BEGIN.
    implicit: bool,
    /// Whether others can ask for a while which rows it has changed, because it can have several statements.
    notes_changes: bool,
    failed: bool,
    read_only: bool,
    /// Whether it has read or written rows, so that its isolation level is decided.
    has_begun: bool,
    started_at: Value,
    writes: Writes,
    /// What each write is for, for error messages.
    sources: Undo<Vec<Source>>,
    /// A table with a row that it has written for two versions of the table. `sources` only has the first one.
    mixed: Option<Arc<Table>>,
    /// The rows that it changes without having read them, with the place of their write.
    unread: HashMap<RowKey, usize>,
    /// The tables of these. It can't read them any more, because the result isn't known yet.
    unread_tables: HashSet<TableNumber>,
    /// The rows that it has changed and only seen in a copy that can be behind, since it last had to know better.
    guessed: Vec<RowKey>,
    /// Its rows in all tables.
    own: OwnRows,
    /// It ends with the statement that has begun it, and this only inserts rows. So nothing needs to know them before
    /// the commit, which also finds out if two are the same.
    only_inserts: bool,
    /// The rows that must be the same at the commit, because of `SELECT … FOR UPDATE`. It can have changed
    /// some of them itself since.
    fixed: Undo<BTreeMap<RowKey, FixedRow>>,
    /// What `ON CONFLICT` didn't find in tables with `UNIQUE` constraints: entries of these, and rows. If one is there
    /// at the commit, the statement has to look again.
    expects_free: Undo<HashMap<RowKey, ExpectedFree>>,
    /// Which of its own rows have the values of a `UNIQUE` constraint now, by the key of their entry. Until the
    /// commit, there can be several.
    holders: Undo<Groups<RowKey, RowKey>>,
    deferred: Deferred,
    /// The new sequences whose last numbers the commit writes.
    used_sequences: Vec<Arc<Sequence>>,
    /// While a statement with changes in its `WITH` runs.
    parts: Option<Parts>,
    /// What foreign keys have changed since the last check, if there are savepoints.
    followed: Vec<Followed>,
    /// `None` as long as it hasn't changed any.
    settings: Option<SetHere>,
    /// What it says about its temporary tables, see [`Temporary`]. `None` means that nothing happens to them.
    on_commit: Undo<BTreeMap<Name, Option<OnCommit>>>,
    cursors: Cursors,
    locks: advisory::OfTransaction,
}

/// The writes of a transaction so far, see [`Transaction`].
#[derive(Default)]
struct Writes {
    writes: Undo<Vec<Write>>,
    must_be_new: Undo<Positions>,
    steps: Undo<BTreeMap<StepNumber, Arc<Step>>>,
    unreferenced: Unreferenced,
    versions: Versions,
}

impl Writes {
    fn len(&self) -> usize {
        self.writes.len()
    }

    fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    fn into_transaction(self) -> Transaction {
        Transaction {
            writes: self.writes.into_inner(),
            must_be_new: self.must_be_new.into_inner(),
            steps: self.steps.into_inner(),
            unreferenced: self.unreferenced,
            versions: self.versions,
            ..Transaction::new()
        }
    }
}

/// How a transaction was at a savepoint. What isn't here can't change while there is one, or doesn't matter after
/// a statement. The numbers are places in the notes of an [`Undo`].
struct Savepoint {
    name: String,
    read_only: bool,
    writes: usize,
    must_be_new: usize,
    steps: usize,
    unreferenced: Unreferenced,
    versions: Versions,
    sources: usize,
    mixed: Option<Arc<Table>>,
    own: OwnMark,
    fixed: usize,
    expects_free: usize,
    holders: usize,
    deferred: DeferredMark,
    settings: Option<SetHere>,
    on_commit: usize,
    cursors: usize,
    /// How many advisory locks it had.
    locks: usize,
    /// How much it had said, see [`Events`](super::channels::Events).
    events: usize,
    /// See [`Open::state`].
    #[cfg(test)]
    state: String,
}

#[derive(Clone, Debug)]
struct FixedRow {
    version: Time,
    source: Source,
}

/// What a row was before a statement, if it isn't new, and what it is afterwards.
type ChangedRow = (Option<Vec<Value>>, Vec<Value>);

/// The table of a row that isn't there, and the values of its key.
type ExpectedFree = (Arc<Table>, Arc<[Value]>);

/// The number of a table, and how often it was altered.
type KnownTable = (TableNumber, TableVersion);

#[derive(Clone, Debug)]
enum Source {
    /// A row, with the values of all its columns.
    Row(Arc<Table>, Arc<[Value]>),
    /// The name of a new table.
    Table(Name),
    /// The same for an index.
    Index(Name),
    /// The same for a sequence.
    Sequence(Name),
    /// The same for a view.
    View(Name),
    /// The same for a user.
    User(String),
    /// The rights that belong to nothing else.
    Common,
    /// The same for a type.
    Type(Name),
    /// The same for a schema.
    Schema(String),
    /// The last number of a new sequence.
    Numbers(Name),
    /// Tables and indexes that are dropped or altered.
    Tables,
    /// The entry of a `UNIQUE` constraint.
    Unique {
        name: Name,
        values: NamedRow,
        /// `ON CONFLICT` hasn't found it.
        was_free: bool,
        /// The version of the constraint's index.
        version: TableVersion,
    },
    /// A row that another one refers to.
    Referred {
        row: NamedRow,
        /// The table of the other one, and the name of the foreign key.
        by: (Arc<Table>, String),
    },
}

impl Source {
    /// Where something new is.
    fn schema(&self) -> Option<String> {
        match self {
            Self::Table(name)
            | Self::Index(name)
            | Self::Sequence(name)
            | Self::View(name)
            | Self::Type(name) => Some(name.schema().into()),
            _ => None,
        }
    }

    /// What it is about, for the error if that is gone.
    fn table_name(&self) -> Name {
        match self {
            Self::Row(table, _) => table.name.clone(),
            Self::Table(name)
            | Self::Index(name)
            | Self::Sequence(name)
            | Self::View(name)
            | Self::Numbers(name)
            | Self::Unique { name, .. } => name.clone(),
            Self::Referred { by: (table, _), .. } => table.name.clone(),
            Self::Tables | Self::User(_) | Self::Common | Self::Type(_) | Self::Schema(_) => {
                "".into()
            }
        }
    }

    fn describe(&self) -> NamedRow {
        match self {
            Self::Row(table, values) => insert::describe_key(table, values),
            Self::Table(name)
            | Self::Index(name)
            | Self::Sequence(name)
            | Self::View(name)
            | Self::Numbers(name) => format!("\"{name}\"").into(),
            Self::User(name) => format!("role \"{name}\"").into(),
            Self::Type(name) => format!("type \"{name}\"").into(),
            Self::Schema(name) => format!("schema \"{name}\"").into(),
            Self::Common => "the rights on the schema".to_string().into(),
            Self::Tables => "a table".to_string().into(),
            Self::Unique { values, .. } => values.clone(),
            Self::Referred { row, .. } => row.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Status {
    Idle,
    InTransaction,
    Failed,
}

/// A statement of a script.
enum Part<'a> {
    Parsed(Arc<Statement>),
    /// With the values of its parameters.
    Planned(&'a Prepared, &'a [Value]),
}

/// A plan and the rights that it needs.
#[derive(Debug)]
struct Planned {
    plan: Plan,
    needs: Vec<Need>,
}

/// A statement that is ready to run with parameters.
#[derive(Debug)]
pub(crate) struct Prepared {
    /// `None` if there was no statement in the text.
    plan: Option<Plan>,
    pub params: Vec<Type>,
    /// To plan it again when a table has been dropped or altered. `None` if it needs no tables.
    statement: Option<Arc<Statement>>,
    /// The tables that `plan` is for.
    edition: Option<Edition>,
    /// The rights that it needs.
    needs: Vec<Need>,
    /// Whether it needs no rights, because the database itself asks.
    is_free: bool,
    /// The same for the tables of another moment.
    newer: Mutex<Option<(Edition, Arc<Planned>)>>,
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
    /// The client has to send rows now, see [`Session::copy_data`].
    CopyIn {
        is_binary: bool,
        columns: usize,
    },
    CopyOut {
        format: Arc<CopyFormat>,
        columns: Vec<OutputColumn>,
        rows: Vec<Vec<Value>>,
    },
    Empty,
}

impl Prepared {
    pub fn plan(&self) -> Option<&Plan> {
        self.plan.as_ref()
    }

    /// Whether the plan was made for these tables.
    pub fn is_for(&self, catalog: &Catalog) -> bool {
        self.edition == Some(catalog.edition)
    }

    fn without_params(plan: Plan) -> Self {
        Self {
            plan: Some(plan),
            params: Vec::new(),
            statement: None,
            edition: None,
            needs: Vec::new(),
            is_free: false,
            newer: Mutex::new(None),
        }
    }

    /// The same without looking at the rights.
    fn free(&self) -> Self {
        Self {
            plan: self.plan.clone(),
            params: self.params.clone(),
            statement: self.statement.clone(),
            edition: self.edition,
            needs: Vec::new(),
            is_free: true,
            newer: Mutex::new(None),
        }
    }

    /// The plan for other tables than those that were there when it was prepared.
    fn plan_again(&self, catalog: &Catalog) -> Result<Option<Arc<Planned>>, SqlError> {
        let Some(statement) = &self.statement else {
            return Ok(None);
        };
        if self.needs_session() {
            // The statement in it looks for the new tables itself.
            return Ok(None);
        }
        let mut newer = self.newer.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((edition, plan)) = &*newer
            && *edition == catalog.edition
        {
            return Ok(Some(plan.clone()));
        }
        let mut params = self.params.iter().copied().map(Some).collect();
        let (new, needs) = needs::collect(|| plan(statement, catalog, &mut params));
        let plan = new?;
        needs::check_not_of_others(&needs, catalog)?;
        if self.plan.as_ref().and_then(columns_of) != columns_of(&plan) {
            return Err(result_has_changed());
        }
        let new = Arc::new(Planned { plan, needs });
        *newer = Some((catalog.edition, new.clone()));
        Ok(Some(new))
    }

    /// Whether it is about a statement of `PREPARE` or a cursor, which only its session knows.
    fn needs_session(&self) -> bool {
        match &self.plan {
            Some(Plan::Prepare(..) | Plan::Execute(_) | Plan::Fetch(_)) => true,
            Some(Plan::Explain(explain)) => matches!(explain.plan, Plan::Execute(_)),
            _ => false,
        }
    }

    /// The cursor of a `FETCH`, which returns rows.
    pub fn fetched_cursor(&self) -> Option<&str> {
        match &self.plan {
            Some(Plan::Fetch(fetch)) if fetch.columns.is_some() => Some(&fetch.name),
            _ => None,
        }
    }

    /// The columns of the result, or `None` if there are no rows.
    pub fn columns(&self) -> Option<Vec<OutputColumn>> {
        columns_of(self.plan.as_ref()?)
    }
}

fn columns_of(plan: &Plan) -> Option<Vec<OutputColumn>> {
    match plan {
        Plan::Show(name) => Some(show_columns(name)),
        Plan::Backup(_) => Some(backup_columns()),
        Plan::Explain(_) => Some(show_columns(QUERY_PLAN)),
        plan => plan.columns(),
    }
}

/// The column of `EXPLAIN`.
const QUERY_PLAN: &str = "QUERY PLAN";

fn show_columns(name: &str) -> Vec<OutputColumn> {
    vec![OutputColumn::new(name, Type::Text)]
}

fn backup_columns() -> Vec<OutputColumn> {
    let columns = [
        ("as_of", Type::Timestamptz),
        ("bytes", Type::Int8),
        ("new_bytes", Type::Int8),
    ];
    let columns = columns.map(|(name, ty)| OutputColumn::new(name, ty));
    columns.into()
}

impl Open {
    fn new(implicit: bool, numbers: &Arc<Numbers>) -> Self {
        Self {
            savepoints: Vec::new(),
            implicit,
            notes_changes: !implicit,
            failed: false,
            read_only: numbers.begins_read_only(),
            has_begun: false,
            started_at: Value::from_time(now()),
            writes: Writes::default(),
            sources: Undo::default(),
            mixed: None,
            unread: HashMap::new(),
            unread_tables: HashSet::new(),
            guessed: Vec::new(),
            own: OwnRows::with(numbers),
            only_inserts: false,
            fixed: Undo::default(),
            expects_free: Undo::default(),
            holders: Undo::default(),
            deferred: Deferred::default(),
            used_sequences: Vec::new(),
            parts: None,
            followed: Vec::new(),
            settings: None,
            on_commit: Undo::default(),
            cursors: Cursors::default(),
            locks: advisory::OfTransaction(numbers.clone()),
        }
    }

    /// Whether the application can go back after an error.
    fn has_savepoints(&self) -> bool {
        !self.savepoints.is_empty()
    }

    /// How many changes it keeps for the savepoints.
    fn noted(&self) -> usize {
        let all = [
            self.writes.writes.noted(),
            self.writes.must_be_new.noted(),
            self.writes.steps.noted(),
            self.sources.noted(),
            self.own.noted(),
            self.fixed.noted(),
            self.expects_free.noted(),
            self.holders.noted(),
            self.deferred.noted(),
            self.on_commit.noted(),
            self.savepoints.len(),
        ];
        all.iter().sum()
    }

    /// Nothing is sent to the shards before the commit, so it is enough to remember how everything is now. For what can
    /// get long, that is only a place in the notes about its changes.
    fn save(&mut self, name: &str) -> Result<(), SqlError> {
        if self.noted() >= MAX_NOTED {
            let message = "the savepoints of the transaction take too much memory";
            return Err(SqlError::new(code::OUT_OF_MEMORY, message)
                .hint("Release those that aren't needed any more."));
        }
        let savepoint = Savepoint {
            name: name.into(),
            read_only: self.read_only,
            writes: self.writes.writes.mark(),
            must_be_new: self.writes.must_be_new.mark(),
            steps: self.writes.steps.mark(),
            unreferenced: self.writes.unreferenced.clone(),
            versions: self.writes.versions.clone(),
            sources: self.sources.mark(),
            mixed: self.mixed.clone(),
            own: self.own.mark(),
            fixed: self.fixed.mark(),
            expects_free: self.expects_free.mark(),
            holders: self.holders.mark(),
            deferred: self.deferred.mark(),
            settings: self.settings.clone(),
            on_commit: self.on_commit.mark(),
            cursors: self.cursors.mark(),
            locks: self.locks.0.locks.mark().of_transaction,
            events: self.locks.0.events.len(),
            #[cfg(test)]
            state: self.state(),
        };
        self.savepoints.push(savepoint);
        Ok(())
    }

    /// Everything that a savepoint must bring back.
    #[cfg(test)]
    fn state(&self) -> String {
        let writes = &self.writes;
        // These have no order.
        let expects_free: BTreeMap<_, _> = self.expects_free.iter().collect();
        let holders: BTreeMap<_, _> = self.holders.iter().collect();
        let tables: BTreeSet<_> = self.unread_tables.iter().collect();
        let parts = [
            format!(
                "{:?} {:?} {:?}",
                *writes.writes, *writes.must_be_new, *writes.steps
            ),
            format!("{:?} {:?}", writes.unreferenced, writes.versions),
            format!(
                "{:?} {tables:?} {} {}",
                *self.sources,
                self.read_only,
                self.unread.len()
            ),
            format!("{:?} {expects_free:?} {holders:?}", *self.fixed),
            self.own.state(),
            self.deferred.state(),
            format!("{:?} {:?} {:?}", self.mixed, self.settings, *self.on_commit),
        ];
        parts.join("\n")
    }

    /// The latest savepoint with this name. It hides earlier ones.
    fn savepoint(&self, name: &str) -> Result<usize, SqlError> {
        let index = self
            .savepoints
            .iter()
            .rposition(|savepoint| savepoint.name == name);
        index.ok_or_else(|| {
            let message = format!("savepoint \"{name}\" does not exist");
            SqlError::new(code::NO_SAVEPOINT, message)
        })
    }

    /// Forgets a savepoint and all later ones.
    fn release(&mut self, index: usize) {
        self.savepoints.truncate(index);
        if self.savepoints.is_empty() {
            self.writes.writes.forget();
            self.writes.must_be_new.forget();
            self.writes.steps.forget();
            self.sources.forget();
            self.own.forget_marks();
            self.fixed.forget();
            self.expects_free.forget();
            self.holders.forget();
            self.deferred.forget_marks();
            self.on_commit.forget();
        }
    }

    /// Makes everything as it was at a savepoint, which stays. Later ones are gone.
    fn restore(&mut self, name: &str) -> Result<(), SqlError> {
        let index = self.savepoint(name)?;
        self.savepoints.truncate(index + 1);
        let to = &self.savepoints[index];
        // The client may have read rows since that were changed before the savepoint. These have to be what it has seen,
        // because in Postgres nobody else could change them meanwhile.
        let seen = self.own.closed_since(&to.own);
        self.failed = false;
        self.read_only = to.read_only;
        self.settings.clone_from(&to.settings);
        self.writes.writes.go_back(to.writes);
        self.writes.must_be_new.go_back(to.must_be_new);
        self.writes.steps.go_back(to.steps);
        self.writes.unreferenced = to.unreferenced.clone();
        self.writes.versions = to.versions.clone();
        self.sources.go_back(to.sources);
        self.mixed.clone_from(&to.mixed);
        self.own.go_back(&to.own);
        self.fixed.go_back(to.fixed);
        self.expects_free.go_back(to.expects_free);
        self.holders.go_back(to.holders);
        self.deferred.go_back(&to.deferred);
        self.on_commit.go_back(to.on_commit);
        self.cursors.go_back(to.cursors);
        self.locks.0.locks.keep_of_transaction(to.locks);
        self.locks.0.events.go_back(to.events);
        self.parts = None;
        self.followed.clear();
        #[cfg(test)]
        assert_eq!(self.state(), self.savepoints[index].state);
        self.pin(seen);
        Ok(())
    }
}

impl Session {
    pub fn new(db: Arc<Database>) -> Self {
        let numbers = Arc::new(Numbers::new(db.clone()));
        Self {
            _locks: advisory::OfSession(numbers.clone()),
            _listening: Listening(numbers.clone()),
            numbers,
            db,
            transaction: None,
            can_guess: false,
            has_guessed: false,
            is_in_script: false,
            named: HashMap::new(),
            cursors: Cursors::default(),
            copy: None,
            settings: Settings::default(),
            acting: None,
            path: Mutex::default(),
            temporary: Temporary::default(),
            first_settings: Settings::default(),
            client: Arc::default(),
            can_copy: true,
            neighbours: None,
        }
    }

    /// For an application that has the database in its own process, and no messages for the rows.
    pub fn without_copy(self) -> Self {
        Self {
            can_copy: false,
            ..self
        }
    }

    /// Lets the session know of the others that run on its thread, by a value that each of them has, and one more.
    pub fn beside(self, neighbours: Arc<()>) -> Self {
        Self {
            neighbours: Some(neighbours),
            ..self
        }
    }

    /// Whether nobody else needs this thread.
    fn is_alone(&self) -> bool {
        let count = |all| Arc::strong_count(all);
        self.neighbours.as_ref().is_none_or(|all| count(all) <= 2)
    }

    /// Whether the transaction can only read, or the statement if there is none.
    fn is_read_only(&self) -> bool {
        match &self.transaction {
            Some(open) => open.read_only,
            None => self.settings.is_read_only(),
        }
    }

    pub fn status(&self) -> Status {
        match &self.transaction {
            None => Status::Idle,
            Some(open) if open.failed => Status::Failed,
            Some(_) => Status::InTransaction,
        }
    }

    /// Says who the client is, once it has signed in.
    pub(crate) fn set_user(&self, name: &str, role: Role) {
        self.numbers.set_user(name, Some(role));
    }

    /// The server calls this client by a number, and says there when a statement has to end.
    pub fn with_client(self, client: Arc<Client>) -> Self {
        Self { client, ..self }
    }

    pub fn set_client_number(&self, number: i32) {
        self.numbers.set_client(number);
        self.client.has_locks_of(self.numbers.locks.owner());
        self.tell_application();
    }

    /// Must be called after an error that did not come from this session.
    pub fn fail(&mut self) {
        self.copy = None;
        match &mut self.transaction {
            Some(open) if open.implicit => {
                self.transaction = None;
                self.numbers.events.go_back(0);
            }
            Some(open) => {
                open.failed = true;
                if !open.has_savepoints() {
                    open.writes = Writes::default();
                }
                // Nothing before that savepoint can be undone alone, but all since then is.
                let locks = open
                    .savepoints
                    .last()
                    .map_or(0, |savepoint| savepoint.locks);
                self.numbers.locks.keep_of_transaction(locks);
            }
            // Its commit may have failed.
            None => self.numbers.events.go_back(0),
        }
    }

    /// Fails the transaction if a part of it failed.
    fn guard<T>(&mut self, result: Result<T, SqlError>) -> Result<T, SqlError> {
        result.map_err(|e| {
            let e = self.without_hidden_values(e);
            self.fail();
            e
        })
    }

    /// An error names a row by its key. Whoever may change a table but not read it must not learn that.
    fn without_hidden_values(&self, e: SqlError) -> SqlError {
        let Some(row) = &e.row else {
            return e;
        };
        let actor = self.numbers.actor();
        let can_read = actor.is_superuser() || {
            let catalog = self.catalog();
            // Somebody else can have made another table with this name.
            let table = catalog.table(&row.table).filter(|table| {
                let mut indexes = table.indexes.iter().map(|index| index.number);
                row.number
                    .is_some_and(|n| n == table.number || indexes.any(|index| index == n))
            });
            let access = table.map(|table| &table.about.access);
            let rights = access.map(|access| access.rights_of(Kind::Table, &actor.roles));
            rights.is_some_and(|rights| rights.has(Rights::SELECT))
        };
        match can_read {
            true => e,
            false => e.without_values(),
        }
    }

    /// Runs all statements in the text. Also returns the results from before an error.
    ///
    /// Several statements are one transaction, unless they contain BEGIN or COMMIT.
    pub async fn run_script(&mut self, sql: &str) -> (Vec<Outcome>, Option<SqlError>) {
        let mut outcomes = Vec::new();
        let result = self.run_statements(sql, &mut outcomes).await;
        let result = self.guard(result);
        self.tell_application();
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
        let catalog = self.catalog();
        let mut unknown = None;
        // After an error, most statements are refused before anybody looks at them.
        if self.status() != Status::Failed && catalog.edition.is_shared() {
            match self.db.templates.find(sql, &catalog) {
                Search::Found(script, values) => {
                    let mut params = &values[..];
                    let statements = script.statements.iter().map(|prepared| {
                        let (own, rest) = params.split_at(prepared.params.len());
                        params = rest;
                        Part::Planned(prepared, own)
                    });
                    let statements: Vec<_> = statements.collect();
                    return self.run_all(&statements, script.can_repeat, outcomes).await;
                }
                Search::Again(split) => unknown = Some(split),
                Search::New | Search::Unusual => {}
            }
        }
        let statements = plan::parse(sql)?;
        if let Some(split) = unknown {
            let prepare =
                |statement, types: &[_]| self.prepare_parsed(Some(&statement), types).ok();
            self.db.templates.learn(split, &catalog, prepare);
        }
        let can_repeat = can_repeat(&statements);
        let statements = statements.into_iter().map(|s| Part::Parsed(Arc::new(s)));
        let statements: Vec<_> = statements.collect();
        self.run_all(&statements, can_repeat, outcomes).await
    }

    /// Runs the statements of a script. `can_repeat` is as in [`Script`](super::templates::Script).
    async fn run_all(
        &mut self,
        statements: &[Part<'_>],
        can_repeat: bool,
        outcomes: &mut Vec<Outcome>,
    ) -> Result<(), SqlError> {
        // The client gets all results together after the commit, so what they say only has to be right then.
        self.can_guess = can_repeat && statements.len() > 1 && self.transaction.is_none();
        self.has_guessed = false;
        let last_numbers = self.can_guess.then(|| self.numbers.last());
        let result = self
            .run_each(statements, statements.len() > 1, outcomes)
            .await;
        self.can_guess = false;
        match result {
            Err(e) if self.has_guessed && may_be_wrong_guess(&e) => {
                self.transaction = None;
                self.numbers.events.go_back(0);
                outcomes.clear();
                if let Some(last_numbers) = last_numbers {
                    self.numbers.set_last(last_numbers);
                }
                self.run_each(statements, statements.len() > 1, outcomes)
                    .await
            }
            result => result,
        }
    }

    /// `is_script` says that there are several statements, maybe with some that have run before.
    async fn run_each(
        &mut self,
        statements: &[Part<'_>],
        is_script: bool,
        outcomes: &mut Vec<Outcome>,
    ) -> Result<(), SqlError> {
        self.is_in_script = is_script;
        let result = self.run_all_of(statements, is_script, outcomes).await;
        self.is_in_script = false;
        if result.is_ok() && self.transaction.is_none() {
            self.publish();
        }
        result
    }

    async fn run_all_of(
        &mut self,
        statements: &[Part<'_>],
        is_script: bool,
        outcomes: &mut Vec<Outcome>,
    ) -> Result<(), SqlError> {
        for (index, statement) in statements.iter().enumerate() {
            if is_script && self.transaction.is_none() {
                // `numbers` can still have the settings from before the last statement.
                self.transaction = Some(Open {
                    notes_changes: true,
                    read_only: self.settings.is_read_only(),
                    ..Open::new(true, &self.numbers)
                });
                if index > 0 {
                    self.client.begins_transaction();
                }
            }
            let outcome = match statement {
                Part::Planned(prepared, params) => {
                    if prepared.is_for(&self.catalog()) {
                        self.run(prepared, params).await?
                    } else {
                        // The client hasn't prepared it, so its result can have other columns now.
                        let types: Vec<_> = prepared.params.iter().copied().map(Some).collect();
                        let newer = self.prepare_parsed(prepared.statement.as_ref(), &types)?;
                        self.run(&newer, params).await?
                    }
                }
                Part::Parsed(statement) => {
                    let prepared = self.prepare_parsed(Some(statement), &[])?;
                    if !prepared.params.is_empty() {
                        let message = "there is no parameter $1";
                        return Err(SqlError::new(code::NO_PARAMETER, message));
                    }
                    self.run(&prepared, &[]).await?
                }
            };
            outcomes.push(outcome);
            if self.copy.is_some() {
                if is_script {
                    self.wait_for_copy(&statements[index + 1..]);
                }
                return Ok(());
            }
        }
        if self.transaction.as_ref().is_some_and(|t| t.implicit) {
            // This can take long too, because of deferred foreign keys.
            let interrupt = self.start_interrupt();
            interrupt::with(interrupt, self.commit()).await?;
        }
        Ok(())
    }

    /// For something that begins now, and has as much time as a statement.
    fn start_interrupt(&self) -> Interrupt {
        let limit = self.settings().timeout("statement_timeout");
        self.client.start(limit.map(|limit| Instant::now() + limit))
    }

    /// `pg_stat_activity` shows the name.
    fn tell_application(&self) {
        let name = self.settings().get_set("application_name");
        self.client.is_called(name.unwrap_or_default());
    }

    /// The types of parameters, with the labels that they have now.
    pub fn newest_types<'a>(&self, types: &'a [Type]) -> Cow<'a, [Type]> {
        if types.iter().all(|ty| ty.enumeration().is_none()) {
            return types.into();
        }
        let types = types.iter().copied();
        let catalog = self.catalog();
        types.map(|ty| catalog.types.newest_of(ty)).collect()
    }

    /// Fills in the types of the user that have these numbers. Those that nobody knows stay unknown.
    pub fn fill_in_types(&self, types: &mut [Option<Type>], oids: &[u32]) {
        let mut fill_in = || {
            let catalog = self.catalog();
            let mut is_missing = false;
            for (ty, oid) in types.iter_mut().zip(oids) {
                if ty.is_none() && *oid >= enums::Id::FIRST_OID {
                    *ty = catalog.types.with_oid(*oid);
                    is_missing |= ty.is_none();
                }
            }
            is_missing
        };
        // Another node may have made it. Once is enough for all of them.
        if fill_in()
            && self.db.has_other_nodes()
            && block_in_place(|| self.db.reload_catalog()).is_ok()
        {
            fill_in();
        }
    }

    /// Whether there are other tables or types than when a value of one of these types gave this error, because this node
    /// hadn't heard of them.
    pub fn has_newer_types(&self, types: &[Type], error: &SqlError) -> bool {
        if types.iter().all(|ty| ty.enumeration().is_none()) || !self.may_be_old(error) {
            return false;
        }
        let known = self.catalog().changes;
        block_in_place(|| self.db.reload_catalog()).is_ok() && self.catalog().changes != known
    }

    /// Prepares one statement. `types` are the parameter types that the client knows.
    pub fn prepare(
        &mut self,
        sql: &str,
        types: &[Option<Type>],
    ) -> Result<Arc<Prepared>, SqlError> {
        if let Some(plan) = plan::backup(sql) {
            return self.guard(plan.map(|plan| Arc::new(Prepared::without_params(plan))));
        }
        let catalog = self.catalog();
        let mut unknown = None;
        if self.status() != Status::Failed && catalog.edition.is_shared() {
            match self.db.templates.statement(sql, types, &catalog) {
                StatementSearch::Found(prepared) => return Ok(prepared),
                StatementSearch::Again(key) => unknown = Some(key),
                StatementSearch::New => {}
            }
        }
        let prepared = plan::parse(sql).and_then(|statements| {
            if statements.len() > 1 {
                let message = "cannot insert multiple commands into a prepared statement";
                return Err(SqlError::new(code::SYNTAX, message));
            }
            let statement = statements.into_iter().next().map(Arc::new);
            self.prepare_parsed(statement.as_ref(), types)
        });
        let prepared = Arc::new(self.guard(prepared)?);
        if let Some(key) = unknown {
            self.db.templates.learn_statement(key, &prepared);
        }
        Ok(prepared)
    }

    fn prepare_parsed(
        &self,
        statement: Option<&Arc<Statement>>,
        types: &[Option<Type>],
    ) -> Result<Prepared, SqlError> {
        if let Some(statement) = statement {
            self.take_schema_for(statement);
        }
        let mut params = types.to_vec();
        let mut catalog = self.catalog();
        let plan = |s: &Statement, catalog: &Catalog, params: &mut Vec<_>| {
            let own = self.plan_prepared(s, params);
            let (plan, needs) = needs::collect(|| own.unwrap_or_else(|| plan(s, catalog, params)));
            match plan {
                Ok(plan) => {
                    needs::check_not_of_others(&needs, catalog)?;
                    Ok(Planned { plan, needs })
                }
                Err(e) => {
                    needs::check_schemas(&needs, catalog, &self.next_actor(catalog))?;
                    Err(e)
                }
            }
        };
        needs::take_missing();
        let mut planned = statement.map(|s| plan(s, &catalog, &mut params));
        let misses_name = needs::take_missing() && self.db.has_other_nodes();
        let error = planned.as_ref().and_then(|planned| planned.as_ref().err());
        if let Some(statement) = statement
            && (misses_name || error.is_some_and(|e| self.may_be_old(e)))
        {
            // Another node may have made or altered the table.
            let result = block_in_place(|| self.db.reload_catalog());
            if misses_name || error.is_some_and(|e| e.code == code::NO_TABLE) {
                result.map_err(read_error)?;
            }
            let newer = self.catalog();
            if newer.changes != catalog.changes {
                params = types.to_vec();
                catalog = newer;
                planned = Some(plan(statement, &catalog, &mut params));
            }
        }
        let ends = match &planned {
            Some(Ok(planned)) => planned.plan.can_end_failure(),
            Some(Err(_)) => false,
            None => true,
        };
        if self.status() == Status::Failed && !ends {
            return Err(failed_transaction());
        }
        let (plan, needs) = match planned.transpose()? {
            Some(Planned { plan, needs }) => (Some(plan), needs),
            None => (None, Vec::new()),
        };
        Ok(Prepared {
            plan,
            params: params
                .into_iter()
                .map(|t| t.unwrap_or(Type::Text))
                .collect(),
            statement: statement.cloned(),
            edition: Some(catalog.edition),
            needs,
            is_free: false,
            newer: Mutex::new(None),
        })
    }

    /// Whether a statement can have failed only because this node hasn't heard yet of what another one did to the
    /// tables.
    fn may_be_old(&self, e: &SqlError) -> bool {
        // Those of a value, a constraint, and a name or type.
        let classes = ["22", "23", "3F", "42"];
        self.db.has_other_nodes() && classes.iter().any(|class| e.code.starts_with(class))
    }

    /// After this, [`Self::catalog`] has the rights that count now.
    fn renew_rights(&mut self) {
        if let Some(open) = &mut self.transaction {
            open.own.renew_rights(&self.db);
        }
    }

    pub async fn execute(
        &mut self,
        prepared: &Prepared,
        params: &[Value],
    ) -> Result<Outcome, SqlError> {
        let result = match self.renewed(prepared) {
            Ok(Some(newer)) => self.run(&newer, params).await,
            Ok(None) => self.run(prepared, params).await,
            Err(e) => Err(e),
        };
        let result = self.guard(result);
        self.tell_application();
        result
    }

    /// Runs a statement, which can be ended if it isn't a part of another one.
    async fn run(&mut self, prepared: &Prepared, params: &[Value]) -> Result<Outcome, SqlError> {
        if interrupt::is_in_statement() {
            return self.run_part(prepared, params).await;
        }
        // Not in each part, which may need what another one has set.
        let (now, afterwards) = (self.settings().clone(), self.settings_afterwards().clone());
        self.numbers.show_settings(now, afterwards);
        self.numbers.locks.begin_statement();
        let interrupt = self.start_interrupt();
        let result = {
            let statement = pin!(async {
                // The client can have said so before it began.
                interrupt::check()?;
                let outcome = match self.run_part(prepared, params).await {
                    Err(e) => return Err(self.or_read_changed(e).await),
                    Ok(outcome) => outcome,
                };
                self.keep_changed_settings();
                Ok(outcome)
            });
            interrupt::with(interrupt, statement).await
        };
        self.numbers.locks.end_statement(self.transaction.is_none());
        if self.transaction.is_none() {
            match &result {
                // A script that makes a table commits that at once, but it can still fail.
                Ok(_) if self.is_in_script && !matches!(prepared.plan, Some(Plan::Commit)) => {}
                Ok(_) => self.publish(),
                Err(_) => self.numbers.events.go_back(0),
            }
        }
        result
    }

    /// With a savepoint, a statement itself finds a key that somebody else has taken. See [`Self::unless_read_changed`].
    async fn or_read_changed(&self, e: SqlError) -> SqlError {
        match &self.transaction {
            Some(open) if e.code == code::UNIQUE => {
                self.unless_read_changed(e, open.own.writes_of_looks())
                    .await
            }
            _ => e,
        }
    }

    /// If a transaction has seen that a value isn't there, and now somebody else has it, it should look again and decide
    /// again. So that is another error than one about a value that was there all the time.
    async fn unless_read_changed(&self, e: SqlError, looks: Vec<Write>) -> SqlError {
        if looks.is_empty() {
            return e;
        }
        let looks = Transaction {
            writes: looks,
            ..Transaction::default()
        };
        match self.db.ledger.commit(looks, self.is_alone()).await {
            Err(Error::Rejected(Reject::ReadChanged(_))) => read_changed(),
            _ => e,
        }
    }

    async fn run_part(
        &mut self,
        prepared: &Prepared,
        params: &[Value],
    ) -> Result<Outcome, SqlError> {
        let Some(plan) = &prepared.plan else {
            return Ok(Outcome::Empty);
        };
        let failed = self.status() == Status::Failed;
        if failed && !plan.can_end_failure() {
            return Err(failed_transaction());
        }
        let alone = self.transaction.is_none();
        let started = Instant::now();
        let (locks, events) = (self.numbers.locks.mark(), self.numbers.events.len());
        loop {
            self.renew_rights();
            // It can be older than the last change of a table.
            let catalog = self.catalog();
            let newer = match prepared.edition {
                Some(edition) if edition != catalog.edition => prepared.plan_again(&catalog),
                _ => Ok(None),
            };
            let result = match newer {
                Ok(newer) => {
                    self.find_actor(&catalog);
                    let is_own = !catalog.edition.is_shared();
                    self.numbers.set_rights(is_own.then(|| catalog.clone()));
                    let (plan, needs) = match newer.as_deref() {
                        Some(newer) => (&newer.plan, &newer.needs[..]),
                        None => (plan, &prepared.needs[..]),
                    };
                    let needs = if prepared.is_free { &[] } else { needs };
                    let actor = self.numbers.actor();
                    // What it has changed itself could give it rights that somebody else has taken away meanwhile.
                    let open = self.transaction.as_ref();
                    let is_too_old = open.is_some_and(|open| open.own.is_too_old(&self.db));
                    let is_allowed = match is_too_old && !plan.can_end_failure() {
                        true => Err(tables_changed()),
                        false => Ok(()),
                    };
                    let is_allowed =
                        is_allowed.and_then(|()| needs::check(needs, &catalog, &actor));
                    let changes_rows = matches!(
                        plan,
                        Plan::Insert(_) | Plan::Change(_) | Plan::WithChanges(_)
                    );
                    match is_allowed.and_then(|()| self.begin_to_read(plan)) {
                        Ok(()) if alone && changes_rows && self.settings().is_repeatable() => {
                            self.change_as_of_one_time(plan, params).await
                        }
                        Ok(()) => self.run_plan(plan, params).await,
                        Err(e) => Err(e),
                    }
                }
                Err(e) => Err(e),
            };
            let error = match result {
                // Somebody has dropped or altered one of the tables since.
                Err(e) if e.code == code::NO_TABLE => {
                    block_in_place(|| self.db.reload_catalog()).map_err(read_error)?;
                    e
                }
                Err(e) if self.may_be_old(&e) && !plan.alters_tables() => {
                    let result = block_in_place(|| self.db.reload_catalog());
                    if result.is_err() || self.catalog().edition == catalog.edition {
                        return Err(e);
                    }
                    e
                }
                result => return result,
            };
            // If it knew the newest tables, only a name in a text can be missing, as in `'a'::regclass`. But a COMMIT
            // fails because of what was written before.
            let knew_all = self.db.catalog().changes == catalog.changes;
            if !alone && knew_all && !matches!(plan, Plan::Commit) {
                return Err(error);
            }
            if !alone {
                // It is either gone, or there is another one with its name.
                prepared.plan_again(&self.catalog())?;
                return Err(match plan {
                    // This was only the type that it knew.
                    Plan::CreateTable { .. } if error.code == code::NO_SETTING => tables_changed(),
                    Plan::Drop(_)
                    | Plan::Truncate(_)
                    | Plan::Alter(_)
                    | Plan::User(_)
                    | Plan::Grant(_)
                    | Plan::Type(_)
                    | Plan::Schema(_)
                    | Plan::Sequence(_)
                    | Plan::Comment(_)
                    | Plan::CreateTable { .. }
                    | Plan::CreateTableAs(_)
                    | Plan::CreateView(_)
                    | Plan::CreateIndex(_) => error,
                    _ => tables_changed(),
                });
            }
            if self.catalog().edition == catalog.edition || started.elapsed() >= MAX_RETRY {
                return Err(error);
            }
            self.transaction = None;
            self.numbers.locks.go_back(locks);
            self.numbers.events.go_back(events);
        }
    }

    /// The transaction that BEGIN has started.
    fn block(&mut self, what: &str) -> Result<&mut Open, SqlError> {
        let open = self.transaction.as_mut().filter(|open| !open.implicit);
        open.ok_or_else(|| {
            let message = format!("{what} can only be used in transaction blocks");
            SqlError::new(code::NO_TRANSACTION, message)
        })
    }

    async fn explain(
        &mut self,
        explain: &ExplainPlan,
        params: &[Value],
    ) -> Result<Outcome, SqlError> {
        let now = self.now();
        let args;
        // For an EXECUTE, its statement with the arguments, which are only computed once.
        let mut prepared = None;
        let (plan, params) = match &explain.plan {
            Plan::Execute(execute) => {
                args = self.arguments(execute, params).await?;
                let prepared = &**prepared.insert(&execute.prepared);
                let catalog = self.catalog();
                let newer = prepared.plan_again(&catalog)?;
                let needs = newer.as_ref().map_or(&prepared.needs, |newer| &newer.needs);
                needs::check(needs, &catalog, &self.numbers.actor())?;
                let newer = newer.as_ref().map(|newer| &newer.plan);
                let plan = newer.or(prepared.plan());
                (plan.cloned().unwrap_or(Plan::Rollback), &args[..])
            }
            plan => (plan.clone(), params),
        };
        let plan = {
            let own = self.transaction.as_ref().map(Open::before);
            let nothing = self.nothing();
            let own = own.unwrap_or(&nothing);
            select::explain::explain(&self.db, &plan, params, &now, own)?
        };
        let Some(mut plan) = plan else {
            return Err(SqlError::unsupported("EXPLAIN of this statement"));
        };
        let mut time = None;
        if explain.analyze {
            let started = Instant::now();
            let outcome = match prepared {
                Some(prepared) => Box::pin(self.run(prepared, params)).await?,
                None => Box::pin(self.run_plan(&explain.plan, params)).await?,
            };
            let count = match outcome {
                Outcome::Rows { rows, .. } => rows.len(),
                Outcome::Changed { count, .. } => count,
                _ => 0,
            };
            time = Some(started.elapsed());
            plan.title += &format!(" (actual rows={count})");
        }
        let mut lines = plan.lines();
        if let Some(time) = time {
            let millis = time.as_secs_f64() * 1e3;
            lines.push(format!("Execution Time: {millis:.3} ms"));
        }
        let rows = lines.into_iter().map(|line| vec![Value::Text(line)]);
        Ok(Outcome::Rows {
            tag: "EXPLAIN",
            columns: show_columns(QUERY_PLAN),
            rows: rows.collect(),
        })
    }

    async fn run_plan(&mut self, plan: &Plan, params: &[Value]) -> Result<Outcome, SqlError> {
        let failed = self.status() == Status::Failed;
        let is_read_only = self.is_read_only();
        self.numbers.set_read_only(is_read_only);
        let as_of = self.transaction.as_ref().and_then(|t| t.own.as_of.as_ref());
        self.numbers.set_as_of(as_of.map(|pin| pin.time()));
        if plan.makes_temporary() {
            self.make_temporary_schema().await?;
        }
        if let Some(open) = &mut self.transaction
            && !failed
            && guesses::can_look(plan)
        {
            open.settle_guesses(&self.db)?;
        }
        match plan {
            Plan::Begin(modes) => {
                let open = self.transaction.as_ref();
                let is_new = open.is_none_or(|open| open.implicit && !open.has_begun);
                // Like Postgres, BEGIN in a transaction does nothing.
                let open = self
                    .transaction
                    .get_or_insert_with(|| Open::new(false, &self.numbers));
                open.implicit = false;
                open.notes_changes = true;
                open.read_only = match modes.read_only {
                    Some(read_only) if is_new => read_only,
                    given => open.read_only || given == Some(true),
                };
                self.set_isolation(modes)?;
                Ok(Outcome::Done("BEGIN"))
            }
            Plan::Rollback => {
                self.transaction = None;
                self.numbers.events.go_back(0);
                Ok(Outcome::Done("ROLLBACK"))
            }
            // A failed transaction can't be committed, and the answer has to say so.
            Plan::Commit if failed => {
                self.transaction = None;
                self.numbers.events.go_back(0);
                Ok(Outcome::Done("ROLLBACK"))
            }
            Plan::Commit => {
                self.commit().await?;
                Ok(Outcome::Done("COMMIT"))
            }
            Plan::Savepoint(name) => {
                self.block("SAVEPOINT")?.save(name)?;
                Ok(Outcome::Done("SAVEPOINT"))
            }
            Plan::Release(name) => {
                let open = self.block("RELEASE SAVEPOINT")?;
                let index = open.savepoint(name)?;
                open.release(index);
                Ok(Outcome::Done("RELEASE"))
            }
            Plan::RollbackTo(name) => {
                self.block("ROLLBACK TO SAVEPOINT")?.restore(name)?;
                Ok(Outcome::Done("ROLLBACK"))
            }
            Plan::Accepted(tag) => Ok(Outcome::Done(tag)),
            Plan::Say(event) => {
                let tag = match event {
                    Event::Listen(_) => "LISTEN",
                    Event::Unlisten(_) | Event::UnlistenAll => "UNLISTEN",
                    Event::Notify(_) => "NOTIFY",
                };
                if tag != "UNLISTEN" {
                    self.numbers.check_channels()?;
                }
                self.numbers.events.add(event.clone())?;
                Ok(Outcome::Done(tag))
            }
            Plan::Prepare(name, prepared) => self.keep_prepared(name, prepared),
            Plan::Execute(execute) => self.execute_prepared(execute, params).await,
            Plan::Deallocate(name) => {
                self.forget_prepared(name.as_deref());
                Ok(Outcome::Done(match name {
                    Some(_) => "DEALLOCATE",
                    None => "DEALLOCATE ALL",
                }))
            }
            Plan::DiscardAll => {
                self.forget_prepared(None);
                self.close_cursor(None)?;
                self.set_role(true, None, false)?;
                self.set(&SetChange::All, false)?;
                self.numbers.locks.release_session();
                self.numbers.events.add(Event::UnlistenAll)?;
                self.discard_temporary().await?;
                Ok(Outcome::Done("DISCARD ALL"))
            }
            Plan::DiscardTemporary => {
                self.discard_temporary().await?;
                Ok(Outcome::Done("DISCARD TEMP"))
            }
            Plan::Declare(declaration) => self.declare(declaration, params).await,
            Plan::Fetch(fetch) => self.fetch(fetch),
            Plan::Close(name) => self.close_cursor(name.as_deref()),
            Plan::LockTable => {
                if self.transaction.is_none() {
                    let message = "LOCK TABLE can only be used in transaction blocks";
                    return Err(SqlError::new("25P01", message));
                }
                Ok(Outcome::Done("LOCK TABLE"))
            }
            Plan::Vacuum => {
                if self.transaction.is_some() {
                    let message = "VACUUM cannot run inside a transaction block";
                    return Err(SqlError::new(code::ACTIVE_TRANSACTION, message));
                }
                Ok(Outcome::Done("VACUUM"))
            }
            Plan::Set {
                tag,
                change,
                is_local,
            } => {
                self.set(change, *is_local)?;
                Ok(Outcome::Done(tag))
            }
            Plan::SetRole {
                is_session,
                name,
                is_local,
                tag,
            } => {
                self.set_role(*is_session, name.as_deref(), *is_local)?;
                Ok(Outcome::Done(tag))
            }
            Plan::Explain(explain) => self.explain(explain, params).await,
            Plan::CopyTo(copy) => self.copy_to(copy).await,
            Plan::CopyFrom(copy) => self.start_copy(copy),
            Plan::SetSnapshot(time) => {
                self.read_as_of(*time)?;
                Ok(Outcome::Done("SET"))
            }
            Plan::SetTransaction(modes) => {
                self.set_isolation(modes)?;
                if let (Some(open), Some(read_only)) = (&mut self.transaction, modes.read_only) {
                    let is_late = open.has_begun || open.has_savepoints();
                    if open.read_only && !read_only && is_late {
                        let message = "a read-only transaction can't be made read-write";
                        return Err(SqlError::new(code::ACTIVE_TRANSACTION, message));
                    }
                    open.read_only = read_only;
                }
                Ok(Outcome::Done("SET"))
            }
            Plan::SetConstraints { names, is_deferred } => {
                // Without BEGIN, it ends with the statement, and only a wrong name matters.
                let mut alone = None;
                let open = self.transaction.as_mut();
                let open = open.unwrap_or_else(|| alone.insert(Open::new(true, &self.numbers)));
                block_in_place(|| open.set_constraints(&self.db, names, *is_deferred))?;
                Ok(Outcome::Done("SET CONSTRAINTS"))
            }
            Plan::Show(name) => {
                let own;
                let value = match name.as_str() {
                    SESSION_USER | IS_SUPERUSER | IS_READ_ONLY => {
                        own = self.numbers.shown_role(name);
                        &own
                    }
                    _ => self.settings().get(name).ok_or_else(|| no_setting(name))?,
                };
                Ok(Outcome::Rows {
                    tag: "SHOW",
                    columns: show_columns(name),
                    rows: vec![vec![Value::Text(value.into())]],
                })
            }
            Plan::Backup(folder) => {
                if self.transaction.is_some() {
                    let message = "BACKUP can't run in a transaction";
                    return Err(SqlError::new(code::ACTIVE_TRANSACTION, message));
                }
                let message = "only a superuser may back up the database";
                self.numbers.actor().check_superuser(message)?;
                // This copies files, which can take minutes.
                let receipt = block_in_place(|| self.db.ledger.back_up(folder));
                let receipt = receipt.map_err(read_error)?;
                let bytes = |n: u64| Value::Int(n as i64);
                Ok(Outcome::Rows {
                    tag: "BACKUP",
                    columns: backup_columns(),
                    rows: vec![vec![
                        Value::from_time(Time::new(receipt.as_of)),
                        bytes(receipt.bytes),
                        bytes(receipt.new_bytes),
                    ]],
                })
            }
            Plan::CreateTable {
                table,
                sequences,
                references,
                uniques,
                if_not_exists,
                on_commit,
            } => {
                let constraints = (&references[..], &uniques[..]);
                self.create_table(table, sequences, constraints, *if_not_exists, *on_commit)
                    .await?;
                Ok(Outcome::Done("CREATE TABLE"))
            }
            Plan::CreateTableAs(plan) => self.create_table_as(plan).await,
            Plan::CreateIndex(index) => {
                if index.is_concurrent && self.transaction.as_ref().is_some_and(|t| !t.implicit) {
                    let message = "CREATE INDEX CONCURRENTLY cannot run inside a transaction block";
                    return Err(SqlError::new(code::ACTIVE_TRANSACTION, message));
                }
                match index.changes_table() {
                    // It has to be compared with the rows that are there, like a constraint.
                    true => self.alter(&index.as_change(), "CREATE INDEX").await?,
                    false => self.create_index(index).await?,
                }
                Ok(Outcome::Done("CREATE INDEX"))
            }
            Plan::Drop(drop) => {
                let tag = match drop.kind {
                    DropKind::Table => "DROP TABLE",
                    DropKind::Index => "DROP INDEX",
                    DropKind::View => "DROP VIEW",
                    DropKind::Sequence => "DROP SEQUENCE",
                };
                self.change_tables(tag, |open, db| open.drop_tables(db, drop, true))
                    .await?;
                Ok(Outcome::Done(tag))
            }
            Plan::Truncate(plan) => {
                self.change_tables("TRUNCATE TABLE", |open, db| {
                    open.truncate_tables(db, plan, true)
                })
                .await?;
                Ok(Outcome::Done("TRUNCATE TABLE"))
            }
            Plan::Sequence(plan) => {
                let tag = plan.tag();
                self.change_tables(tag, |open, db| open.change_sequence(db, plan))
                    .await?;
                Ok(Outcome::Done(tag))
            }
            Plan::Comment(plan) => {
                self.change_tables("COMMENT", |open, db| open.comment(db, plan))
                    .await?;
                Ok(Outcome::Done("COMMENT"))
            }
            Plan::CreateView(plan) => {
                self.change_tables("CREATE VIEW", |open, db| open.create_view(db, plan))
                    .await?;
                Ok(Outcome::Done("CREATE VIEW"))
            }
            Plan::User(plan) => {
                self.change_users(plan).await?;
                Ok(Outcome::Done(plan.tag()))
            }
            Plan::Grant(plan) => {
                let tag = plan.tag();
                self.change_tables(tag, |open, db| open.grant(db, plan))
                    .await?;
                Ok(Outcome::Done(tag))
            }
            Plan::Schema(plan) => {
                self.change_schemas(plan).await?;
                Ok(Outcome::Done(plan.tag()))
            }
            Plan::Type(plan) => {
                self.change_types(plan).await?;
                Ok(Outcome::Done(plan.tag()))
            }
            Plan::Alter(alter) => {
                let tag = match alter {
                    AlterPlan::Table {
                        only: Some(only), ..
                    } => match only {
                        Only::View => "ALTER VIEW",
                        Only::Sequence => "ALTER SEQUENCE",
                        Only::Type => "ALTER TYPE",
                    },
                    AlterPlan::Table { .. } => "ALTER TABLE",
                    AlterPlan::RenameIndex { .. } => "ALTER INDEX",
                };
                self.alter(alter, tag).await?;
                Ok(Outcome::Done(tag))
            }
            Plan::Select(select) => {
                self.check_all_readable(select)?;
                Ok(Outcome::Rows {
                    tag: "SELECT",
                    columns: select.columns.clone(),
                    rows: self.select(select, params).await?,
                })
            }
            Plan::SelectForUpdate(select) => Ok(Outcome::Rows {
                tag: "SELECT",
                columns: select.columns.clone(),
                rows: self.select_for_update(select, params).await?,
            }),
            Plan::Insert(insert) => {
                let known = insert.knowing(|function| self.know(function));
                self.insert(known.as_ref().unwrap_or(insert), params).await
            }
            Plan::Change(change) => {
                let known = change.knowing(|function| self.know(function));
                self.change(known.as_ref().unwrap_or(change), params).await
            }
            Plan::WithChanges(all) => self.run_with_changes(all, params).await,
        }
    }

    /// The rows of a transaction that has done nothing yet.
    fn nothing(&self) -> OwnRows {
        OwnRows::with(&self.numbers)
    }

    fn know(&self, function: CatalogFunction) -> Known {
        let own = self.transaction.as_ref().map(|open| &open.own);
        select::know(&self.db, Some(own.unwrap_or(&self.nothing())), function)
    }

    async fn select(
        &mut self,
        select: &Select,
        params: &[Value],
    ) -> Result<Vec<Vec<Value>>, SqlError> {
        let own = self.transaction.as_ref().map(Open::before);
        let nothing = self.nothing();
        let own = own.unwrap_or(&nothing);
        let now = self.now();
        let rows = select::run_on_runtime(&self.db, select, params, &now, own).await?;
        if let Some(open) = &mut self.transaction {
            open.note_looks();
            let looked_at = open.own.take_looked_at();
            open.pin(looked_at);
            open.pin_kept();
        }
        Ok(rows)
    }

    async fn select_for_update(
        &mut self,
        select: &SelectForUpdate,
        params: &[Value],
    ) -> Result<Vec<Vec<Value>>, SqlError> {
        self.check_writable_to(&select.table, "SELECT FOR UPDATE")?;
        self.check_all_readable(&select.rows)?;
        let mut rows = self.rows_for_update(select, params).await?;
        for row in &mut rows {
            let hidden = row.split_off(select.columns.len());
            // A statement by itself has nothing to protect.
            if let Some(open) = &mut self.transaction {
                open.fix(&select.table, hidden)?;
            }
        }
        Ok(rows)
    }

    /// The rows of [`Self::select_for_update`], and what is hidden behind them. Others who don't want to wait for them
    /// know about them until the end of the transaction.
    async fn rows_for_update(
        &mut self,
        select: &SelectForUpdate,
        params: &[Value],
    ) -> Result<Vec<Vec<Value>>, SqlError> {
        let SelectForUpdate { table, taken, .. } = select;
        let locks = &self.numbers.clone().locks;
        let hidden = select.columns.len();
        if *taken == IfTaken::Shown {
            let rows = self.select(&select.rows, params).await?;
            if self.transaction.is_some() {
                for row in &rows {
                    let key = advisory::Key::of_row(&table.key_among(&row[hidden..]));
                    locks.note_row_of_several(key, select.is_shared);
                }
            }
            return Ok(rows);
        }
        let mut read = select.rows.clone();
        let mut bounds = (0, None);
        if *taken == IfTaken::Skipped {
            let own = self.transaction.as_ref().map(Open::before);
            let nothing = self.nothing();
            let own = own.unwrap_or(&nothing);
            bounds = select::bounds_of(&self.db, &read, params, &self.now(), own)?;
            read.offset = None;
        }
        let (offset, limit) = bounds;
        let needed = limit.map(|limit| limit.saturating_add(offset));
        let mut tries = 0;
        loop {
            tries += 1;
            let released = self.db.advisory.released_rows();
            let others = self.db.advisory.rows_of(table.number);
            let asked = needed.map(|needed| match needed {
                0 => 0,
                // Those of others can come first.
                needed => needed.saturating_add(others),
            });
            if let Some(asked) = asked {
                let asked = i64::try_from(asked).unwrap_or(i64::MAX);
                read.limit = Some(Expr::Const(Value::Int(asked)));
            }
            let rows = self.select(&read, params).await?;
            let is_all = asked.is_none_or(|asked| rows.len() < asked);
            let mut found = Vec::new();
            let mut is_old = false;
            for row in rows {
                if needed == Some(found.len()) {
                    break;
                }
                let key = advisory::Key::of_row(&table.key_among(&row[hidden..]));
                match locks.note_row(key, select.is_shared) {
                    // Whoever had it may have changed it after this has read it.
                    Noted::Now => is_old |= self.db.advisory.is_released_since(key, released),
                    Noted::Before => {}
                    Noted::Taken if *taken == IfTaken::Skipped => continue,
                    Noted::Taken => {
                        let table = table.name.plain();
                        let message =
                            format!("could not obtain lock on row in relation \"{table}\"");
                        return Err(SqlError::new(code::LOCK_NOT_AVAILABLE, message));
                    }
                }
                found.push(row);
            }
            let is_short = !is_all && needed.is_some_and(|needed| found.len() < needed);
            let open = self.transaction.as_ref();
            let reads_newest = open.is_none_or(|open| open.own.as_of.is_none());
            // Nobody else can take the rows that it has now, so another try mostly finds the same ones. If not, the commit
            // still finds out what has changed.
            if (is_short || is_old && reads_newest) && tries < MAX_TRIES_FOR_ROWS {
                continue;
            }
            found.drain(..offset.min(found.len()));
            return Ok(found);
        }
    }

    /// Fails if the transaction has altered a table, because the shards can only use the old one until the commit.
    fn check_not_altered(&self, table: &Table) -> Result<(), SqlError> {
        match &self.transaction {
            Some(open) => open.check_not_altered(table),
            None => Ok(()),
        }
    }

    /// Whether the transaction can still read all tables of a query.
    fn check_all_readable(&self, select: &Select) -> Result<(), SqlError> {
        let mut tables = select.all_tables().into_iter();
        tables.try_for_each(|table| self.check_readable(table))
    }

    /// The rows of an INSERT, the results of its subqueries, and the memory of the rows.
    fn new_rows(
        &mut self,
        insert: &Insert,
        params: &[Value],
        now: &Value,
        given: Vec<Vec<Value>>,
    ) -> Result<(Vec<NewRow>, Answers, Reserved), SqlError> {
        let query = &insert.query;
        let mut memory = self.db.join_memory.reserve(0)?;
        if !given.is_empty() || insert.values.is_some() && query.subqueries.is_empty() {
            let answers = Answers::default();
            let rows = insert::rows(insert, params, now, given, &answers, &mut memory)?;
            return Ok((rows, answers, memory));
        }
        self.check_all_readable(query)?;
        let own = self.transaction.as_ref().map(Open::before);
        let nothing = self.nothing();
        let own = own.unwrap_or(&nothing);
        let result = block_in_place(|| {
            let meter = Some(&self.db.join_memory);
            let output = select::run_with_answers(&self.db, query, params, now, meter, own)?;
            // The new rows depend on what it has read.
            own.keep_looked_at();
            let (found, answers) = (output.rows, output.answers);
            let rows = insert::rows(insert, params, now, found, &answers, &mut memory)?;
            Ok((rows, answers, memory))
        });
        if let Some(open) = &mut self.transaction {
            open.note_looks();
            open.pin_kept();
        }
        result
    }

    /// Whether the transaction can still read a table.
    fn check_readable(&self, table: &Table) -> Result<(), SqlError> {
        match &self.transaction {
            Some(open) => open.check_readable(table),
            None => Ok(()),
        }
    }

    fn now(&self) -> Value {
        match &self.transaction {
            Some(open) => open.started_at.clone(),
            None => Value::from_time(now()),
        }
    }

    fn check_writable(&self, what: &str) -> Result<(), SqlError> {
        if self.is_read_only() {
            let message = format!("cannot execute {what} in a read-only transaction");
            return Err(SqlError::new(code::READ_ONLY, message));
        }
        Ok(())
    }

    /// The same for the rows of a table. Nobody else sees those of a temporary one.
    fn check_writable_to(&self, table: &Table, what: &str) -> Result<(), SqlError> {
        match table.name.is_temporary() {
            true => Ok(()),
            false => self.check_writable(what),
        }
    }

    /// Returns `false` if there is already one with this name, and that is fine.
    async fn create_table(
        &mut self,
        table: &Table,
        sequences: &[NewSequence],
        (references, uniques): (&[NewReference], &[NewUnique]),
        if_not_exists: bool,
        on_commit: Option<OnCommit>,
    ) -> Result<bool, SqlError> {
        self.check_writable("CREATE TABLE")?;
        let name = &table.name;
        if self.db.has_other_nodes() {
            // It, or something with the name of a constraint, may have been made or dropped on another node.
            block_in_place(|| self.db.reload_catalog()).map_err(read_error)?;
        }
        let alone = self.transaction.is_none();
        let open = self
            .transaction
            .get_or_insert_with(|| Open::new(true, &self.numbers));
        open.own.renew_rights(&self.db);
        if open.own.catalog(&self.db).has(name) {
            if !if_not_exists {
                return Err(table_exists(name));
            }
            if alone {
                self.transaction = None;
            }
            return Ok(false);
        }
        let mut table = table.clone();
        let catalog = open.own.catalog(&self.db);
        open.check_may_make(&catalog, name.schema())?;
        catalog.types.renew(&mut table.columns)?;
        check_types_last(&table)?;
        // It can have comments from another table.
        Arc::make_mut(&mut table.about).access =
            catalog.first_access(open.actor().role, name.schema(), Kind::Table);
        for reference in references {
            let (other, columns) = reference.referred();
            open.check_may_refer(&catalog, other, columns)?;
        }
        let mut needs = Vec::new();
        for reference in references {
            let other = if reference.table == *name {
                Arc::new(table.clone())
            } else {
                let (other, number) = open.table(&self.db, &reference.table)?;
                needs.extend(number);
                other
            };
            let new: Vec<_> = match reference.table == *name {
                true => uniques
                    .iter()
                    .filter(|unique| unique.kind.is_some() && unique.only.is_none())
                    .map(|unique| unique.columns.clone())
                    .collect(),
                false => Vec::new(),
            };
            table
                .references
                .push(reference.resolve(&table, &other, &new)?);
        }
        needs.extend(needed_sequences(&open.own.catalog(&self.db), &table)?);
        // Otherwise its constraints could end up at a table with this name that somebody else has just made.
        if !if_not_exists || !uniques.is_empty() || !sequences.is_empty() {
            open.writes.must_be_new.insert(open.writes.len());
        }
        let first = open.writes.is_empty();
        let source = Source::Table(name.clone());
        open.make(&self.db, source, table.encode(), needs)?;
        if name.is_temporary() {
            open.on_commit.insert(name.clone(), on_commit);
        }
        for sequence in sequences {
            let catalog = open.own.catalog(&self.db);
            let name = sequence.name(&table, |name| catalog.has(name));
            open.writes.must_be_new.insert(open.writes.len());
            let sequence = NewSequence {
                about: open.first_about(&catalog, name.schema(), Kind::Sequence),
                ..sequence.clone()
            };
            let source = Source::Sequence(name);
            open.make(&self.db, source, sequence.encode(), Vec::new())?;
        }
        for unique in uniques {
            let catalog = open.own.catalog(&self.db);
            // A given name is known to be different from those of the other constraints.
            let is_used = |name: &str| {
                table.checks.iter().any(|check| check.name == name)
                    || table.references.iter().any(|r| r.name == name)
            };
            let name = unique.name(&table, |name| catalog.has(name) || is_used(name.plain()))?;
            let index = NewIndex {
                table: table.name.clone(),
                columns: unique.columns.clone(),
                only: unique.only,
                unique: unique.kind,
                is_filled: true,
            };
            open.writes.must_be_new.insert(open.writes.len());
            open.make(&self.db, Source::Index(name), index.encode(), Vec::new())?;
        }
        // A script that creates tables usually goes on to fill them, which takes a table that
        // exists. So unless the script has BEGIN, the table is made at once.
        if open.implicit && first {
            let settings = open.settings.clone();
            match self.commit().await {
                // Somebody else was faster.
                Err(e) if if_not_exists && e.code == code::DUPLICATE_TABLE => {
                    block_in_place(|| self.db.refresh_catalog()).map_err(read_error)?;
                    if !self.db.catalog().has(name) {
                        return Err(e); // This is about the name of a constraint.
                    }
                    self.transaction = (!alone).then(|| self.open_with(settings));
                    return Ok(false);
                }
                result => {
                    result?;
                }
            }
        }
        Ok(true)
    }

    async fn create_index(&mut self, new: &IndexPlan) -> Result<(), SqlError> {
        self.check_writable("CREATE INDEX")?;
        let alone = self.transaction.is_none();
        let open = self
            .transaction
            .get_or_insert_with(|| Open::new(true, &self.numbers));
        if self.db.has_other_nodes() {
            // The table or an index with this name may have been made or dropped on another node.
            block_in_place(|| self.db.reload_catalog()).map_err(read_error)?;
        }
        open.own.renew_rights(&self.db);
        let (table, number) = open.table(&self.db, &new.table)?;
        let catalog = open.own.catalog(&self.db);
        open.check_owns(&catalog, &new.table)?;
        (catalog.path).check_own(&new.table, "create indexes on temporary tables")?;
        open.check_may_make(&catalog, new.table.schema())?;
        let is_taken = |name: &Name| catalog.has(name);
        let (name, index) = new.resolve(&table, is_taken)?;
        if is_taken(&name) {
            if !new.if_not_exists {
                return Err(table_exists(&name));
            }
            if alone {
                self.transaction = None;
            }
            return Ok(());
        }
        if !new.if_not_exists {
            open.writes.must_be_new.insert(open.writes.len());
        }
        let first = open.writes.is_empty();
        let needs = number.into_iter().collect();
        open.make(&self.db, Source::Index(name), index.encode(), needs)?;
        if open.implicit && first {
            self.commit().await?;
        }
        Ok(())
    }

    async fn alter(&mut self, alter: &AlterPlan, tag: &str) -> Result<(), SqlError> {
        let mut unchecked = None;
        let renamed = match alter {
            AlterPlan::Table { name, changes, .. } if name.is_temporary() => match &changes[..] {
                [TableChange::Rename { to }] => Some((name.beside(to), self.on_commit_of(name))),
                _ => None,
            },
            _ => None,
        };
        let change = |open: &mut Open, db: &Database| {
            let (is_changed, left) = open.alter_table(db, alter)?;
            unchecked = left;
            if is_changed && let Some((name, on_commit)) = &renamed {
                open.on_commit.insert(name.clone(), *on_commit);
            }
            Ok(is_changed)
        };
        self.change_tables(tag, change).await?;
        let Some(unchecked) = unchecked else {
            return Ok(());
        };
        // They run other statements.
        if self.catalog().place_among_new(unchecked.table).is_some() {
            Box::pin(self.check_own_rows(unchecked)).await
        } else {
            Box::pin(self.check_old_rows(unchecked)).await
        }
    }

    /// Runs a statement that changes tables. `change` returns `false` if there is nothing to do.
    async fn change_tables(
        &mut self,
        command: &str,
        mut change: impl FnMut(&mut Open, &Database) -> Result<bool, SqlError>,
    ) -> Result<(), SqlError> {
        self.check_writable(command)?;
        let alone = self.transaction.is_none();
        let started = Instant::now();
        loop {
            if self.db.has_other_nodes() {
                block_in_place(|| self.db.reload_catalog()).map_err(read_error)?;
            }
            let open = self
                .transaction
                .get_or_insert_with(|| Open::new(true, &self.numbers));
            open.own.renew_rights(&self.db);
            // A change can take several steps. All must see the same tables and rights, because the commit only notices
            // what somebody else has changed after those that the last step has seen.
            let is_held = open.own.hold_catalog(&self.db);
            let count = open.writes.len();
            let first = count == 0;
            if !change(open, &self.db)? {
                if alone {
                    self.transaction = None;
                } else if is_held && open.writes.len() == count {
                    open.own.let_go_of_catalog();
                }
                return Ok(());
            }
            // Like CREATE TABLE, because what comes next in a script often needs it.
            if !open.implicit || !first {
                return Ok(());
            }
            let settings = open.settings.clone();
            match self.commit().await {
                // Somebody else has changed a table meanwhile.
                Err(e) if can_try_again(&e, started) => {
                    self.transaction = (!alone).then(|| self.open_with(settings));
                }
                result => return result.map(|_| ()),
            }
        }
    }

    /// Finds out whether the rows of a table meet its new constraints, which its new rows do already. If not, or if that
    /// can't be found out, the constraints go away again.
    async fn check_old_rows(&mut self, mut unchecked: Unchecked) -> Result<(), SqlError> {
        // Nothing is in it. That was a condition.
        self.transaction = None;
        let started = Instant::now();
        let error = loop {
            // If this fails, so does the next step.
            if let Ok(Some(table)) = self.newest(unchecked.table) {
                unchecked = unchecked.with_indexes(&table);
            }
            let Err(error) = self.look_at_old_rows(&unchecked).await else {
                return Ok(());
            };
            // After a TRUNCATE, another table has the constraints, and maybe new rows.
            let is_gone = matches!(self.newest(unchecked.table), Ok(None));
            let catalog = self.db.catalog();
            let other = catalog.table(&unchecked.name).filter(|_| is_gone);
            match other.and_then(|table| unchecked.moved_to(table)) {
                Some(moved) if can_try_again(&error, started) => unchecked = moved,
                _ => break error,
            }
        };
        let new = unchecked.constraints.iter().filter(|(_, is_new)| *is_new);
        let new: Vec<_> = new.map(|(constraint, _)| constraint.clone()).collect();
        let settled = self.settle(unchecked.table, None, &new, false);
        match interrupt::to_the_end(settled).await {
            Ok(_) => Err(error),
            Err(_) => Err(error.hint(
                "The new constraint is still there for new rows. Drop it, or check the old ones again with \
                 VALIDATE CONSTRAINT or SET NOT NULL.",
            )),
        }
    }

    /// Does the same as [`Self::check_old_rows`] for a table that the transaction makes, which has only its own rows.
    /// After an error, the transaction can't go on anyway.
    async fn check_own_rows(&mut self, unchecked: Unchecked) -> Result<(), SqlError> {
        for (constraint, _) in &unchecked.constraints {
            let catalog = self.catalog();
            let table = catalog.table_with(unchecked.table);
            let table = table.expect("it was just altered");
            if let Some(search) = constraint.search(table, &catalog)
                && self.finds_a_row(&search).await?
            {
                return Err(constraint.broken(table));
            }
            let mut new = Table::clone(table);
            let mut change = Pending::default();
            constraint.settle(&mut new, true, &mut change);
            let new = ((&new.name).into(), new.encode());
            change.redefined.insert(table.number, new);
            let open = self.transaction.as_mut().expect("it makes the table");
            open.change_tables(&self.db, &catalog, change)?;
        }
        Ok(())
    }

    async fn look_at_old_rows(&mut self, unchecked: &Unchecked) -> Result<(), SqlError> {
        for _ in 0..MAX_CHECKS {
            let table = self.newest(unchecked.table)?.ok_or_else(tables_changed)?;
            // Whoever began before the constraint was there may still write rows that break it. Whoever comes later is
            // refused.
            block_in_place(|| self.db.ledger.wait_for_holds()).map_err(read_error)?;
            let Some(table) = self.refuse_old_deletions(table, unchecked).await? else {
                continue;
            };
            let catalog = self.db.catalog();
            let referred = unchecked.referred(&table, &catalog);
            let mut result = Ok(());
            for (constraint, _) in &unchecked.constraints {
                let is_valid = constraint.is_valid(&table).ok_or_else(tables_changed)?;
                if let (false, Constraint::Unique { .. }) = (is_valid, constraint) {
                    result = match self.fill_unique(table.number, constraint).await {
                        Ok(true) => continue,
                        Ok(false) => Err(constraint.broken(&table)),
                        Err(e) => Err(e),
                    };
                    break;
                }
                let search = constraint.search(&table, &catalog);
                if let (false, Some(search)) = (is_valid, search) {
                    result = match self.finds_a_row(&search).await {
                        Ok(false) => continue,
                        Ok(true) => Err(constraint.broken(&table)),
                        Err(e) => Err(e),
                    };
                    break;
                }
            }
            // If somebody has altered the tables meanwhile, this says nothing.
            let newest = self.newest(unchecked.table)?;
            let catalog = self.db.catalog();
            let is_same = |old: &Arc<Table>| {
                let new = catalog.table_with(old.number);
                new.is_some_and(|new| new.version == old.version)
            };
            if newest.is_none() || !is_same(&table) || !referred.iter().all(is_same) {
                continue;
            }
            result?;
            let constraints = unchecked.constraints.iter().map(|(c, _)| c.clone());
            let constraints: Vec<_> = constraints.collect();
            let version = Some(table.version);
            if self
                .settle(table.number, version, &constraints, true)
                .await?
            {
                return Ok(());
            }
        }
        Err(tables_changed())
    }

    /// Makes sure that nobody deletes a row any more without knowing all rows that refer to it by an unchecked foreign
    /// key. Returns the table as it is then, or `None` if somebody else has altered it.
    ///
    /// Everything that was held when the foreign key was made must have ended. Such a transaction can have written a
    /// row that refers to another one without telling the shard of that one. A deletion that knows the foreign key,
    /// but has searched before that row was there, would be accepted at any time after this. So the tables that are
    /// referred to are redefined once more, as they are. Then deletions have to search again.
    async fn refuse_old_deletions(
        &mut self,
        table: Arc<Table>,
        unchecked: &Unchecked,
    ) -> Result<Option<Arc<Table>>, SqlError> {
        if unchecked.referred(&table, &self.db.catalog()).is_empty() {
            return Ok(Some(table));
        }
        let change = |table: &Arc<Table>, catalog: &Catalog| {
            let mut change = Pending::default();
            for other in unchecked.referred(table, catalog) {
                let same = ((&other.name).into(), other.encode());
                change.redefined.insert(other.number, same);
            }
            change
        };
        let version = Some(table.version);
        if !self.redefine(table.number, version, change).await? {
            return Ok(None);
        }
        // Those that are still held will be seen.
        block_in_place(|| self.db.ledger.wait_for_holds()).map_err(read_error)?;
        let refers_to_itself = |r: &Reference| !r.is_valid && r.table == table.name;
        let is_redefined = unchecked.constraints.iter().any(|(constraint, _)| {
            let reference = constraint.reference(&table);
            reference.is_some_and(refers_to_itself)
        });
        let expected = table.version + TableVersion::from(is_redefined);
        let newest = self.newest(table.number)?;
        Ok(newest.filter(|newest| newest.version == expected))
    }

    /// A table as it is now.
    fn newest(&self, number: TableNumber) -> Result<Option<Arc<Table>>, SqlError> {
        if self.db.has_other_nodes() {
            block_in_place(|| self.db.reload_catalog()).map_err(read_error)?;
        }
        Ok(self.db.catalog().table_with(number).cloned())
    }

    async fn finds_a_row(&mut self, sql: &str) -> Result<bool, SqlError> {
        // Only the result says anything about the rows, and whoever alters the table may know that.
        let search = self.prepare(sql, &[])?.free();
        match self.run(&search, &[]).await? {
            Outcome::Rows { rows, .. } => Ok(!rows.is_empty()),
            _ => unreachable!("it is a SELECT"),
        }
    }

    /// Makes constraints valid, or drops them. Returns `false` if the table has another version than this one.
    async fn settle(
        &mut self,
        number: TableNumber,
        version: Option<TableVersion>,
        constraints: &[Constraint],
        is_met: bool,
    ) -> Result<bool, SqlError> {
        let change = |table: &Arc<Table>, _: &Catalog| {
            let mut new = Table::clone(table);
            let mut change = Pending::default();
            for constraint in constraints {
                constraint.settle(&mut new, is_met, &mut change);
            }
            // Nobody may go on writing the entries of a UNIQUE constraint that is gone.
            if new.encode() != table.encode() || !change.dropped.is_empty() {
                let new = ((&new.name).into(), new.encode());
                change.redefined.insert(number, new);
            }
            change
        };
        self.redefine(number, version, change).await
    }

    /// Commits a change that is worked out from a table as it is now. Returns `false` if the table has another version
    /// than this one.
    async fn redefine(
        &mut self,
        number: TableNumber,
        version: Option<TableVersion>,
        change: impl Fn(&Arc<Table>, &Catalog) -> Pending,
    ) -> Result<bool, SqlError> {
        let started = Instant::now();
        loop {
            if self.db.has_other_nodes() {
                block_in_place(|| self.db.reload_catalog()).map_err(read_error)?;
            }
            let catalog = self.db.catalog();
            let Some(table) = catalog.table_with(number) else {
                return Ok(version.is_none());
            };
            if version.is_some_and(|version| version != table.version) {
                return Ok(false);
            }
            let mut open = Open::new(true, &self.numbers);
            if !open.change_tables(&self.db, &catalog, change(table, &catalog))? {
                return Ok(true);
            }
            self.transaction = Some(open);
            match self.commit().await {
                Err(e) if can_try_again(&e, started) => {}
                result => return result.map(|_| true),
            }
        }
    }

    async fn insert(&mut self, insert: &Insert, params: &[Value]) -> Result<Outcome, SqlError> {
        self.insert_given(insert, params, Vec::new()).await
    }

    /// The same with these rows, if the statement has neither values nor a query.
    async fn insert_given(
        &mut self,
        insert: &Insert,
        params: &[Value],
        given: Vec<Vec<Value>>,
    ) -> Result<Outcome, SqlError> {
        self.check_writable_to(&insert.table, "INSERT")?;
        self.check_not_altered(&insert.table)?;
        // In a transaction, the client may do something else if a row is there already, so it has to know it now.
        let alone = self.transaction.is_none();
        let has_uniques = insert.table.uniques().next().is_some();
        // What RETURNING computes may only be about rows that are inserted, and only once.
        let returning = insert.returning.as_ref();
        let returns_random =
            returning.is_some_and(|r| r.output.iter().any(|e| e.has(Expr::is_random)));
        let skips = match &insert.on_conflict {
            OnConflict::Fail => false,
            OnConflict::Skip(_) if alone && !has_uniques && !returns_random => true,
            OnConflict::Skip(_) | OnConflict::Update { .. } => {
                self.check_readable(&insert.table)?;
                let now = self.now();
                let made = self.new_rows(insert, params, &now, given)?;
                if alone {
                    self.numbers.locks.keep_for_statement();
                }
                return self.insert_or_look(insert, params, &now, made).await;
            }
        };
        let now = self.now();
        let (rows, answers, memory) = self.new_rows(insert, params, &now, given)?;
        if skips {
            self.numbers.locks.keep_for_statement();
        }
        // Before anything is written, because an error has to mean that nothing was. It isn't known yet which rows
        // ON CONFLICT will skip. If there is an error, it may be about one of them, so then this looks first.
        let mut output = match &insert.returning {
            Some(returning) => {
                let values = rows.iter().map(|row| (&[][..], &row.values[..]));
                match returned(returning, values, params, &now, &answers) {
                    Err(_) if skips => {
                        let made = (rows, answers, memory);
                        return self.insert_or_look(insert, params, &now, made).await;
                    }
                    output => output?,
                }
            }
            None => Vec::new(),
        };
        // Without a transaction, the statement is one by itself.
        let open = self
            .transaction
            .get_or_insert_with(|| Open::new(true, &self.numbers));
        let only_inserts = !has_uniques && (alone || open.only_inserts);
        let count = rows.len();
        // The same rows, because `nextval` or `random` would give others.
        let kept = skips.then(|| rows.clone());
        let mut changed = Vec::new();
        for NewRow {
            key,
            stored,
            values,
        } in rows
        {
            if open.has_savepoints() && !skips {
                changed.push((None, values.to_vec()));
            }
            let source = Source::Row(insert.table.clone(), values);
            if open.unread.contains_key(&key) {
                return Err(row_changed(&source.describe()));
            }
            if !only_inserts {
                open.insert_row(key, stored, source)?;
                continue;
            }
            if !skips {
                open.writes.must_be_new.insert(open.writes.len());
            }
            open.writes
                .writes
                .push(Write::InsertRow { key, value: stored });
            open.sources.push(source);
        }
        if !changed.is_empty() {
            block_in_place(|| open.check_changed(&self.db, &insert.table, changed))?;
        }
        let mut skipped = HashSet::new();
        if alone {
            let receipt = match (self.commit().await, kept) {
                // The row that is missing may be one that only a skipped row refers to, and without the skipped rows it
                // may not be too much. The shards have refused all of it, so nothing was written.
                (Err(e), Some(rows)) if [code::REFERENCE, code::TOO_LARGE].contains(&&*e.code) => {
                    let made = (rows, answers, memory);
                    return self.insert_or_look(insert, params, &now, made).await;
                }
                (receipt, _) => receipt?,
            };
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

    /// `INSERT … ON CONFLICT` that first has to look which rows are there. It gets what [`Self::new_rows`] has made.
    async fn insert_or_look(
        &mut self,
        insert: &Insert,
        params: &[Value],
        now: &Value,
        (rows, answers, _memory): (Vec<NewRow>, Answers, Reserved),
    ) -> Result<Outcome, SqlError> {
        let alone = self.transaction.is_none();
        let started = Instant::now();
        let locks = self.numbers.locks.mark();
        loop {
            let open = self
                .transaction
                .get_or_insert_with(|| Open::new(true, &self.numbers));
            // This waits for the shards, and there may be many rows.
            let result = block_in_place(|| {
                let new = match &insert.on_conflict {
                    OnConflict::Skip(on) => {
                        let new = open.insert_unless_there(&self.db, &insert.table, *on, &rows)?;
                        new.into_iter().map(|row| (None, row)).collect()
                    }
                    _ => open.insert_or_update(&self.db, insert, &rows, (params, now, &answers))?,
                };
                let returning = insert.returning.as_ref();
                let output = returning.map(|r| {
                    returned(
                        r,
                        new.iter().map(|(_, row)| (&[][..], &row[..])),
                        params,
                        now,
                        &answers,
                    )
                });
                let result = (new.len(), output.transpose()?);
                if open.has_savepoints() {
                    open.check_changed(&self.db, &insert.table, new)?;
                }
                Ok::<_, SqlError>(result)
            });
            let result = match result {
                Ok(result) if alone => self.commit().await.map(|_| result),
                result => result,
            };
            match result {
                Err(e) if alone && can_try_again(&e, started) => {
                    self.transaction = None;
                    self.numbers.locks.go_back(locks);
                }
                Err(e) => return Err(e),
                Ok((count, output)) => {
                    let tag = "INSERT 0";
                    return Ok(match (&insert.returning, output) {
                        (Some(returning), Some(rows)) => Outcome::Rows {
                            tag,
                            columns: returning.columns.clone(),
                            rows,
                        },
                        _ => Outcome::Changed { tag, count },
                    });
                }
            }
        }
    }

    async fn change(&mut self, change: &Change, params: &[Value]) -> Result<Outcome, SqlError> {
        self.check_writable_to(&change.table, change.command())?;
        let number = change.table.number;
        // Another one without a look can follow, because the shards make both in their order.
        let open = self.transaction.as_ref();
        let is_unread = open.is_some_and(|open| open.unread_tables.contains(&number));
        if !(self.can_guess && is_unread) {
            self.check_all_readable(&change.rows)?;
        }
        let now = self.now();
        let alone = self.transaction.is_none();
        let started = Instant::now();
        let locks = self.numbers.locks.mark();
        if alone || self.can_guess {
            let open = self
                .transaction
                .get_or_insert_with(|| Open::new(true, &self.numbers));
            if let Some(count) = open.change_unread(change, params, &now) {
                self.has_guessed = true;
                let result = match alone {
                    true => self.commit().await.map(|_| ()),
                    false => Ok(()),
                };
                match result {
                    Err(e) if may_be_wrong_guess(&e) => self.numbers.locks.go_back(locks),
                    result => {
                        let tag = change.command();
                        return result.map(|()| Outcome::Changed { tag, count });
                    }
                }
            }
        }
        if is_unread {
            self.check_all_readable(&change.rows)?;
        }
        loop {
            // Like Postgres, a statement by itself then changes the rows that are there now.
            match self.try_change(change, params, &now, alone).await {
                Err(e) if alone && can_try_again(&e, started) => {
                    self.transaction = None;
                    self.numbers.locks.go_back(locks);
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
        let open = self
            .transaction
            .get_or_insert_with(|| Open::new(true, &self.numbers));
        let returning = change.returning.as_ref();
        let quick = change::find_quickly(&self.db, change, params, now, open.before());
        let mut guessed = Vec::new();
        let quick = quick.or_else(|| {
            // The parts of a statement with changes in its `WITH` don't know which rows the others have changed.
            if alone || open.has_savepoints() || open.parts.is_some() {
                return None;
            }
            let found = change::guess(&self.db, change, params, now, open.before())?;
            let keys = found.iter().map(|row| change.table.row_key(&row.old));
            guessed.extend(keys);
            // With `FOR UPDATE`, the transaction has seen a version that the copy may not have.
            let is_fixed = guessed.iter().any(|key| open.fixed.contains_key(key));
            (!is_fixed).then_some(Ok(found))
        });
        // With other keys, or with checks at once, it has to look at more rows.
        let sets_no_keys = (change.set.as_ref())
            .is_some_and(|targets| !targets.iter().any(|t| change.table.is_special(*t)));
        if quick.is_none() || !sets_no_keys {
            open.settle_guesses(&self.db)?;
        }
        // Other clients share this thread.
        let returns_quickly = returning.is_none_or(|r| !r.output.iter().any(Expr::can_take_long));
        let is_quick = quick.is_some() && sets_no_keys && returns_quickly && !open.has_savepoints();
        let change_them = || {
            let guessed = match quick {
                Some(_) => guessed,
                None => Vec::new(),
            };
            let (mut found, answers, _memory) = match quick {
                Some(found) => (found?, Answers::default(), None),
                None => change::find(&self.db, change, params, now, open.before())?,
            };
            open.note_looks();
            open.pin_kept();
            if change.is_merge {
                let mut seen = HashSet::new();
                let mut keys = found.iter().map(|row| change.table.row_key(&row.old));
                if keys.any(|key| open.has_changed_since(&key) || !seen.insert(key)) {
                    let message = "MERGE command cannot affect row a second time";
                    return Err(SqlError::new(code::CARDINALITY, message).hint(
                        "Ensure that not more than one source row matches any one target row.",
                    ));
                }
            }
            // As in Postgres, a statement changes a row only once.
            if open.own.len() > 0 {
                found.retain(|row| !open.has_changed_since(&change.table.row_key(&row.old)));
            }
            let count = found.len();
            let output = returning.map(|returning| {
                let rows = found.iter().map(|row| {
                    let own = row.new.as_ref().unwrap_or(&row.old);
                    (row.others.as_slice(), own.as_slice())
                });
                returned(returning, rows, params, now, &answers)
            });
            let output = output.transpose()?;
            // If the client sees the new rows, they have to be exactly these.
            let step = match returning {
                Some(_) => None,
                None => Step::new(change, params, now, &answers),
            };
            if alone && open.needs_no_notes(&self.db, change) {
                open.change_only(&change.table, found, step);
                return Ok((count, output));
            }
            let changed: Vec<_> = match open.has_savepoints() {
                true => found
                    .iter()
                    .filter_map(|row| Some((Some(row.old.clone()), row.new.clone()?)))
                    .collect(),
                false => Vec::new(),
            };
            open.change_rows(&self.db, &change.table, found, vec![step])?;
            open.check_changed(&self.db, &change.table, changed)?;
            open.note_guesses(guessed);
            Ok::<_, SqlError>((count, output))
        };
        let (count, output) = match is_quick {
            true => change_them(),
            // This waits for the shards, and there may be many rows.
            false => block_in_place(change_them),
        }?;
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

    /// Everybody can know now what the transaction has said.
    fn publish(&self) {
        let events = self.numbers.events.take();
        let owner = self.numbers.locks.owner();
        self.db.channels.publish(owner, &self.client, events);
    }

    /// Ends the transaction and makes its writes.
    async fn commit(&mut self) -> Result<CommitReceipt, SqlError> {
        let Some(on_commit) = self.on_commit_afterwards() else {
            return self.commit_writes().await;
        };
        if let Err(e) = self.check_can_empty(&on_commit) {
            self.transaction = None;
            return Err(e);
        }
        let (emptied, dropped) = self.tables_to_clear(&on_commit);
        let receipt = self.commit_writes().await?;
        self.temporary.on_commit = on_commit;
        // The commit counts, whatever happens now.
        let clear = self.clear_tables(emptied, dropped);
        let result = interrupt::to_the_end(clear).await;
        // If a shard is away, the next commit does it.
        self.temporary.not_emptied = result.is_err();
        Ok(receipt)
    }

    async fn commit_writes(&mut self) -> Result<CommitReceipt, SqlError> {
        let nothing = CommitReceipt {
            posted_at: Time::ZERO,
            duplicates: Vec::new(),
        };
        let Some(mut open) = self.transaction.take() else {
            return Ok(nothing);
        };
        let settings = open.settings.take().map(|here| here.afterwards);
        let settings = settings.unwrap_or_else(|| self.settings.clone());
        open.release(0);
        // The shards would refuse it too, but until then nothing here could rely on what a table is like.
        if let Some(name) = open.table_with_two_versions() {
            // As below for a table that is outdated.
            return Err(match open.implicit {
                true => SqlError::no_table(name),
                false => tables_changed(),
            });
        }
        if open.deferred.has_deleted() {
            // They look at the rows that refer to the deleted ones.
            open.settle_guesses(&self.db)?;
            block_in_place(|| open.check_deferred(&self.db))?;
        }
        open.keep_fixed_rows()?;
        open.finish_new_tables(&self.db);
        open.keep_unique_values(&self.db)?;
        open.need_referred_rows(&self.db)?;
        open.name_versions();
        open.keep_numbers(&self.db);
        let relied_on = open.number_new_tables(&self.db, &settings);
        let cursors = std::mem::take(&mut open.cursors);
        if open.writes.is_empty() {
            self.settings = settings;
            self.cursors.hold(cursors);
            return Ok(nothing);
        }
        let Open {
            implicit,
            writes,
            sources,
            expects_free,
            used_sequences,
            mut own,
            ..
        } = open;
        let mut writes = writes.into_transaction();
        let sources = sources.into_inner();
        let mut expects_free = expects_free.into_inner();
        if !expects_free.is_empty() {
            // Not what was only free because the transaction itself has deleted it.
            let new = writes.writes.iter().filter_map(unique::needed_free);
            let new: HashSet<_> = new.collect();
            expects_free.retain(|key, _| new.contains(key));
        }
        // They come last, so that each of the others still has its place among the sources.
        let looks = own.writes_of_looks();
        writes.writes.extend(looks.iter().cloned());
        let is_change =
            |write: &Write| matches!(write, Write::ChangeRow { .. } | Write::Update { .. });
        let has_changes = writes.writes.iter().any(is_change);
        let must_be_new = writes.must_be_new.clone();
        // Then a row can be refused because its table has got another number.
        let has_number = |write: &Write| {
            matches!(
                write,
                Write::CreateTable {
                    number: Some(_),
                    ..
                }
            )
        };
        let has_numbers = writes.writes.iter().any(has_number);
        let mut again = (has_numbers && !own.has_shown_new())
            .then(|| NewNumbers::of(&writes, &sources, &settings))
            .flatten();
        let started = Instant::now();
        let mut moved = 0;
        // From here on, nobody could say whether it was made.
        interrupt::check()?;
        let result = loop {
            let kept = again.as_ref().map(|_| writes.clone());
            let result = self.db.ledger.commit(writes, self.is_alone()).await;
            let is_moved = |e: &Error| match e {
                Error::Rejected(Reject::TablesChanged(_)) => true,
                Error::Rejected(Reject::AlreadyExists(index)) => relied_on.contains(index),
                _ => false,
            };
            // Somebody else has made a table meanwhile, and nothing but the numbers of the new ones depends on that.
            let (Some(numbers), Some(mut kept)) = (&mut again, kept) else {
                break result;
            };
            if !result.as_ref().is_err_and(is_moved) || started.elapsed() >= MAX_RETRY {
                break result;
            }
            let _ = block_in_place(|| self.db.reload_catalog());
            match numbers.move_to(self.db.catalog().next_number(), &mut kept) {
                Some(by) => moved += by,
                None => break result,
            }
            for sequence in &used_sequences {
                let is_it = |source: &Source| matches!(source, Source::Numbers(name) if *name == sequence.name);
                let place = sources.iter().position(is_it);
                if let (Some(place), Some((key, value))) =
                    (place, self.numbers.new_row(sequence, moved))
                {
                    kept.writes[place] = Write::InsertRow { key, value };
                }
            }
            writes = kept;
        };
        let result = result.map_err(|e| match &e {
            // Somebody else has made a table with that number, or with the name that IF NOT EXISTS was about.
            Error::Rejected(Reject::AlreadyExists(index)) if relied_on.contains(index) => {
                tables_changed()
            }
            Error::Rejected(Reject::AlreadyExists(index)) => match &sources[*index] {
                // ON CONFLICT DO UPDATE has not found it.
                row @ Source::Row(..) if !must_be_new.contains(*index) => {
                    row_changed(&row.describe())
                }
                row @ Source::Row(..) => row_exists(&row.describe()),
                Source::Table(name)
                | Source::Index(name)
                | Source::Sequence(name)
                | Source::View(name) => table_exists(name),
                // Two clients have given the built-in user a password.
                Source::User(name) if name == USER => tables_changed(),
                Source::Common => tables_changed(),
                Source::User(name) => user::user_exists(name),
                Source::Type(name) => type_exists(name),
                Source::Schema(name) => schemas::schema_exists(name),
                Source::Numbers(_) => tables_changed(),
                Source::Unique {
                    values,
                    was_free: true,
                    ..
                } => row_changed(values),
                Source::Unique { name, values, .. } => not_unique(name, values),
                Source::Referred { .. } | Source::Tables => unreachable!("it isn't new"),
            },
            Error::Rejected(Reject::Missing(index)) => match &sources[*index] {
                Source::Referred { row, by } => row_missing(row, by),
                other => unreachable!("{} isn't needed", other.describe()),
            },
            Error::Rejected(Reject::Referenced(index)) => {
                // The node may not know a new table yet. The next try will.
                let _ = block_in_place(|| self.db.refresh_catalog());
                row_changed(&sources[*index].describe())
            }
            Error::Rejected(Reject::Outdated(_) | Reject::TablesChanged(_)) => {
                // If this fails, the next statement will notice.
                let _ = block_in_place(|| self.db.reload_catalog());
                match &e {
                    // Without BEGIN, the statement can look again whether there is one.
                    Error::Rejected(Reject::Outdated(index))
                        if implicit
                            && !has_numbers
                            && !matches!(sources[*index], Source::Tables) =>
                    {
                        SqlError::no_table(&sources[*index].table_name())
                    }
                    _ => tables_changed(),
                }
            }
            Error::Rejected(Reject::ReadChanged(_)) => read_changed(),
            Error::Rejected(Reject::RowChanged(index)) => row_changed(&sources[*index].describe()),
            // An UPDATE such as `n = n + 1` would do its work twice.
            Error::Unavailable { .. } if has_changes => ledger_error(e).hint(
                "All of the transaction was made, or nothing. When the shard is back, look which \
                 before you run it again.",
            ),
            Error::Unavailable { .. } => ledger_error(e)
                .hint("When the shard is back, send the same rows with the same keys again."),
            _ => ledger_error(e),
        });
        // Somebody else can have inserted the same row, and then it is a matter of luck which of its values the
        // shards complain about.
        let result = result.map_err(|e| match e.code == code::UNIQUE {
            true => block_in_place(|| unique::find_taken(&self.db, expects_free)).unwrap_or(e),
            false => e,
        });
        let result = match result {
            Err(e) if e.code == code::UNIQUE => Err(self.unless_read_changed(e, looks).await),
            result => result,
        };
        let is_change = |source: &Source| {
            !matches!(
                source,
                Source::Row(..)
                    | Source::Numbers(_)
                    | Source::Unique { .. }
                    | Source::Referred { .. }
            )
        };
        if result.is_ok() {
            self.settings = settings;
            self.cursors.hold(cursors);
            self.numbers.keep_new(&used_sequences, moved);
        }
        if result.is_ok() && sources.len() >= MIN_LEFT && !sources.iter().any(is_change) {
            // The client needn't wait until all of them are freed. If there is no thread for that, it happens here.
            // These keep the database open, so whoever closes it must not have to wait for that thread.
            drop((own.numbers.take(), own.as_of.take()));
            let _ = std::thread::Builder::new().spawn(move || drop((sources, own)));
        } else if result.is_ok() && sources.iter().any(is_change) {
            // If this fails, the shard has stopped. The commit still counts, and the next
            // statement will notice. But it wouldn't if this one had only run out of time.
            let _ =
                interrupt::to_the_end(async { block_in_place(|| self.db.reload_catalog()) }).await;
            for source in sources {
                let Source::Index(name) = source else {
                    continue;
                };
                if let Some((table, index)) = self.db.catalog().index(&name) {
                    self.db.build_index(table, index);
                }
            }
        }
        result
    }
}

/// Computes RETURNING for these rows.
fn returned<'a>(
    returning: &Returning,
    rows: impl Iterator<Item = (&'a [Value], &'a [Value])>,
    params: &[Value],
    now: &Value,
    answers: &Answers,
) -> Result<Vec<Vec<Value>>, SqlError> {
    let mut exprs = returning.output.clone();
    for e in &mut exprs {
        e.fill(params, now);
        e.answer(answers);
    }
    let rows = rows.map(|(others, values)| {
        let value = |i: usize| match i.checked_sub(others.len()) {
            Some(i) => values[i].clone(),
            None => others[i].clone(),
        };
        let row = exprs.iter().map(|e| e.eval(&value));
        row.collect()
    });
    rows.collect()
}

/// A change of a row that a shard can make again.
struct NewChange<'a> {
    /// The stored form of what comes out as far as is known now, or `None` if the row is deleted.
    value: &'a Option<Arc<[u8]>>,
    step: &'a Step,
    number: StepNumber,
    /// How much work it is for the shard.
    work: usize,
    /// What to insert if there is no row.
    otherwise: Option<Arc<[u8]>>,
}

impl NewChange<'_> {
    /// The stored form of a row after the step, if it can be made and leaves a row.
    fn after(&self, row: &[u8]) -> Option<Arc<[u8]>> {
        let row = load_row(row)?;
        let new = self.step.apply(&row, None).ok()???;
        Some(encode_row(&new))
    }
}

impl Open {
    /// Makes the commit depend on a row being the same then. `hidden` has its primary key and the posting
    /// time, or null if the transaction has written the row.
    fn fix(&mut self, table: &Arc<Table>, mut hidden: Vec<Value>) -> Result<(), SqlError> {
        let Some(Value::Int(version)) = hidden.pop() else {
            return Ok(());
        };
        let version = Time::new(version as u64);
        let values = table.with_key(&hidden);
        let key = table.row_key(&values);
        let source = Source::Row(table.clone(), values.into());
        let row = FixedRow { version, source };
        match self.fixed.get(&key) {
            Some(known) if known.version != version => {
                return Err(row_changed(&known.source.describe()));
            }
            Some(_) => {}
            None => self.fixed.insert(key, row),
        }
        if self.fixed.len() > MAX_CHANGED {
            return Err(ledger_error(Reject::TransactionTooLarge.into()));
        }
        Ok(())
    }

    /// Adds what the commit has to check because of [`Self::fix`].
    fn keep_fixed_rows(&mut self) -> Result<(), SqlError> {
        for (key, FixedRow { version, source }) in std::mem::take(self.fixed.for_good()) {
            let Some(own) = self.own.get(&key) else {
                self.writes.writes.push(Write::Unchanged { key, version });
                self.sources.push(source);
                continue;
            };
            // The transaction can have changed another version than the one that it has seen first.
            match &self.writes.writes[own.write] {
                Write::ChangeRow { expected, .. } if *expected == Some(version) => {}
                _ => return Err(row_changed(&source.describe())),
            }
        }
        Ok(())
    }

    /// Adds the writes that drop these. Returns `false` if there is nothing to drop.
    fn drop_tables(
        &mut self,
        db: &Database,
        drop: &DropPlan,
        must_own: bool,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let mut tables = BTreeMap::new();
        let mut numbers = BTreeSet::new();
        let mut renewed = BTreeMap::new();
        for name in &drop.names {
            let (table, index) = (catalog.table(name), catalog.index(name));
            let view = catalog.view(name);
            let (what, found) = match drop.kind {
                DropKind::Table => ("table", table.is_some()),
                DropKind::Index => ("index", index.is_some()),
                DropKind::View => ("view", view.is_some()),
                DropKind::Sequence => ("sequence", catalog.has_sequence(name)),
            };
            if !found && catalog.has(name) {
                let message = format!("\"{name}\" is not {}", article(what));
                return Err(SqlError::new(code::WRONG_OBJECT, message));
            }
            if !found {
                if drop.if_exists {
                    continue;
                }
                if catalog.schema(name.schema()).is_err() && !name.schema().is_empty() {
                    return Err(catalog.no_table(name));
                }
                let code = match drop.kind {
                    DropKind::Table | DropKind::View | DropKind::Sequence => code::NO_TABLE,
                    DropKind::Index => code::NO_SETTING,
                };
                let message = format!("{what} \"{name}\" does not exist");
                return Err(SqlError::new(code, message));
            }
            if must_own {
                self.check_owns(&catalog, name)?;
            }
            match (drop.kind, table, index) {
                (DropKind::Table, Some(table), _) => {
                    numbers.insert(table.number);
                    numbers.extend(table.indexes.iter().map(|index| index.number));
                    numbers.extend(table.sequences.iter().map(|sequence| sequence.number));
                    tables.insert(name, table);
                }
                (DropKind::Sequence, ..) => {
                    let sequence = catalog.sequence_named(name).expect("it was found");
                    drop_from_column(&catalog, sequence, drop.cascade, &mut renewed)?;
                    numbers.insert(sequence.number);
                }
                (DropKind::View, ..) => {
                    let view = view.expect("it was found");
                    numbers.insert(view.number);
                }
                (_, _, Some((table, index)))
                    if index.unique.is_none() && !table.computed().any(|(i, _)| index.needs(i)) =>
                {
                    numbers.insert(index.number);
                    if table.about.has(name.plain()) {
                        let new = || Table::clone(table);
                        renewed.entry(table.number).or_insert_with(new);
                    }
                }
                (_, _, Some((table, index))) if !index.is_constraint() => {
                    numbers.insert(index.number);
                    // Others would still write its entries otherwise.
                    let new = || Table::clone(table);
                    renewed.entry(table.number).or_insert_with(new);
                }
                (_, _, Some((table, _))) => {
                    let message = format!(
                        "cannot drop index {name} because constraint {name} on table {} requires it",
                        table.name
                    );
                    return Err(SqlError::new(code::NEEDED, message));
                }
                _ => unreachable!("one of them was found"),
            }
        }
        let mut change = Pending::default();
        for mut table in renewed.into_values() {
            let is_of_it = |name: &&Name| {
                (catalog.index(name)).is_some_and(|(of, _)| of.number == table.number)
            };
            for name in drop.names.iter().filter(is_of_it) {
                Arc::make_mut(&mut table.about).forget(name.plain());
            }
            let left = table
                .indexes
                .iter()
                .filter(|i| !numbers.contains(&i.number));
            let used = left.flat_map(|i| i.columns.iter().copied().chain(i.only));
            let used: Vec<usize> = used.collect();
            table.keep_computed(|index| used.contains(&index));
            let new = ((&table.name).into(), table.encode());
            change.redefined.insert(table.number, new);
        }
        let names: Vec<_> = drop.names.iter().collect();
        let is_view = drop.kind == DropKind::View;
        let views = views_to_drop(&catalog, &names, is_view, drop.cascade)?;
        numbers.extend(views.iter().map(|view| view.number));
        for name in tables.keys() {
            for (other, reference) in catalog.referrers(name) {
                if tables.contains_key(&other.name) {
                    continue;
                }
                if !drop.cascade {
                    let message = format!(
                        "cannot drop table {} because other objects depend on it",
                        name.full()
                    );
                    return Err(SqlError::new(code::NEEDED, message).hint(format!(
                        "Constraint {} on table {} depends on it.",
                        reference.name,
                        other.name.full()
                    )));
                }
                // The other table only loses the constraint.
                let mut other = Table::clone(other);
                let is_left = |r: &Reference| !tables.contains_key(&r.table);
                other.keep_references(is_left);
                let new = ((&other.name).into(), other.encode());
                change.redefined.insert(other.number, new);
            }
        }
        change.dropped = numbers;
        if drop.cascade {
            drop_lost_references(&catalog, &mut change, None)?;
        }
        self.change_tables(db, &catalog, change)
    }

    /// Adds the writes that alter a table. Returns `false` if nothing changes.
    ///
    /// It can also return constraints that the old rows have to be checked for after the commit.
    fn alter_table(
        &mut self,
        db: &Database,
        alter: &AlterPlan,
    ) -> Result<(bool, Option<Unchecked>), SqlError> {
        let catalog = self.own.catalog(db);
        match alter {
            AlterPlan::Table {
                name,
                only,
                changes,
                ..
            } => {
                let exists = match only {
                    Some(Only::Type) => catalog.types.get(name).is_some(),
                    _ => catalog.has(name),
                };
                if let [TableChange::SetOwner(to)] = &changes[..]
                    && exists
                {
                    return Ok((self.change_owner(db, name, *only, to)?, None));
                }
                if let [TableChange::SetSchema(schema)] = &changes[..]
                    && (exists || catalog.is_key(name))
                {
                    return Ok((self.move_to_schema(db, name, *only, schema)?, None));
                }
                self.check_owns(&catalog, name)?;
                // Postgres allows a new name, but then ON COMMIT of the other client wouldn't find the table.
                if exists {
                    (catalog.path).check_own(name, "alter temporary tables")?;
                }
                let makes = |c: &TableChange| {
                    matches!(c, TableChange::Rename { .. } | TableChange::AddIndex(_))
                };
                if exists && changes.iter().any(makes) {
                    self.check_may_make(&catalog, name.schema())?;
                }
                for change in changes {
                    for (other, columns) in change.referred(&catalog, name)? {
                        self.check_may_refer(&catalog, &other, &columns)?;
                    }
                }
            }
            AlterPlan::RenameIndex { name, .. } => self.check_owns(&catalog, name)?,
        }
        self.make_changes(db, &catalog, alter)
    }

    /// The same as [`Self::alter_table`], whoever owns the table.
    fn make_changes(
        &mut self,
        db: &Database,
        catalog: &Arc<Catalog>,
        alter: &AlterPlan,
    ) -> Result<(bool, Option<Unchecked>), SqlError> {
        let now = self.started_at.clone();
        let know = |function| select::know(db, Some(&self.own), function);
        let drops = alter.drops();
        let cascades = drops.iter().any(|(_, cascade)| *cascade);
        if cascades && !drops.iter().all(|(_, cascade)| *cascade) {
            check_drops(catalog, &drops, &now, &know)?;
        }
        let Some(Altered {
            mut change,
            mut indexes,
            sequences,
            mut unchecked,
        }) = alter.resolve(catalog, &now, &know)?
        else {
            return Ok((false, None));
        };
        let unchecked_table = unchecked.table;
        let is_new = catalog.place_among_new(unchecked.table).is_some();
        if is_new {
            // Only the transaction has rows, so the UNIQUE constraints can have all of their entries at once.
            for (_, index) in &mut indexes {
                index.is_filled = true;
            }
            let is_unique =
                |constraint: &Constraint| matches!(constraint, Constraint::Unique { .. });
            unchecked.constraints.retain(|(c, _)| !is_unique(c));
            // Nobody else can have used an old version of the table. The commit looks whether those that it refers to
            // are still the same.
            change.redefined.retain(|number, (name, definition)| {
                let old = catalog.table_with(*number);
                let is_same =
                    |old: &Arc<Table>| old.name.key() == &**name && old.encode() == *definition;
                *number == unchecked.table || !old.is_some_and(is_same)
            });
        }
        if cascades {
            let lost = views_without_columns(catalog, &change)?;
            change.dropped.extend(lost);
            let given = alter.given_defaults();
            drop_lost_references(catalog, &mut change, Some((unchecked.table, &given)))?;
        }
        let is_first = self.implicit && self.writes.is_empty();
        let unchecked = (!unchecked.constraints.is_empty()).then_some(unchecked);
        if unchecked.is_some() && !is_first && !is_new {
            let what = "checking old rows for a constraint in a transaction";
            return Err(SqlError::unsupported(what).hint(
                "Run it without BEGIN. Or add the constraint with NOT VALID here, and use VALIDATE CONSTRAINT after \
                 the COMMIT.",
            ));
        }
        let is_changed = self.change_tables(db, catalog, change)?;
        if let Some(table) = self.own.catalog(db).table_with(unchecked_table) {
            check_types_last(table)?;
            let of_before = catalog.table_with(unchecked_table);
            let before = of_before.map_or(0, |table| table.columns.len());
            // The hidden columns of indexes can be older, and then have nulls for the rows that no other index needs.
            for index in (before..table.columns.len()).filter(|i| !table.columns[*i].is_dropped()) {
                self.check_generated(db, table, index, None)?;
            }
            for (_, index) in &indexes {
                if let Some(only) = index.only {
                    self.check_generated(db, table, only, None)?;
                }
                for column in &index.columns {
                    if table.columns[*column].is_dropped() {
                        self.check_generated(db, table, *column, index.only)?;
                    }
                }
            }
        }
        for (name, index) in indexes {
            self.writes.must_be_new.insert(self.writes.len());
            // The change of the table fails too if it isn't the same any more.
            let source = Source::Index(name.clone());
            self.make(db, source, index.encode(), Vec::new())?;
            if is_new {
                self.enter_own_rows(db, &name)?;
            }
        }
        for (name, sequence) in sequences {
            self.writes.must_be_new.insert(self.writes.len());
            let owner = catalog.table_with(unchecked_table);
            let owner = owner.map_or(Role::FIRST, |table| table.about.access.owner);
            let sequence = NewSequence {
                about: About::of(catalog.first_access(owner, name.schema(), Kind::Sequence)).into(),
                ..sequence
            };
            let source = Source::Sequence(name);
            self.make(db, source, sequence.encode(), Vec::new())?;
        }
        Ok((is_changed, unchecked))
    }

    /// Fails if a column that is worked out has no value for one of the rows that are there, or that are in an index with this
    /// condition.
    fn check_generated(
        &self,
        db: &Database,
        table: &Arc<Table>,
        column: usize,
        only: Option<usize>,
    ) -> Result<(), SqlError> {
        let Some(search) = table.without_value(column, only) else {
            return Ok(());
        };
        let found = select::run_with_answers(db, &search, &[], &self.started_at, None, &self.own)?;
        if found.rows.is_empty() {
            return Ok(());
        }
        let name = match table.columns[column].is_dropped() {
            true => "of the index".into(),
            false => format!("of the new column \"{}\"", table.columns[column].name),
        };
        let message = format!("a value {name} is too large for its type");
        Err(SqlError::new(code::OUT_OF_RANGE, message))
    }

    /// Whether it can still read a table.
    fn check_readable(&self, table: &Table) -> Result<(), SqlError> {
        self.check_not_altered(table)?;
        if !self.unread_tables.contains(&table.number) {
            return Ok(());
        }
        // Whoever gets this runs the statements again, one by one.
        let what = format!("reading \"{}\" after writing to it", table.name);
        Err(SqlError::unsupported(format!(
            "{what} in the same transaction"
        )))
    }

    /// See [`Session::check_not_altered`].
    fn check_not_altered(&self, table: &Table) -> Result<(), SqlError> {
        if !self.own.has_altered(table) {
            return Ok(());
        }
        let what = format!("using \"{}\" in the transaction that alters it", table.name);
        Err(SqlError::unsupported(what).hint("Use it after the COMMIT."))
    }

    /// Adds to what the transaction changes about tables. Returns `false` if this is nothing.
    ///
    /// `before` must be the catalog that it was worked out with. There may already be a newer one, and the commit has to
    /// fail then.
    fn change_tables(
        &mut self,
        db: &Database,
        before: &Catalog,
        mut new: Pending,
    ) -> Result<bool, SqlError> {
        if new.dropped.is_empty() && new.redefined.is_empty() {
            return Ok(false);
        }
        if db.has_other_nodes() {
            renew_tables_of_views(before, &mut new);
        }
        // The shards refuse rows for a definition that isn't there any more, whatever comes first in the transaction.
        for source in self
            .sources
            .iter()
            .chain(self.fixed.values().map(|f| &f.source))
        {
            if let Source::Row(table, _) = source
                && !table.is_new
                && new.redefined.contains_key(&table.number)
            {
                let what = format!("altering \"{}\" after using its rows", table.name);
                return Err(
                    SqlError::unsupported(format!("{what} in the same transaction"))
                        .hint("Alter it before that, in a transaction of its own."),
                );
            }
        }
        let catalog = before.after(&new, next_view()).map_err(ledger_error)?;
        check_views(before, &catalog, &new)?;
        check_targets(&catalog)?;
        check_defaults(before, &catalog)?;
        let mut pending = self.own.pending();
        let is_old = |number: &TableNumber| before.place_among_new(*number).is_none();
        let changes_old = new.dropped.iter().chain(new.redefined.keys()).any(is_old);
        for (number, (name, definition)) in new.redefined {
            match before.place_among_new(number) {
                Some(place) => self.make_differently(place, name, definition, &catalog, &pending),
                None => {
                    pending.redefined.insert(number, (name, definition));
                }
            }
        }
        for number in new.dropped {
            if let Some(place) = before.place_among_new(number) {
                // No table can have such a name.
                let name = format!("\0{number}").into();
                self.make_differently(place, name, [].into(), &catalog, &pending);
            }
            pending.dropped.insert(number);
        }
        let dropped = &pending.dropped;
        pending
            .redefined
            .retain(|number, _| !dropped.contains(number));

        if !changes_old {
            self.own.change_tables(pending, Arc::new(catalog));
            return Ok(true);
        }
        let changes = before.changes;
        let writes = db.ledger.shard_count().shards().map(|shard| {
            let redefined = pending.redefined.iter().map(|(number, new)| {
                // Only this shard has the list of tables.
                let (name, definition) = match shard == TABLES_SHARD {
                    true => new.clone(),
                    false => ("".into(), [].into()),
                };
                Redefined {
                    number: *number,
                    name,
                    definition,
                }
            });
            Write::ChangeTables {
                shard,
                dropped: pending.dropped.iter().copied().filter(is_old).collect(),
                redefined: redefined.collect(),
                changes,
            }
        });
        let mut writes = writes.collect::<Vec<_>>().into_iter();
        for index in 0..self.writes.len() {
            if matches!(self.writes.writes[index], Write::ChangeTables { .. }) {
                let write = writes.next().expect("there is one for each shard");
                self.writes.writes.set(index, write);
            }
        }
        for write in writes {
            self.writes.writes.push(write);
            self.sources.push(Source::Tables);
        }
        self.own.change_tables(pending, Arc::new(catalog));
        Ok(true)
    }

    /// A table that a new one refers to, with its number and version, unless it is new as well.
    fn table(
        &mut self,
        db: &Database,
        name: &Name,
    ) -> Result<(Arc<Table>, Option<KnownTable>), SqlError> {
        // The caller has loaded the newest catalog.
        let catalog = self.own.catalog(db);
        if catalog.table(name).is_none() && !catalog.has(name) {
            return Err(catalog.no_table(name));
        }
        let table = catalog.table_named(name)?;
        if let Some(place) = catalog.place_among_new(table.number) {
            // With IF NOT EXISTS, it could turn out at the commit that somebody else has made another one with this name,
            // whose key may be a different one.
            let write = self.write_that_makes(place);
            self.writes.must_be_new.insert(write);
            return Ok((table, None));
        }
        // If the transaction changes it, the commit fails anyway if somebody else has changed any table.
        let known = (table.number, table.version);
        let is_altered = self.own.has_altered(&table);
        Ok((table, (!is_altered).then_some(known)))
    }

    /// A table that somebody else has altered after the transaction has used it, and that it has then used again. Some
    /// of its rows were then written without a look at new constraints, or for constraints that are gone.
    fn table_with_two_versions(&self) -> Option<&Name> {
        if let Some(table) = &self.mixed {
            return Some(&table.name);
        }
        // The commit writes something for a locked row only if the transaction hasn't done so.
        let locked = self
            .fixed
            .iter()
            .filter(|(key, _)| self.own.get(key).is_none());
        let locked = locked.map(|(_, row)| &row.source);
        let mut versions = HashMap::new();
        let mut last = None;
        self.sources
            .iter()
            .chain(locked)
            .find_map(|source| match source {
                // Nobody else can alter a new one, and somebody else's table can have its number.
                // Most rows are of the same table as the one before.
                Source::Row(table, _) if last.is_some_and(|last| Arc::ptr_eq(last, table)) => None,
                Source::Row(table, _) if !table.is_new => {
                    last = Some(table);
                    let first = *versions.entry(table.number).or_insert(table.version);
                    (first != table.version).then_some(&table.name)
                }
                _ => None,
            })
    }

    /// Tells the shards which definitions its rows are for.
    fn name_versions(&mut self) {
        let mut last = None;
        for (write, source) in self.writes.writes.iter().zip(self.sources.iter()) {
            let version = match source {
                Source::Row(table, _) => table.version,
                Source::Unique { version, .. } => *version,
                _ => continue,
            };
            let Key::Row(key) = write.key() else { continue };
            // Most rows are for the same table as the one before.
            if last.replace((key.table, version)) == Some((key.table, version)) {
                continue;
            }
            // If the transaction has used two, one of them is outdated.
            let known = self.writes.versions.entry(key.table).or_insert(version);
            *known = version.min(*known);
        }
    }

    /// Makes the commit depend on the rows that new values of foreign keys refer to.
    fn need_referred_rows(&mut self, db: &Database) -> Result<(), SqlError> {
        let catalog = self.own.catalog(db);
        // The values that a `UNIQUE` constraint doesn't have any more.
        let writes = self.writes.writes.iter().zip(self.sources.iter());
        let freed = writes.filter_map(|(write, source)| match (source, write) {
            (Source::Unique { .. }, Write::Update { key, steps, .. }) => {
                let is_deletion = |number| self.writes.steps[number].is_deletion();
                steps.iter().any(is_deletion).then_some(key)
            }
            _ => None,
        });
        let freed: HashSet<_> = freed.collect();
        let mut needed = BTreeMap::new();
        for (write, source) in self.writes.writes.iter().zip(self.sources.iter()) {
            let (Source::Row(table, _), Some(row)) = (source, new_row(write)) else {
                continue;
            };
            if table.references.is_empty() || self.own.has_dropped(table) {
                continue;
            }
            let values = table.decode_row(row).expect("it was just encoded");
            for reference in &table.references {
                let other = catalog.table(&reference.table);
                // Then this table is gone as well.
                let other = other.ok_or_else(|| SqlError::no_table(&reference.table))?;
                let other = reference.target(other).ok_or_else(tables_changed)?;
                let Some(key) = Table::referred(reference, other, &values) else {
                    continue;
                };
                if needed.contains_key(&key) {
                    continue;
                }
                let mut row = vec![Value::Null; other.columns.len()];
                for (index, column) in other.key.iter().zip(&reference.columns) {
                    row[*index] = values[*column].clone();
                }
                let row = insert::describe_key(other, &row);
                let by = (table.clone(), reference.name.clone());
                let is_deleted = |key| self.own.get(key).is_some_and(|own| own.value.is_none());
                if is_deleted(&key) || freed.contains(&key) {
                    return Err(row_missing(&row, &by));
                }
                needed.insert(key, Source::Referred { row, by });
            }
        }
        for (key, source) in needed {
            self.writes.writes.push(Write::Exists { key });
            self.sources.push(source);
        }
        Ok(())
    }

    /// Whether nothing has this key any more, after the transaction has changed what had it. `target` is as in
    /// [`Reference::target`].
    fn is_gone(&self, target: &Target, key: &RowKey) -> bool {
        match target.to {
            None => self.own.get(key).is_some_and(|own| own.value.is_none()),
            Some(_) => self.holders.len_of(key) == 0,
        }
    }

    /// Makes sure that nothing refers to rows that a statement has deleted or moved. Each comes with the
    /// values of its key. If a foreign key waits, they are noted for later.
    fn check_deleted(
        &mut self,
        db: &Database,
        target: &Target,
        mut deleted: Vec<(RowKey, Vec<Value>)>,
        events: Events,
    ) -> Result<(), SqlError> {
        // Another row can have moved there.
        deleted.retain(|(key, _)| self.is_gone(target, key));
        if deleted.is_empty() {
            return Ok(());
        }
        let Target { of, table, to } = target;
        let is_about = |(_, reference): &(&Arc<Table>, &Reference)| reference.to == *to;
        let own_catalog = self.own.catalog(db);
        let keys = deleted.iter().map(|(_, values)| values.clone());
        let keys: Vec<_> = keys.collect();
        let mut has_waiting = false;
        for (referrer, reference) in own_catalog.referrers(&table.name).filter(is_about) {
            if self.deferred.waits(referrer, reference) {
                has_waiting = true;
                continue;
            }
            // The committed tables, which are looked at below, don't have a foreign key that the transaction has added.
            if referrer.is_new || (of.is_new && self.own.has_altered(referrer)) {
                let columns = (referrer, &*reference.columns);
                if let Some(key) = select::find_referrer(db, columns, (table, &keys), &self.own)? {
                    let names = (&referrer.name, &*reference.name);
                    return Err(still_referred(table, key, names));
                }
            }
        }
        if of.is_new {
            if has_waiting {
                self.deferred.note_deleted(table.number, deleted, events);
            }
            // Nobody else can refer to it.
            self.writes.unreferenced.insert(table.number, Time::MAX);
            return Ok(());
        }
        let mut catalog = db.catalog();
        let mut until = catalog.as_of;
        if catalog.referrers(&table.name).any(|r| is_about(&r)) {
            // Whatever is made later refers to rows after this time, and the shard notices.
            (until, catalog) = db.time_and_catalog().map_err(read_error)?;
            let nothing = OwnRows::default();
            for (referrer, reference) in catalog.referrers(&table.name).filter(is_about) {
                if self.deferred.waits(referrer, reference) {
                    has_waiting = true;
                    continue;
                }
                let Some((name, constraint)) = self.own.still_refers(referrer, reference) else {
                    continue;
                };
                // If it has the number of a new table, rows with that number aren't about it.
                let own = match own_catalog.place_among_new(referrer.number) {
                    Some(_) => &nothing,
                    None => &self.own,
                };
                let columns = (referrer, &*reference.columns);
                let found = select::find_referrer(db, columns, (table, &keys), own)?;
                if let Some(key) = found {
                    let is_own = || {
                        let wanted = table.key_of(key.iter());
                        let all = RowRange::default();
                        let rows = own.of(referrer, None, &all);
                        let mut rows = rows.filter_map(|(_, row)| row.value.as_deref());
                        rows.any(|row| {
                            let row = referrer.decode_row(row);
                            row.is_some_and(|row| Table::referred(reference, table, &row) == wanted)
                        })
                    };
                    return Err(match events.are_followed(reference) && !is_own() {
                        // Somebody else has just made it.
                        true => row_changed(&describe_referred(table, key)),
                        false => still_referred(table, key, (&name, &constraint)),
                    });
                }
            }
            // The search has seen its own version of these rows instead of the one that is there now. That can
            // refer to something else since before `until`. It doesn't matter for those that it deletes.
            let mut looked_at = self.own.take_looked_at();
            looked_at.retain(|key| self.own.get(key).is_some_and(|own| own.value.is_some()));
            self.pin(looked_at);
        }
        if has_waiting {
            self.deferred.note_deleted(table.number, deleted, events);
            // The commit looks again, at a later time.
            return Ok(());
        }
        let known = self.writes.unreferenced.entry(table.number);
        known.and_modify(|at| *at = until.min(*at)).or_insert(until);
        Ok(())
    }

    /// Inserts these rows, or changes those that are there already. Returns them, each with what it was before.
    fn insert_or_update(
        &mut self,
        db: &Database,
        insert: &Insert,
        rows: &[NewRow],
        inputs: (&[Value], &Value, &Answers),
    ) -> Result<Vec<ChangedRow>, SqlError> {
        let table = &insert.table;
        let OnConflict::Update { on, set, filter } = &insert.on_conflict else {
            unreachable!("nothing is updated");
        };
        let filter = filter.as_ref();
        let mut uniques = table.uniques().map(|(index, _)| index);
        let index = uniques.find(|index| *on == Conflict::Unique(index.number));
        // The key of the values that can be in conflict, which none is if one of them is null.
        let key_of = |row: &[Value]| match index {
            Some(index) => index.unique_entry(table, row).map(|(key, _)| key),
            None => Some(table.row_key(row)),
        };
        let mut keys = HashSet::new();
        let mut expected = HashSet::new();
        let new_keys: Vec<_> = match index {
            Some(index) => {
                let found = self.find_unique(db, table, index, rows)?.into_iter();
                let wanted: HashSet<_> = rows.iter().filter_map(|r| key_of(&r.values)).collect();
                let found = found.filter(|(key, _)| wanted.contains(key));
                let (found, keys): (HashSet<_>, _) = found.unzip();
                expected = found;
                keys
            }
            None => {
                let new = rows.iter().filter(|row| keys.insert(&row.key));
                new.map(|row| values_of(&table.key, &row.values)).collect()
            }
        };
        let found = select::rows_with_keys(db, table, new_keys, &self.own)?;
        let mut old_rows = HashMap::new();
        for mut old in found {
            let posted_at = match old.pop() {
                Some(Value::Int(at)) => Some(Time::new(at as u64)),
                _ => None,
            };
            if let Some(key) = key_of(&old) {
                if self.has_changed_since(&table.row_key(&old)) {
                    let message = "ON CONFLICT DO UPDATE command cannot affect row a second time";
                    return Err(SqlError::new(code::CARDINALITY, message)
                        .hint("Another part of the statement has changed the row."));
                }
                old_rows.insert(key, (old, posted_at));
            }
        }
        // The rows were read a little later than which of them have the values.
        if index.is_some()
            && let Some(row) = rows.iter().find(|row| {
                let key = key_of(&row.values);
                key.is_some_and(|key| expected.contains(&key) && !old_rows.contains_key(&key))
            })
        {
            return Err(row_changed(&insert::describe_key(table, &row.values)));
        }
        let has_uniques = table.uniques().next().is_some();
        let is_free = table.references.is_empty() && !has_uniques;
        let mut written = HashSet::new();
        let mut output = Vec::new();
        let (mut changed, mut inserted, mut steps) = (Vec::new(), Vec::new(), Vec::new());
        let mut kept = 0;
        let time = Value::Timestamptz(chrono::Utc::now().timestamp_micros());
        let (mut set, mut filter) = (set.to_vec(), filter.cloned());
        let exprs = set.iter_mut().map(|(_, value)| value).chain(&mut filter);
        exprs.for_each(|e| e.fill_statement_time(&time));
        for row in rows {
            let key = key_of(&row.values);
            if key.as_ref().is_some_and(|key| written.contains(key)) {
                let message = "ON CONFLICT DO UPDATE command cannot affect row a second time";
                return Err(SqlError::new(code::CARDINALITY, message).hint(match index {
                    Some(_) => "Two rows of the statement have the same values in these columns.",
                    None => "Two rows of the statement have the same primary key.",
                }));
            }
            let step = Step::on_conflict(table, &set, filter.as_ref(), inputs, &row.values);
            let old = key.as_ref().and_then(|key| old_rows.get(key));
            let new = match old {
                Some((old, posted_at)) => match step.apply(old, *posted_at)? {
                    Some(Some(new)) => new,
                    _ => continue, // The condition isn't met.
                },
                None => row.values.to_vec(),
            };
            written.extend(key);
            output.push((old.map(|(old, _)| old.clone()), new.clone()));
            // If the client sees the new rows, they have to be exactly these.
            // And if they are found by other values than the primary key, a shard can't find them again.
            let can_repeat = insert.returning.is_none()
                && !step.sets_keys()
                && !step.needs_session()
                && index.is_none();
            let step = can_repeat.then_some(step);
            // Each has its own copy of what the subqueries returned, and shards don't take more than this.
            let step = step.filter(|step| {
                let fits = |len: &usize| kept + len <= MAX_WORK;
                let len = step.len().filter(fits);
                kept += len.unwrap_or(0);
                len.is_some()
            });
            match old {
                Some((old, posted_at)) => {
                    changed.push(Found {
                        old: old.clone(),
                        new: Some(new),
                        posted_at: *posted_at,
                        step: steps.len(),
                        // The row that this one refers to matters only if there really is none.
                        otherwise: is_free.then(|| row.stored.clone()),
                        others: Vec::new(),
                    });
                    steps.push(step);
                }
                None => inserted.push((row, step)),
            }
        }
        self.change_rows(db, table, changed, steps)?;
        for (row, step) in inserted {
            match index {
                None if !has_uniques => self.insert_missing(table, row, step)?,
                _ => self.insert_new(table, row, *on)?,
            }
        }
        Ok(output)
    }

    /// Writes a row that wasn't there when `ON CONFLICT DO UPDATE` looked. If it is at the commit, the shard
    /// makes the step.
    fn insert_missing(
        &mut self,
        table: &Arc<Table>,
        row: &NewRow,
        step: Option<Step>,
    ) -> Result<(), SqlError> {
        let source = Source::Row(table.clone(), row.values.clone());
        let (key, value) = (row.key.clone(), row.stored.clone());
        if self.own.get(&key).is_some() {
            return self.insert_row(key, value, source);
        }
        if self.fixed.contains_key(&key) {
            return Err(row_changed(&source.describe()));
        }
        // Nobody else can have made it in a new table.
        let step = step.filter(|_| !table.is_new);
        let step = step.and_then(|step| {
            let work = step.len()? + step.work(&row.values, Some(&row.values));
            self.own.leave_to_shard(work).then(|| Arc::new(step))
        });
        let Some(step) = step else {
            self.write_row(key, None, Some(value), source);
            return Ok(());
        };
        let number = self.next_step();
        self.writes.steps.insert(number, step);
        let own = OwnRow {
            write: self.writes.len(),
            value: Some(value.clone()),
            open: Some(Version::Missing),
        };
        self.put_own(key.clone(), own, &source);
        self.writes.writes.push(Write::Update {
            key,
            steps: vec![number],
            otherwise: Some(value),
        });
        self.sources.push(source);
        Ok(())
    }

    fn next_step(&self) -> StepNumber {
        let last = self.writes.steps.last_key_value();
        last.map_or(StepNumber::new(0), |(number, _)| number.next())
    }

    /// Lets the shards make an UPDATE that names the complete keys of its rows, without looking at these first. Returns
    /// how many rows there are if the guess is right that all of them are there and meet the condition. If it isn't, the
    /// commit fails, and the statement has to run again without this.
    ///
    /// `None` if it has to look anyway. Then nothing has changed.
    fn change_unread(&mut self, change: &Change, params: &[Value], now: &Value) -> Option<usize> {
        let table = &change.table;
        let select = &change.rows;
        // The entries of a UNIQUE constraint need the old values, and savepoints need checks at once.
        if change.set.is_none()
            || change.returning.is_some()
            || change.is_joined()
            || !(select.subqueries.is_empty() && select.with.is_empty())
            || table.is_new
            || table.uniques().next().is_some()
            || self.own.has_altered(table)
            || self.has_savepoints()
        {
            return None;
        }
        // Nobody knows how much work long values are for the shard.
        let is_long = |column: &Column| match column.limit {
            _ if column.ty.element().is_some() => true,
            Limit::None => matches!(
                column.ty,
                Type::Text | Type::Char(_) | Type::Numeric | Type::Bytea | Type::Json | Type::Jsonb
            ),
            Limit::Length(most) | Limit::Char(most) => most > MAX_SHORT,
            Limit::Digits(..) | Limit::Seconds(_) => false,
        };
        let most = match table.columns.iter().any(is_long) {
            true => MAX_UNREAD_LONG,
            false => MAX_UNREAD,
        };
        let step = Step::new(change, params, now, &Answers::default())?;
        let rows = select::complete_keys(table, step.filter(), most)?;
        let is_known = |key| self.own.get(key).is_some() || self.fixed.contains_key(key);
        if rows.is_empty() || self.unread.len() + rows.len() > most || rows.keys().any(is_known) {
            return None;
        }
        let len = step.len()?;
        // Each row can go through all of the step.
        if !self
            .own
            .leave_to_shard(rows.len() * (len + 8 * table.columns.len()))
        {
            return None;
        }
        let number = self.next_step();
        self.writes.steps.insert(number, Arc::new(step));
        self.unread_tables.insert(table.number);
        let count = rows.len();
        for (key, values) in rows {
            if let Some(write) = self.unread.get(&key) {
                let Some(Write::Update { steps, .. }) = self.writes.writes.get_mut(*write) else {
                    unreachable!("it was one");
                };
                steps.push(number);
                continue;
            }
            self.unread.insert(key.clone(), self.writes.len());
            self.writes.writes.push(Write::Update {
                key,
                steps: vec![number],
                otherwise: None,
            });
            let source = Source::Row(table.clone(), values.into());
            self.sources.push(source);
        }
        Some(count)
    }

    /// Whether nothing asks which rows a statement by itself has changed: no foreign key, no constraint, and no other
    /// part of the statement. If it deletes rows, this tells the shards since when that is known.
    fn needs_no_notes(&mut self, db: &Database, change: &Change) -> bool {
        let table = &change.table;
        let is_first = self.writes.is_empty() && self.own.len() == 0 && self.fixed.is_empty();
        // With others in FROM, the same row can be found twice.
        let is_simple = table.uniques().next().is_none() && !change.is_joined();
        if !is_first || !is_simple || self.parts.is_some() {
            return false;
        }
        if let Some(targets) = &change.set {
            return !targets.iter().any(|target| table.is_special(*target));
        }
        let catalog = db.catalog();
        let has_referrers = catalog.referrers(&table.name).next().is_some();
        if !has_referrers {
            // Foreign keys of before are gone, and the shards notice later ones.
            let unreferenced = &mut self.writes.unreferenced;
            unreferenced.insert(table.number, catalog.as_of);
        }
        !has_referrers
    }

    /// Does what [`Self::change_rows`] does if [`Self::needs_no_notes`]. Only the commit follows.
    fn change_only(&mut self, table: &Arc<Table>, found: Vec<Found>, step: Option<Step>) {
        let number = self.next_step();
        let step = step.and_then(|step| Some((step.len()?, step)));
        let mut has_left = false;
        for row in found {
            let key = table.row_key(&row.old);
            let work = step
                .as_ref()
                .map(|(len, step)| len + step.work(&row.old, row.new.as_deref()));
            let is_left =
                row.posted_at.is_some() && work.is_some_and(|work| self.own.leave_to_shard(work));
            has_left |= is_left;
            self.writes.writes.push(match is_left {
                true => Write::Update {
                    key,
                    steps: vec![number],
                    otherwise: None,
                },
                false => Write::ChangeRow {
                    key,
                    expected: row.posted_at,
                    value: row.new.map(|new| encode_row(&new)),
                },
            });
            let source = Source::Row(table.clone(), row.old.into());
            self.sources.push(source);
        }
        if let Some((_, step)) = step
            && has_left
        {
            self.writes.steps.insert(number, Arc::new(step));
        }
    }

    /// Notes what a statement does to the rows that it has found. If a row has a step among `steps`, the shards
    /// can do it again at the commit.
    fn change_rows(
        &mut self,
        db: &Database,
        table: &Arc<Table>,
        found: Vec<Found>,
        steps: Vec<Option<Step>>,
    ) -> Result<(), SqlError> {
        let gone = self.write_changes(table, found, steps)?;
        self.follow(db, gone)
    }

    /// The same without looking for rows that refer to these.
    fn write_changes(
        &mut self,
        table: &Arc<Table>,
        found: Vec<Found>,
        steps: Vec<Option<Step>>,
    ) -> Result<Vec<Gone>, SqlError> {
        // A row that it has left alone could need the change by the time of the commit.
        let mut looked_at = self.own.take_looked_at();
        let mut number = self.next_step();
        let steps = steps.into_iter().map(|step| {
            let step = step.and_then(|step| Some((step.len()?, Arc::new(step), number)));
            number = number.next();
            step
        });
        let steps: Vec<_> = steps.collect();
        let (mut moved, mut deleted) = (Vec::new(), Vec::new());
        let (mut keys, mut moved_keys) = (Vec::new(), Vec::new());
        let mut of_uniques = gone_from_uniques(table, &found);
        for Found {
            old,
            new,
            posted_at,
            step,
            otherwise,
            ..
        } in found
        {
            let key = table.row_key(&old);
            // The shard would change whichever version it has.
            let step = steps[step]
                .as_ref()
                .filter(|_| !self.fixed.contains_key(&key));
            let work = step.map(|(len, step, _)| len + step.work(&old, new.as_deref()));
            // Most changes leave the key alone.
            let has_same = |new: &[Value]| table.key.iter().all(|index| new[*index] == old[*index]);
            let stays = |new: &[Value]| has_same(new) || table.row_key(new) == key;
            let stays = new.as_ref().is_some_and(|new| stays(new));
            let (value, new) = match new {
                Some(new) if stays => (Some(encode_row(&new)), None),
                new => (None, new),
            };
            if value.is_none() {
                let values = values_of(&table.key, &old);
                match &new {
                    Some(new) => moved_keys.push((values.clone(), values_of(&table.key, new))),
                    None => deleted.push(values.clone()),
                }
                keys.push((key.clone(), values));
            }
            let mut source = Source::Row(table.clone(), old.into());
            if self.notes_changes {
                self.locks.0.locks.note_change(&key);
            }
            if let (Some((_, step, number)), Some(work)) = (step, work) {
                let change = NewChange {
                    value: &value,
                    step,
                    number: *number,
                    work,
                    otherwise,
                };
                match self.update_row(&key, posted_at, change, source) {
                    Ok(()) => {
                        looked_at.remove(&key);
                        self.writes.steps.insert(*number, step.clone());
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
            let (key, value) = (table.row_key(&new), encode_row(&new));
            self.insert_row(key, value, Source::Row(table.clone(), new.into()))?;
        }
        let of_key = Gone {
            target: Target::key_of(table),
            keys,
            deleted,
            moved: moved_keys,
        };
        of_uniques.insert(0, of_key);
        of_uniques.retain(|gone| !gone.keys.is_empty());
        Ok(of_uniques)
    }

    /// Adds a row that must not exist yet.
    fn insert_row(
        &mut self,
        key: RowKey,
        value: Arc<[u8]>,
        source: Source,
    ) -> Result<(), SqlError> {
        match self.own.get_for_new(&key) {
            Some(OwnRow { value: Some(_), .. }) => {
                return Err(row_exists(&source.describe()));
            }
            Some(_) => self.write_row(key, None, Some(value), source),
            None if self.fixed.contains_key(&key) => {
                return Err(row_exists(&source.describe()));
            }
            None => {
                let write = self.writes.len();
                let own = OwnRow {
                    write,
                    value: Some(value.clone()),
                    open: None,
                };
                self.put_own(key.clone(), own, &source);
                self.writes.must_be_new.insert(write);
                self.writes.writes.push(Write::InsertRow { key, value });
                self.sources.push(source);
            }
        }
        Ok(())
    }

    /// Lets the shard change a row at the commit. Gives back `source` if this row has to be written with
    /// [`Self::write_row`] instead.
    fn update_row(
        &mut self,
        key: &RowKey,
        posted_at: Option<Time>,
        change: NewChange,
        source: Source,
    ) -> Result<(), Source> {
        let (write, open) = match self.own.get(key) {
            None => (self.writes.len(), posted_at.map(Version::PostedAt)),
            Some(own) => (own.write, own.open),
        };
        if open.is_none() {
            return Err(source);
        }
        // A row that an earlier statement would insert is then changed by this one.
        let inserted = match self.writes.writes.get(write) {
            Some(Write::Update {
                otherwise: Some(row),
                ..
            }) => match change.after(row) {
                Some(row) => Some(row),
                None => return Err(source),
            },
            _ => None,
        };
        if !self.own.leave_to_shard(change.work) {
            return Err(source);
        }
        let own = OwnRow {
            write,
            value: change.value.clone(),
            open,
        };
        self.put_own(key.clone(), own, &source);
        if write < self.writes.len() {
            self.writes.writes.change(write, |write| {
                let (steps, otherwise) = steps_of(write);
                steps.push(change.number);
                let before = std::mem::replace(otherwise, inserted);
                // One row can have thousands of steps, so a savepoint must not copy them each time.
                move |write| {
                    let (steps, otherwise) = steps_of(write);
                    steps.pop();
                    *otherwise = before;
                }
            });
        } else {
            self.writes.writes.push(Write::Update {
                key: key.clone(),
                steps: vec![change.number],
                otherwise: change.otherwise,
            });
            self.sources.push(source);
        }
        Ok(())
    }

    /// Makes the transaction depend on the versions of the rows that the subqueries of a statement have read.
    fn pin_kept(&mut self) {
        let kept = self.own.take_kept();
        self.pin(kept);
    }

    /// Makes the transaction depend on the versions of these rows that it has read.
    fn pin(&mut self, rows: HashSet<RowKey>) {
        for key in rows {
            let own = self.own.get(&key).expect("it was looked at");
            // The same statement can have replaced it since.
            let Some(version) = own.open else {
                continue;
            };
            let row = OwnRow {
                write: own.write,
                value: own.value.clone(),
                open: None,
            };
            let write = Write::ChangeRow {
                key: key.clone(),
                expected: version.expected(),
                value: row.value.clone(),
            };
            self.writes.writes.set(row.write, write);
            self.own.put(key, row);
        }
    }

    /// Replaces or deletes a row. Unless the transaction has written it already, `expected` is the
    /// posting time of the row that this is about.
    fn write_row(
        &mut self,
        key: RowKey,
        expected: Option<Time>,
        value: Option<Arc<[u8]>>,
        source: Source,
    ) {
        // One write says what all changes of a row come to.
        let (write, expected) = match self.own.get(&key) {
            Some(own) => match &self.writes.writes[own.write] {
                Write::ChangeRow { expected, .. } => (own.write, *expected),
                _ => (own.write, own.open.and_then(Version::expected)),
            },
            None => (self.writes.len(), expected),
        };
        let own = OwnRow {
            write,
            value: value.clone(),
            open: None,
        };
        self.put_own(key.clone(), own, &source);
        let change = Write::ChangeRow {
            key,
            expected,
            value,
        };
        if write < self.writes.len() {
            self.writes.writes.set(write, change);
        } else {
            self.writes.writes.push(change);
            self.sources.push(source);
        }
    }
}

/// The steps of a row that is still open, and what to insert if there is none.
fn steps_of(write: &mut Write) -> (&mut Vec<StepNumber>, &mut Option<Arc<[u8]>>) {
    match write {
        Write::Update {
            steps, otherwise, ..
        } => (steps, otherwise),
        other => unreachable!("{other:?} is not open"),
    }
}

/// The error for a row that was deleted or moved although a row of another table refers to it. `names` are those of
/// that table and of its foreign key.
fn still_referred(
    table: &Table,
    key: Vec<Value>,
    (referrer, constraint): (&Name, &str),
) -> SqlError {
    let row = describe_referred(table, key);
    let message = format!(
        "update or delete on table \"{}\" violates foreign key constraint \"{constraint}\" on table \"{referrer}\", which refers to {row}",
        table.name,
    );
    SqlError::new(code::REFERENCE, message).about(&row)
}

fn describe_referred(table: &Table, key: Vec<Value>) -> NamedRow {
    let mut row = vec![Value::Null; table.columns.len()];
    for (index, value) in table.key.iter().zip(key) {
        row[*index] = value;
    }
    insert::describe_key(table, &row)
}

/// Whether a statement without BEGIN runs again after this error.
fn can_try_again(e: &SqlError, started: Instant) -> bool {
    e.code == code::SERIALIZATION && started.elapsed() < MAX_RETRY
}

/// Whether a statement failed perhaps only because of [`Open::change_unread`], or would have another error without it.
/// Then nothing was written.
fn may_be_wrong_guess(e: &SqlError) -> bool {
    // The second one is for reading a table after that. The classes are those of a value, a constraint, and a name or
    // type: with several mistakes, the client learns of the first one.
    let classes = ["21", "22", "23", "42"];
    e.code == code::SERIALIZATION
        || e.code == code::UNSUPPORTED
        || classes.iter().any(|class| e.code.starts_with(class))
}

/// The row that is there after a write if there was none before, or if the transaction knows it.
fn new_row(write: &Write) -> Option<&[u8]> {
    match write {
        Write::InsertRow { value, .. } => Some(value),
        Write::ChangeRow { value, .. } => value.as_deref(),
        Write::Update { otherwise, .. } => otherwise.as_deref(),
        Write::Unchanged { .. }
        | Write::Exists { .. }
        | Write::Reread { .. }
        | Write::CreateTable { .. }
        | Write::ChangeTables { .. }
        | Write::BuildIndex { .. } => None,
    }
}

fn article(what: &str) -> String {
    match what {
        "index" => "an index".into(),
        what => format!("a {what}"),
    }
}

/// The message is that of Postgres, because applications look for it.
fn read_changed() -> SqlError {
    let message = "could not serialize access due to read/write dependencies among transactions";
    SqlError::new(code::SERIALIZATION, message)
        .hint("Something that the transaction has read has changed before its commit. Nothing was written. \
             Run the whole transaction again.")
}

fn tables_changed() -> SqlError {
    let message = "a table was made, altered or dropped meanwhile";
    SqlError::new(code::SERIALIZATION, message)
        .hint("Nothing was written. Run the whole transaction again.")
}

fn row_missing(row: &NamedRow, (table, name): &(Arc<Table>, String)) -> SqlError {
    let message = format!(
        "insert or update on table \"{}\" violates foreign key constraint \"{name}\", because there is no {row}",
        table.name
    );
    // The values are those of the row that refers to it.
    SqlError::new(code::REFERENCE, message).about(&row.with_values_of(table))
}

/// Refuses to drop a `UNIQUE` constraint that a foreign key refers to.
fn check_targets(catalog: &Catalog) -> Result<(), SqlError> {
    for table in catalog.all_tables() {
        for reference in table.references.iter().filter(|r| r.to.is_some()) {
            let Some(other) = catalog.table(&reference.table) else {
                continue;
            };
            if reference.target(other).is_none() {
                let message = format!(
                    "cannot drop a unique constraint of table {} because other objects depend on it",
                    other.name
                );
                return Err(SqlError::new(code::NEEDED, message).hint(format!(
                    "Drop the constraint {} on table {} first, or use CASCADE.",
                    reference.name, table.name
                )));
            }
        }
    }
    Ok(())
}

/// Each `CASCADE` is only about what it stands behind. So when something is dropped without one, nothing may need it any more,
/// except for what the drops before it have taken along.
fn check_drops(
    before: &Catalog,
    drops: &[(AlterPlan, bool)],
    now: &Value,
    know: &dyn Fn(CatalogFunction) -> Known,
) -> Result<(), SqlError> {
    let mut catalog = before.clone();
    for (drop, cascade) in drops {
        let Some(Altered { mut change, .. }) = drop.resolve(&catalog, now, know)? else {
            continue;
        };
        if *cascade {
            let lost = views_without_columns(&catalog, &change)?;
            change.dropped.extend(lost);
            drop_lost_references(&catalog, &mut change, None)?;
        }
        let after = catalog.after(&change, next_view()).map_err(ledger_error)?;
        check_views(&catalog, &after, &change)?;
        check_targets(&after)?;
        check_defaults(&catalog, &after)?;
        catalog = after;
    }
    Ok(())
}

/// With `CASCADE`, foreign keys to a `UNIQUE` constraint are dropped together with it, and so are defaults with the numbers
/// of a sequence. `given` are columns of a table that get their default only now. If its sequence isn't there, that is an
/// error.
fn drop_lost_references(
    before: &Catalog,
    change: &mut Pending,
    given: Option<(TableNumber, &[String])>,
) -> Result<(), SqlError> {
    let catalog = before.after(change, next_view()).map_err(ledger_error)?;
    for table in catalog.all_tables() {
        let is_left = |reference: &Reference| {
            let other = catalog.table(&reference.table);
            other.is_none_or(|other| reference.target(other).is_some())
        };
        let sequence_lost = |column: &Column| match &column.default {
            Some(catalog::Default::Sequence(name, None)) => Some(name.clone()),
            _ => None,
        };
        let is_lost = |column: &Column| sequence_lost(column).is_some();
        if let Some((number, given)) = given
            && number == table.number
        {
            let mut given = table.columns.iter().filter(|c| given.contains(&c.name));
            if let Some(name) = given.find_map(sequence_lost) {
                return Err(SqlError::no_table(&name));
            }
        }
        if !table.references.iter().all(is_left) || table.columns.iter().any(is_lost) {
            let mut table = Table::clone(table);
            table.keep_references(is_left);
            for column in table.columns.iter_mut().filter(|column| is_lost(column)) {
                column.default = None;
            }
            let new = ((&table.name).into(), table.encode());
            change.redefined.insert(table.number, new);
        }
    }
    Ok(())
}

fn row_changed(row: &NamedRow) -> SqlError {
    let message = format!("another transaction has changed {row}");
    SqlError::new(code::SERIALIZATION, message)
        .hint("Nothing was written. Run the whole transaction again.")
        .about(row)
}

fn row_exists(row: &NamedRow) -> SqlError {
    let message = format!("duplicate key value violates the primary key of {row}");
    SqlError::new(code::UNIQUE, message).about(row)
}

fn table_exists(name: &Name) -> SqlError {
    let message = format!("relation \"{name}\" already exists");
    SqlError::new(code::DUPLICATE_TABLE, message)
}

fn result_has_changed() -> SqlError {
    let message = "cached plan must not change result type";
    SqlError::new(code::UNSUPPORTED, message).hint("Prepare the statement again.")
}

fn failed_transaction() -> SqlError {
    let message = "current transaction is aborted, commands ignored until end of transaction block";
    SqlError::new(code::FAILED_TRANSACTION, message)
}

mod cascade;
mod comments;
mod copy;
mod create_table_as;
mod cursors;
mod deferred;
mod grants;
mod guesses;
mod new_tables;
mod options;
mod prepare;
mod schemas;
mod sequences;
mod settings;
mod temporary;
mod truncate;
mod types;
mod unique;
mod users;
mod views;
mod with_changes;

#[cfg(test)]
mod tests;
