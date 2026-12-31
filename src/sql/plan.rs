//! Turns the text of a statement into a plan, with every name and type resolved.
//!
//! The parser accepts far more SQL than Poneglyph runs, and a clause that was silently ignored would
//! give wrong results. So each statement is rebuilt from only the parts that are understood, and
//! compared with the original.

use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlparser::ast::{self, SetExpr, Statement as Sql};

pub(crate) use alter::{AlterPlan, Altered, Constraint, Only, TableChange, Unchecked};
use alter::{plan_alter_index, plan_alter_table};
pub(crate) use check::check_condition;
pub(super) use check::{renamed_condition, without_table};
use comment::plan_comment;
pub(crate) use comment::{CommentPlan, Commented};
pub(crate) use computed::{Computed, JsonRows, PatternRows, SetFunction, Source};
use copy::plan_copy;
pub(crate) use copy::{CopyFrom, CopyTo};
pub(crate) use create_table::OnCommit;
pub(crate) use create_table::stored_default;
use create_table::{check_name, plan_create_table};
pub(crate) use create_table_as::CreateTableAs;
use create_table_as::{plan_create_table_as, with_table_queries};
pub(crate) use cursor::{Declaration, Direction, FetchPlan, read_fetch};
use cursor::{plan_declare, with_cursors};
use drop::plan_drop;
pub(crate) use drop::{DropKind, DropPlan};
pub(crate) use explain::{ExplainPlan, plan_explain};
pub(crate) use generated::resolve_generated;
pub(crate) use grant::{GrantOn, GrantPlan, RightsChange, check_kind};
use grant::{plan_default_rights, plan_grant, plan_revoke};
pub(crate) use index::IndexPlan;
use index::plan_create_index;
pub(crate) use index::{IndexKey, is_call, key_names};
use locks::without_inner_locks;
use merge::plan_merge;
pub(crate) use operation::{Operation, OperationKind, are_the_first_columns};
pub(super) use parse::parse_expression;
pub(crate) use parse::{backup, parse};
pub(crate) use prepare::{check_preparable, parameter_types, plan_arguments};
use query::{Untyped, plan_for_update, plan_query};
pub(crate) use recursive::Step;
pub(crate) use reference::NewReference;
pub(crate) use schema::SchemaPlan;
pub(super) use schema::{
    Quoted, check_new_schema, names_a_type, names_in_quotes, rename_quoted, rename_types,
};
use schema::{plan_alter_schema, plan_create_schema};
use sequence::plan_sequence;
pub(crate) use sequence::{Restart, SequencePlan};
pub(crate) use settings::SetChange;
pub(crate) use settings::{FIRST_ISOLATION, ISOLATION, Modes};
use settings::{plan_reset, plan_set, transaction_modes};
pub(super) use subquery::plan_subquery;
pub(crate) use subquery::{Derived, Subquery, SubqueryKind};
pub(crate) use truncate::TruncatePlan;
use truncate::plan_truncate;
pub(crate) use types::{TypeChange, TypePlan};
use types::{plan_alter_type, plan_create_type};
pub(crate) use user::{JoinOption, RoleName, UserChange, UserPlan};
use user::{plan_alter_user, plan_create_user, plan_join, plan_leave};
pub(crate) use view::ViewPlan;
use view::plan_create_view;
pub(super) use view::{check_view, parse_view};
pub(crate) use window::Windowed;
pub(crate) use with::{Kept, Named, Reader, Tables, With};
use with::{plan_with, uses};
pub(crate) use with_changes::WithChanges;
use with_changes::{has_changes, plan_changing, plan_with_changes};
pub(crate) use write::default_value;
use write::{plan_delete, plan_insert, plan_update};

use super::bind::{Aggregate, cast, name_of, split_name};
use super::catalog::{Catalog, Relation, Table, UniqueKind};
use super::channels::{Event, Notice};
use super::error::{SqlError, code};
use super::expr::Expr;
use super::name::{Name, TEMPORARY};
use super::needs::{self, Need};
use super::rights::Rights;
use super::sequence::NewSequence;
use super::session::Prepared;
use super::system::{CatalogFunction, Known};
use super::value::{Type, Value};
use crate::numbers::{TableNumber, Time};
use crate::shard::MAX_TRANSACTION;

mod alter;
mod check;
mod comment;
mod computed;
mod computed_index;
mod copy;
mod create_table;
mod create_table_as;
mod cursor;
mod drop;
mod explain;
mod from;
mod generated;
mod grant;
mod group;
mod index;
mod like;
mod locks;
mod merge;
mod operation;
mod parse;
mod prepare;
mod query;
mod recursive;
mod reference;
mod schema;
mod sequence;
mod settings;
mod subquery;
mod truncate;
mod types;
mod user;
mod view;
mod window;
mod with;
mod with_changes;
mod write;

#[derive(Clone, Debug)]
pub(crate) enum Plan {
    Select(Arc<Select>),
    SelectForUpdate(Arc<SelectForUpdate>),
    Insert(Arc<Insert>),
    Change(Arc<Change>),
    WithChanges(Arc<WithChanges>),
    CreateTable {
        /// Without its references.
        table: Arc<Table>,
        /// Those of its columns.
        sequences: Vec<NewSequence>,
        references: Vec<NewReference>,
        uniques: Vec<NewUnique>,
        if_not_exists: bool,
        /// Only for a temporary table.
        on_commit: Option<OnCommit>,
    },
    CreateTableAs(Arc<CreateTableAs>),
    CreateIndex(IndexPlan),
    Drop(DropPlan),
    Truncate(TruncatePlan),
    User(UserPlan),
    Grant(GrantPlan),
    Type(TypePlan),
    Schema(SchemaPlan),
    Alter(AlterPlan),
    /// `CREATE SEQUENCE` or `ALTER SEQUENCE`
    Sequence(SequencePlan),
    Comment(CommentPlan),
    CreateView(ViewPlan),
    Begin(Modes),
    Commit,
    Rollback,
    Savepoint(String),
    /// `RELEASE SAVEPOINT`
    Release(String),
    /// `ROLLBACK TO SAVEPOINT`
    RollbackTo(String),
    /// Commands such as `SET` that are accepted and change nothing. Holds the command's name.
    Accepted(&'static str),
    /// `LISTEN`, `UNLISTEN` and `NOTIFY`
    Say(Event),
    SetTransaction(Modes),
    /// `SET TRANSACTION SNAPSHOT`, with what `pg_export_snapshot` returned.
    SetSnapshot(Time),
    /// `LOCK TABLE … IN ACCESS SHARE MODE`, which has nothing to do.
    LockTable,
    /// `VACUUM`, which has nothing to do.
    Vacuum,
    /// `SET` or `RESET`
    Set {
        tag: &'static str,
        change: SetChange,
        /// Only until the transaction ends.
        is_local: bool,
    },
    /// `SET ROLE`, or `SET SESSION AUTHORIZATION` if `is_session`. Without a name, it is the one who has connected again.
    SetRole {
        is_session: bool,
        name: Option<String>,
        is_local: bool,
        tag: &'static str,
    },
    /// `SET CONSTRAINTS`. No names mean `ALL`.
    SetConstraints {
        /// Each with its schema, if that is given.
        names: Vec<(Option<String>, String)>,
        is_deferred: bool,
    },
    Show(String),
    Explain(Arc<ExplainPlan>),
    /// `PREPARE`, with the name.
    Prepare(String, Arc<Prepared>),
    Execute(Arc<ExecutePlan>),
    /// `DEALLOCATE`. No name means `ALL`.
    Deallocate(Option<String>),
    DiscardAll,
    /// Drops the client's temporary tables.
    DiscardTemporary,
    Declare(Arc<Declaration>),
    Fetch(FetchPlan),
    /// `CLOSE`. No name means `ALL`.
    Close(Option<String>),
    CopyTo(Arc<CopyTo>),
    CopyFrom(Arc<CopyFrom>),
    /// Makes a backup in this folder of the server.
    Backup(PathBuf),
}

impl Plan {
    /// Makes texts of what clients see as names in `RETURNING`, see [`Select::show_names`]. Other parts of a statement need
    /// the numbers.
    fn showing_names(mut self) -> Self {
        let (returning, looks_up) = match &mut self {
            Self::Insert(insert) => {
                let insert = Arc::make_mut(insert);
                (&mut insert.returning, &mut insert.looks_up)
            }
            Self::Change(change) => {
                let change = Arc::make_mut(change);
                (&mut change.returning, &mut change.looks_up)
            }
            _ => return self,
        };
        if let Some(returning) = returning {
            let mut columns = returning.columns.iter();
            *looks_up |= columns.any(|column| matches!(column.ty, Type::Named(_)));
            let output = returning.output.drain(..).zip(&mut returning.columns);
            let output = output.map(|(value, column)| {
                let (value, ty) = shown((value, column.ty));
                column.ty = ty;
                value
            });
            returning.output = output.collect();
        }
        self
    }

    /// The columns of the result, or `None` if there are no rows.
    pub fn columns(&self) -> Option<Vec<OutputColumn>> {
        match self {
            Self::Select(select) => Some(select.columns.clone()),
            Self::SelectForUpdate(select) => Some(select.columns.clone()),
            Self::Insert(insert) => Some(insert.returning.as_ref()?.columns.clone()),
            Self::Change(change) => Some(change.returning.as_ref()?.columns.clone()),
            Self::WithChanges(all) if all.is_merge => None,
            Self::WithChanges(all) => all.last.columns(),
            Self::Execute(execute) => execute.prepared.columns(),
            Self::Fetch(fetch) => fetch.columns.clone(),
            _ => None,
        }
    }

    /// Whether it makes something in the schema for temporary tables, which may not be there yet.
    pub fn makes_temporary(&self) -> bool {
        match self {
            Self::CreateTable { table, .. } => table.name.is_temporary(),
            Self::CreateTableAs(plan) => plan.table.name.is_temporary(),
            Self::CreateView(view) => view.name.is_temporary(),
            Self::Sequence(sequence) => sequence.name.is_temporary(),
            Self::Type(TypePlan::Create { name, .. }) => name.is_temporary(),
            _ => false,
        }
    }

    /// Whether it can run in a transaction in which something has failed.
    pub fn can_end_failure(&self) -> bool {
        matches!(self, Self::Commit | Self::Rollback | Self::RollbackTo(_))
    }

    /// Whether it reads or writes rows, so that a transaction with `REPEATABLE READ` needs the time that it reads as of.
    pub fn uses_rows(&self) -> bool {
        matches!(
            self,
            Self::Select(_)
                | Self::SelectForUpdate(_)
                | Self::Insert(_)
                | Self::Change(_)
                | Self::WithChanges(_)
                | Self::CopyTo(_)
                | Self::CopyFrom(_)
                | Self::CreateTableAs(_)
                | Self::Explain(_)
                | Self::Execute(_)
                | Self::Declare(_)
        )
    }

    /// Whether it does the work of an `ALTER TABLE`. That looks at the newest tables anyway, and changes them itself.
    pub fn alters_tables(&self) -> bool {
        match self {
            Self::Alter(_) => true,
            Self::CreateIndex(index) => index.changes_table(),
            _ => false,
        }
    }
}

/// The table, index, sequence or view that a statement calls this. Whether it is there is only looked up when the statement
/// runs. Changing it needs an owner instead of other rights, but whoever names it must be able to look into its schema.
fn relation_named(name: &ast::ObjectName, catalog: &Catalog) -> Result<Name, SqlError> {
    let (schema, name) = split_name(name)?;
    let name = catalog.resolve(schema.as_deref(), &name);
    needs::note(Need::of(&name, Rights::NONE));
    Ok(name)
}

fn relations_named(names: &[ast::ObjectName], catalog: &Catalog) -> Result<Vec<Name>, SqlError> {
    let names = names.iter().map(|name| relation_named(name, catalog));
    names.collect()
}

fn type_named(name: &ast::ObjectName, catalog: &Catalog) -> Result<Name, SqlError> {
    let (schema, name) = split_name(name)?;
    let name = catalog.types.resolve(schema.as_deref(), &name);
    needs::note(Need::of(&name, Rights::NONE));
    Ok(name)
}

/// The name of something that a statement makes.
fn new_name(name: &ast::ObjectName, catalog: &Catalog) -> Result<Name, SqlError> {
    let (schema, name) = split_name(name)?;
    check_name(&name)?;
    catalog.resolve_new(schema.as_deref(), &name)
}

/// The same for something that can be temporary.
fn new_name_of(
    name: &ast::ObjectName,
    is_temporary: bool,
    catalog: &Catalog,
) -> Result<Name, SqlError> {
    if !is_temporary {
        return new_name(name, catalog);
    }
    let (schema, name) = split_name(name)?;
    check_name(&name)?;
    let schema = schema.as_deref().unwrap_or(TEMPORARY);
    let name = catalog.resolve_new(Some(schema), &name)?;
    match name.is_temporary() {
        true => Ok(name),
        false => {
            let message = "cannot create temporary relation in non-temporary schema";
            Err(SqlError::new(code::BAD_TABLE, message))
        }
    }
}

/// `LOCK TABLE`. Nobody can change a table here while a transaction reads it without that one noticing, so a lock that only
/// says so has nothing to do. It doesn't keep others from `TRUNCATE` either: reading the table then fails with 40001.
fn plan_lock(lock: &ast::Lock, catalog: &Catalog) -> Result<Plan, SqlError> {
    for table in &lock.tables {
        check_maintained(Some(&table.name), &[], catalog)?;
        let name = relation_named(&table.name, catalog)?;
        if catalog.has(&name) {
            needs::note(Need::of(&name, Rights::SELECT));
        }
    }
    match lock.lock_mode {
        Some(ast::LockTableMode::AccessShare) => Ok(Plan::LockTable),
        _ => {
            let what = "LOCK TABLE with a mode other than ACCESS SHARE";
            Err(SqlError::unsupported(what)
                .hint("SELECT … FOR UPDATE keeps others from changing the rows that it reads."))
        }
    }
}

/// Refuses `VACUUM` and `ANALYZE` of a table or a column that isn't there.
fn check_maintained(
    name: Option<&ast::ObjectName>,
    columns: &[ast::Ident],
    catalog: &Catalog,
) -> Result<(), SqlError> {
    let Some(name) = name else {
        return Ok(());
    };
    let (schema, name) = split_name(name)?;
    let known = catalog.resolve(schema.as_deref(), &name);
    needs::note(Need::of(&known, Rights::NONE));
    let found = match (catalog.table(&known), catalog.view(&known)) {
        (Some(table), _) => table.columns.as_slice(),
        (_, Some(view)) => view.new.columns.as_slice(),
        _ => match catalog.system_table(schema.as_deref(), &name) {
            Some(table) => table.columns.as_slice(),
            None => return Err(catalog.no_table(&known)),
        },
    };
    for column in columns.iter().map(name_of) {
        if !found.iter().any(|known| known.name == column) {
            let message = format!("column \"{column}\" of relation \"{name}\" does not exist");
            return Err(SqlError::new(code::NO_COLUMN, message));
        }
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct ExecutePlan {
    pub prepared: Arc<Prepared>,
    /// A row with the values of its parameters.
    pub args: Select,
}

/// `SELECT … FOR UPDATE` or `FOR SHARE`, whose rows must not change until the commit.
#[derive(Clone, Debug)]
pub(crate) struct SelectForUpdate {
    pub table: Arc<Table>,
    /// After the columns that the client gets, its output has those of the primary key and the posting time.
    pub rows: Select,
    pub columns: Vec<OutputColumn>,
    pub is_shared: bool,
    pub taken: IfTaken,
}

/// What happens to a row that another transaction has changed or read with `FOR UPDATE`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IfTaken {
    /// It is returned. The commit fails if the other one changes it.
    Shown,
    /// `NOWAIT`
    Fails,
    /// `SKIP LOCKED`
    Skipped,
}

/// A column of a result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputColumn {
    pub name: String,
    pub ty: Type,
    /// Whether it is known to be a `varchar`, whose type here is [`Type::Text`]. Only matters while planning.
    #[serde(skip)]
    pub is_varchar: bool,
}

impl OutputColumn {
    pub fn new(name: impl Into<String>, ty: Type) -> Self {
        Self {
            name: name.into(),
            ty,
            is_varchar: false,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Select {
    /// The queries that run before this one and those within it. Each can read those before it.
    #[serde(skip)]
    pub with: Vec<With>,
    /// The tables in FROM. Their columns are numbered one after another.
    pub tables: Vec<Relation>,
    /// How the tables are joined, if there are several.
    pub joined: Option<Joined>,
    pub filter: Option<Expr>,
    /// With a grouping, the expressions below see its rows instead of the table's.
    pub grouping: Option<GroupPlan>,
    pub having: Option<Expr>,
    pub output: Vec<Expr>,
    pub columns: Vec<OutputColumn>,
    pub order: Vec<Order>,
    /// With `DISTINCT ON`, only the first row stays of those that are the same in this many of `order`.
    pub distinct_on: usize,
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
    /// The subqueries in all of these expressions. They are replaced by their results before a shard gets
    /// the rest.
    #[serde(skip)]
    pub subqueries: Vec<Subquery>,
    /// Not all rows are needed, see there.
    #[serde(skip)]
    pub first_of_each: Option<Arc<FirstOfEach>>,
}

/// Of all rows with the same values in some columns, only the first ones are needed. The others may come too.
#[derive(Clone, Debug)]
pub(crate) struct FirstOfEach {
    pub columns: Vec<usize>,
    /// What decides about which ones are first, by the columns of the table. Without it, any will do.
    pub order: Vec<Order>,
    pub most: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Joined {
    /// The index of a table.
    Table(usize),
    Join {
        kind: JoinKind,
        left: Box<Joined>,
        right: Box<Joined>,
        on: Option<Expr>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    /// Keeps the rows of the left side that have a partner, each of them once. Nobody sees the partners.
    Semi,
    /// Keeps those without a partner.
    Anti,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GroupPlan {
    pub keys: Vec<Expr>,
    /// With `GROUPING SETS`, the positions of the keys that count for each set. A row is in a group of every set, and the other
    /// keys are null there. The last key, which is in none of them, is the number of the set.
    pub sets: Vec<Vec<usize>>,
    pub aggregates: Vec<Aggregate>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Order {
    pub by: SortKey,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum SortKey {
    /// A column of the result. It isn't computed again, because `uuidv7()` would differ.
    Output(usize),
    Expr(Expr),
}

#[derive(Clone, Debug)]
pub(crate) struct Insert {
    pub table: Arc<Table>,
    /// The rows of `VALUES`, with one expression for each column of the table. `None` for `INSERT … SELECT`.
    pub values: Option<Vec<Vec<Expr>>>,
    /// The query of `INSERT … SELECT`, whose output has all columns of the table. Without one, it is empty. It also has
    /// the `WITH` and the subqueries of the rest of the statement.
    pub query: Select,
    pub on_conflict: OnConflict,
    pub returning: Option<Returning>,
    /// Whether something besides `query` needs to know the tables, see [`Expr::Catalog`].
    pub looks_up: bool,
}

impl Insert {
    /// Goes through everything but `query`.
    fn visit(&mut self, f: &mut impl FnMut(&mut Expr)) {
        let values = self.values.iter_mut().flatten().flatten();
        values.for_each(|e| e.visit(f));
        if let OnConflict::Update { set, filter, .. } = &mut self.on_conflict {
            let set = set.iter_mut().map(|(_, value)| value);
            set.chain(filter).for_each(|e| e.visit(f));
        }
        let returning = self.returning.iter_mut().flat_map(|r| &mut r.output);
        returning.for_each(|e| e.visit(f));
    }

    /// The same with what is known about all tables, or `None` if it doesn't need that.
    pub fn knowing(&self, know: impl Fn(CatalogFunction) -> Known) -> Option<Self> {
        self.looks_up.then(|| {
            let mut insert = self.clone();
            insert.visit(&mut knowing(know));
            insert
        })
    }
}

fn knowing(know: impl Fn(CatalogFunction) -> Known) -> impl FnMut(&mut Expr) {
    move |e| {
        if let Expr::Catalog(function, _, known) = e {
            *known = know(*function);
        }
    }
}

/// Notes in `found` whether something needs to know the tables.
fn looks_up(found: &mut bool) -> impl FnMut(&mut Expr) {
    |e| *found |= matches!(e, Expr::Catalog(..))
}

/// What happens to a new row whose key is there already.
#[derive(Clone, Debug)]
pub(crate) enum OnConflict {
    Fail,
    /// `DO NOTHING`
    Skip(Conflict),
    /// `DO UPDATE`, which changes the row that is there. The columns of the new row come after those of the
    /// table and the posting time.
    Update {
        on: Conflict,
        set: Vec<(usize, Expr)>,
        filter: Option<Expr>,
    },
}

/// Which values of a new row may be there already.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Conflict {
    /// Those of the primary key or of any `UNIQUE` constraint.
    Any,
    Key,
    /// Those of the `UNIQUE` constraint with this index.
    Unique(TableNumber),
}

/// A new `UNIQUE` constraint, or another index of a new table.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NewUnique {
    pub name: Option<String>,
    pub columns: Vec<usize>,
    /// See [`TableIndex::only`](super::catalog::TableIndex::only).
    pub only: Option<usize>,
    /// `None` for an index that keeps no values apart.
    pub kind: Option<UniqueKind>,
}

/// The most rows that a statement can find to change, delete or insert, because all of them are in memory. If it is small
/// (in tests), it is more than a transaction has room for: each takes at least 13 bytes and its key, see
/// `Write::encoded_len`.
pub(crate) const MAX_CHANGED: usize = if cfg!(test) {
    MAX_TRANSACTION / 14
} else {
    500_000
};

/// An UPDATE or DELETE.
#[derive(Clone, Debug)]
pub(crate) struct Change {
    pub table: Arc<Table>,
    /// Finds the rows. Its output has all columns, the posting time, and the new values of the
    /// columns in `set`. Its subqueries are also those of `returning`.
    ///
    /// If the statement has other tables in `FROM` or `USING`, they come first, and then the changed one with its posting
    /// time as a column. For `returning`, the output then ends with their columns.
    pub rows: Select,
    /// The columns that UPDATE sets, or `None` for DELETE.
    pub set: Option<Vec<usize>>,
    pub returning: Option<Returning>,
    /// Whether something needs to know the tables, see [`Expr::Catalog`].
    pub looks_up: bool,
    /// Whether it is part of a `MERGE`. Then it fails if several rows of the other tables fit to one of its own.
    pub is_merge: bool,
}

impl Change {
    /// Goes through everything but the subqueries.
    fn visit(&mut self, f: &mut impl FnMut(&mut Expr)) {
        self.rows.visit(&mut *f);
        let returning = self.returning.iter_mut().flat_map(|r| &mut r.output);
        returning.for_each(|e| e.visit(f));
    }

    /// The same with what is known about all tables, or `None` if it doesn't need that.
    pub fn knowing(&self, know: impl Fn(CatalogFunction) -> Known) -> Option<Self> {
        self.looks_up.then(|| {
            let mut change = self.clone();
            change.visit(&mut knowing(know));
            change
        })
    }

    /// Whether the statement has other tables in `FROM` or `USING`.
    pub fn is_joined(&self) -> bool {
        self.rows.tables.len() > 1
    }

    pub fn command(&self) -> &'static str {
        match self.set {
            Some(_) => "UPDATE",
            None => "DELETE",
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Returning {
    pub output: Vec<Expr>,
    pub columns: Vec<OutputColumn>,
}

impl Select {
    /// Makes texts of the numbers that clients see as names, such as `'accounts'::regclass`. They are still sorted by
    /// the numbers.
    fn show_names(&mut self) {
        for (index, column) in self.columns.iter_mut().enumerate() {
            if !matches!(column.ty, Type::Named(_)) {
                continue;
            }
            for order in &mut self.order {
                if matches!(order.by, SortKey::Output(by) if by == index) {
                    order.by = SortKey::Expr(self.output[index].clone());
                }
            }
            let number = std::mem::replace(&mut self.output[index], Expr::Const(Value::Null));
            (self.output[index], column.ty) = shown((number, column.ty));
        }
    }
}

/// What clients see of a value. It is a text if the value is the number of something with a name.
fn shown((expr, ty): (Expr, Type)) -> (Expr, Type) {
    match ty {
        Type::Named(_) => (cast(expr, ty, Type::Text), Type::Text),
        ty => (expr, ty),
    }
}

/// Resolves one statement. `params` starts with the types that the client gave, and gets the rest.
pub(crate) fn plan(
    sql: &Sql,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    let given = params.clone();
    let result = plan_as_it_is(sql, catalog, params);
    // Few statements have such a query, so this only looks for it now.
    if let Err(e) = &result
        && e.code == code::UNSUPPORTED
        && let Some(other) = without_inner_locks(sql)
    {
        *params = given;
        return plan_as_it_is(&other, catalog, params);
    }
    result
}

fn plan_as_it_is(
    sql: &Sql,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    // Their types can have got more labels since the client named them.
    for ty in params.iter_mut().flatten() {
        *ty = catalog.types.newest_of(*ty);
    }
    match sql {
        Sql::Query(query) => match &*query.body {
            SetExpr::Merge(Sql::Merge(merge)) => {
                let mut blank = blank_query("SELECT 1");
                blank.with.clone_from(&query.with);
                blank.body.clone_from(&query.body);
                match blank == **query && !has_changes(query) {
                    true => plan_merge(merge, query.with.as_ref(), catalog, params),
                    false => Err(unsupported_clause(query)),
                }
            }
            _ if has_changes(query) => plan_with_changes(query, catalog, params, false),
            SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) => {
                plan_changing(query, &Tables::new(catalog), params).map(Plan::showing_names)
            }
            _ if query.locks.is_empty() => {
                let tables = Tables::new(catalog);
                let mut select =
                    plan_query(query, &tables, params, &mut Vec::new(), Untyped::Gets(&[]))?;
                select.show_names();
                Ok(Plan::Select(Arc::new(select)))
            }
            _ => plan_for_update(query, true, &Tables::new(catalog), params),
        },
        Sql::Merge(merge) => plan_merge(merge, None, catalog, params),
        Sql::Insert(_) | Sql::Update(_) | Sql::Delete(_) => {
            plan_write(sql, None, &Tables::new(catalog), params).map(Plan::showing_names)
        }
        Sql::CreateTable(create) => match &create.query {
            Some(query) => plan_create_table_as(create, query, catalog),
            None => plan_create_table(create, catalog),
        },
        Sql::CreateIndex(create) => plan_create_index(create, catalog),
        Sql::CreateView(create) => plan_create_view(sql, create, catalog),
        Sql::Truncate(_) => plan_truncate(sql, catalog),
        Sql::Drop { .. } => plan_drop(sql, catalog),
        Sql::CreateType {
            name,
            representation,
        } => plan_create_type(sql, name, representation.as_ref(), catalog),
        Sql::CreateSchema { .. } => plan_create_schema(sql),
        Sql::AlterSchema(alter) => plan_alter_schema(sql, alter),
        Sql::AlterType(alter) => plan_alter_type(alter, catalog),
        Sql::Comment {
            object_type,
            object_name,
            comment,
            if_exists: false,
        } => plan_comment(*object_type, object_name, comment.as_ref(), catalog),
        Sql::CreateRole(create) => plan_create_user(create),
        Sql::AlterRole { name, operation } => plan_alter_user(name, operation),
        Sql::Grant(grant) => plan_grant(grant, catalog),
        Sql::Revoke(revoke) => plan_revoke(revoke, catalog),
        Sql::AlterDefaultPrivileges(alter) => plan_default_rights(alter),
        Sql::GrantRole(grant) => plan_join(grant),
        Sql::RevokeRole(revoke) => plan_leave(revoke),
        Sql::AlterTable(alter) => plan_alter_table(alter, catalog),
        Sql::CreateSequence {
            temporary,
            if_not_exists,
            name,
            sequence_options,
        } => plan_sequence(name, *temporary, *if_not_exists, sequence_options, catalog),
        Sql::AlterIndex { name, operation } => plan_alter_index(name, operation, catalog),
        Sql::StartTransaction {
            modes,
            modifier: None,
            statements,
            exception: None,
            has_end_keyword: false,
            ..
        } if statements.is_empty() => Ok(Plan::Begin(transaction_modes(modes)?)),
        Sql::Commit {
            chain: false,
            modifier: None,
            ..
        } => Ok(Plan::Commit),
        Sql::Rollback {
            chain: false,
            savepoint: None,
        } => Ok(Plan::Rollback),
        Sql::Savepoint { name } => Ok(Plan::Savepoint(name_of(name))),
        Sql::ReleaseSavepoint { name } => Ok(Plan::Release(name_of(name))),
        Sql::Rollback {
            chain: false,
            savepoint: Some(name),
        } => Ok(Plan::RollbackTo(name_of(name))),
        Sql::Set(set) => plan_set(set),
        Sql::Reset(reset) => plan_reset(&reset.reset),
        Sql::Discard { object_type } => Ok(match object_type {
            ast::DiscardObject::ALL => Plan::DiscardAll,
            // There is nothing of these that a client could notice.
            ast::DiscardObject::PLANS => Plan::Accepted("DISCARD PLANS"),
            ast::DiscardObject::SEQUENCES => Plan::Accepted("DISCARD SEQUENCES"),
            ast::DiscardObject::TEMP => Plan::DiscardTemporary,
        }),
        // The shards clean up by themselves, and there are no statistics. Scripts for Postgres often do both at the end.
        Sql::Vacuum(vacuum) => {
            check_maintained(vacuum.table_name.as_ref(), &[], catalog)?;
            Ok(Plan::Vacuum)
        }
        Sql::Analyze(analyze) => {
            check_maintained(analyze.table_name.as_ref(), &analyze.columns, catalog)?;
            Ok(Plan::Accepted("ANALYZE"))
        }
        Sql::Explain { .. } => plan_explain(sql, |statement| plan(statement, catalog, params)),
        Sql::Copy { .. } => plan_copy(sql, catalog, params),
        Sql::Deallocate { name, .. } => {
            let is_all = name.quote_style.is_none() && name.value.eq_ignore_ascii_case("all");
            Ok(Plan::Deallocate((!is_all).then(|| name_of(name))))
        }
        Sql::Lock(lock) => plan_lock(lock, catalog),
        Sql::Declare { stmts, .. } => plan_declare(stmts, catalog, params),
        Sql::Close { cursor } => Ok(Plan::Close(match cursor {
            ast::CloseCursor::All => None,
            ast::CloseCursor::Specific { name } => Some(name_of(name)),
        })),
        Sql::LISTEN { channel } => {
            // Nobody could say anything there if the name is too long.
            let Notice { channel, .. } = Notice::new(&name_of(channel), "")?;
            Ok(Plan::Say(Event::Listen(channel)))
        }
        Sql::UNLISTEN { channel } => Ok(Plan::Say(match channel.quote_style {
            None if channel.value == "*" => Event::UnlistenAll,
            _ => Event::Unlisten(name_of(channel).into()),
        })),
        Sql::NOTIFY { channel, payload } => {
            let payload = payload.as_deref().unwrap_or_default();
            let notice = Notice::new(&name_of(channel), payload)?;
            Ok(Plan::Say(Event::Notify(notice)))
        }
        Sql::ShowVariable { variable } => {
            let name: Vec<_> = variable.iter().map(name_of).collect();
            Ok(Plan::Show(match name.join(".").as_str() {
                "time.zone" => "timezone".into(),
                "transaction.isolation.level" => "transaction_isolation".into(),
                name => name.to_string(),
            }))
        }
        _ => {
            let text = sql.to_string();
            let words = text.split_whitespace().take(2).collect::<Vec<_>>();
            Err(SqlError::unsupported(words.join(" ")))
        }
    }
}

/// Resolves an INSERT, UPDATE or DELETE, maybe with a `WITH` before it.
fn plan_write(
    sql: &Sql,
    with: Option<&ast::With>,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    let mut tables = tables.clone();
    let mut kept = Vec::new();
    if let Some(with) = with {
        let count = |name: &str| uses(sql, name);
        (tables, kept) = plan_with(with, count, &tables, params, &mut Vec::new())?;
    }
    let mut found = false;
    let mut change = match sql {
        Sql::Insert(insert) => {
            let mut insert = plan_insert(insert, &tables, params)?;
            insert.query.with = kept;
            insert.visit(&mut looks_up(&mut found));
            insert.looks_up = found;
            return Ok(Plan::Insert(Arc::new(insert)));
        }
        Sql::Update(update) => plan_update(update, &tables, params)?,
        Sql::Delete(delete) => plan_delete(delete, &tables, params)?,
        _ => return Err(unsupported_clause(sql)),
    };
    change.rows.with = kept;
    change.visit(&mut looks_up(&mut found));
    change.looks_up = found;
    Ok(Plan::Change(Arc::new(change)))
}

/// Parses a statement to fill with the parts that are understood.
pub(super) fn blank_query(sql: &str) -> ast::Query {
    match parse(sql).map(|mut s| s.pop()) {
        Ok(Some(Sql::Query(query))) => *query,
        other => unreachable!("{other:?}"),
    }
}

fn unsupported_clause(statement: &impl std::fmt::Display) -> SqlError {
    let text = statement.to_string();
    // It isn't what the client wrote, see `parse.rs`.
    if text.contains('\0') {
        return SqlError::unsupported("a clause in this statement");
    }
    let text: String = text.chars().take(200).collect();
    SqlError::unsupported(format!("a clause in this statement: {text}"))
}

#[cfg(test)]
mod tests;
