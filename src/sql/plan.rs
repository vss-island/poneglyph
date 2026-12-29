//! Turns the text of a statement into a plan, with every name and type resolved.
//!
//! The parser accepts far more SQL than Poneglyph runs, and a clause that was silently ignored would
//! give wrong results. So each statement is rebuilt from only the parts that are understood, and
//! compared with the original.

use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlparser::ast::{self, Statement as Sql};

pub(crate) use alter::{AlterPlan, Altered, Constraint, Unchecked};
use alter::{plan_alter_index, plan_alter_table};
pub(crate) use check::check_condition;
use create_table::plan_create_table;
use drop::plan_drop;
pub(crate) use drop::{DropKind, DropPlan};
pub(crate) use index::IndexPlan;
use index::plan_create_index;
pub(crate) use parse::{backup, parse};
use query::{plan_for_update, plan_query};
pub(crate) use reference::NewReference;
use settings::{no_setting, plan_set, setting, transaction_modes};
pub(super) use subquery::plan_subquery;
pub(crate) use subquery::{Derived, Subquery, SubqueryKind};
use write::{plan_delete, plan_insert, plan_update};

use super::bind::{Aggregate, name_of, split_name};
use super::catalog::{Catalog, Relation, Table};
use super::error::SqlError;
use super::expr::Expr;
use super::value::Type;
use crate::numbers::TableNumber;
use crate::shard::MAX_TRANSACTION;

mod alter;
mod check;
mod create_table;
mod drop;
mod from;
mod index;
mod parse;
mod query;
mod reference;
mod settings;
mod subquery;
mod write;

#[derive(Clone, Debug)]
pub(crate) enum Plan {
    Select(Arc<Select>),
    SelectForUpdate(Arc<SelectForUpdate>),
    Insert(Arc<Insert>),
    Change(Arc<Change>),
    CreateTable {
        /// Without its references.
        table: Arc<Table>,
        references: Vec<NewReference>,
        uniques: Vec<NewUnique>,
        if_not_exists: bool,
    },
    CreateIndex(IndexPlan),
    Drop(DropPlan),
    Alter(AlterPlan),
    Begin {
        read_only: bool,
    },
    Commit,
    Rollback,
    /// Commands such as `SET` that are accepted and change nothing. Holds the command's name.
    Accepted(&'static str),
    SetTransaction {
        read_only: Option<bool>,
    },
    Show {
        name: String,
        value: String,
    },
    /// Makes a backup in this folder of the server.
    Backup(PathBuf),
}

/// `SELECT … FOR UPDATE` or `FOR SHARE`, whose rows must not change until the commit.
#[derive(Clone, Debug)]
pub(crate) struct SelectForUpdate {
    pub table: Arc<Table>,
    /// After the columns that the client gets, its output has those of the primary key and the posting time.
    pub rows: Select,
    pub columns: Vec<OutputColumn>,
}

/// A column of a result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputColumn {
    pub name: String,
    pub ty: Type,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Select {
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
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
    /// The subqueries in all of these expressions. They are replaced by their results before a shard gets
    /// the rest.
    #[serde(skip)]
    pub subqueries: Vec<Subquery>,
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
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GroupPlan {
    pub keys: Vec<Expr>,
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
    /// One expression for each column of the table.
    pub rows: Vec<Vec<Expr>>,
    pub on_conflict: OnConflict,
    pub returning: Option<Returning>,
    pub subqueries: Vec<Subquery>,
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

/// A new `UNIQUE` constraint.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NewUnique {
    pub name: Option<String>,
    pub columns: Vec<usize>,
}

/// More rows than a transaction has room for if it changes or deletes them. Each one takes at least 13
/// bytes and its key, see `Write::encoded_len`.
pub(crate) const MAX_CHANGED: usize = MAX_TRANSACTION / 14;

/// An UPDATE or DELETE.
#[derive(Clone, Debug)]
pub(crate) struct Change {
    pub table: Arc<Table>,
    /// Finds the rows. Its output has all columns, the posting time, and the new values of the
    /// columns in `set`. Its subqueries are also those of `returning`.
    pub rows: Select,
    /// The columns that UPDATE sets, or `None` for DELETE.
    pub set: Option<Vec<usize>>,
    pub returning: Option<Returning>,
}

impl Change {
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

/// Resolves one statement. `params` starts with the types that the client gave, and gets the rest.
pub(crate) fn plan(
    sql: &Sql,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    // Commands of psql such as \d ask for tables of Postgres itself, in complicated queries. Tell
    // the user about the tables instead of the first clause that isn't supported.
    let system_table = ast::visit_relations(sql, |name| match split_name(name) {
        Ok((schema, name))
            if schema.as_deref() == Some("pg_catalog") || name.starts_with("pg_") =>
        {
            match catalog.find(schema.as_deref(), &name) {
                Ok(_) => ControlFlow::Continue(()),
                Err(e) => ControlFlow::Break(e),
            }
        }
        _ => ControlFlow::Continue(()),
    });
    if let ControlFlow::Break(e) = system_table {
        return Err(e);
    }
    match sql {
        Sql::Query(query) if query.locks.is_empty() => Ok(Plan::Select(Arc::new(plan_query(
            query,
            catalog,
            params,
            &mut Vec::new(),
        )?))),
        Sql::Query(query) => plan_for_update(query, catalog, params),
        Sql::Insert(insert) => Ok(Plan::Insert(Arc::new(plan_insert(
            insert, catalog, params,
        )?))),
        Sql::CreateTable(create) => plan_create_table(create),
        Sql::CreateIndex(create) => plan_create_index(create),
        Sql::Update(update) => Ok(Plan::Change(Arc::new(plan_update(
            update, catalog, params,
        )?))),
        Sql::Delete(delete) => Ok(Plan::Change(Arc::new(plan_delete(
            delete, catalog, params,
        )?))),
        Sql::Truncate { .. } => Err(SqlError::unsupported("TRUNCATE").hint("Use DELETE.")),
        Sql::Drop { .. } => plan_drop(sql),
        Sql::AlterTable(alter) => plan_alter_table(alter),
        Sql::AlterIndex { name, operation } => plan_alter_index(name, operation),
        Sql::StartTransaction {
            modes,
            modifier: None,
            statements,
            exception: None,
            has_end_keyword: false,
            ..
        } if statements.is_empty() => Ok(Plan::Begin {
            read_only: transaction_modes(modes)?.unwrap_or(false),
        }),
        Sql::Commit {
            chain: false,
            modifier: None,
            ..
        } => Ok(Plan::Commit),
        Sql::Rollback {
            chain: false,
            savepoint: None,
        } => Ok(Plan::Rollback),
        Sql::Savepoint { .. }
        | Sql::ReleaseSavepoint { .. }
        | Sql::Rollback {
            savepoint: Some(_), ..
        } => Err(SqlError::unsupported("SAVEPOINT")),
        Sql::Set(set) => plan_set(set),
        // Settings never change. Prepared statements stay, which does no harm, because preparing
        // one with the same name replaces it.
        Sql::Reset(_) => Ok(Plan::Accepted("RESET")),
        Sql::Discard { .. } => Ok(Plan::Accepted("DISCARD ALL")),
        Sql::Deallocate { .. } => Ok(Plan::Accepted("DEALLOCATE")),
        // There are no cursors and no notifications, so this has nothing to do. Connection pools send it.
        Sql::Close {
            cursor: ast::CloseCursor::All,
        } => Ok(Plan::Accepted("CLOSE CURSOR ALL")),
        Sql::UNLISTEN { .. } => Ok(Plan::Accepted("UNLISTEN")),
        Sql::ShowVariable { variable } => {
            let name: Vec<_> = variable.iter().map(name_of).collect();
            let name = match name.join("_").as_str() {
                "time_zone" => "timezone".into(),
                name => name.to_string(),
            };
            match setting(&name) {
                Some(value) => Ok(Plan::Show {
                    name,
                    value: value.into(),
                }),
                None => Err(no_setting(&name)),
            }
        }
        _ => {
            let text = sql.to_string();
            let words = text.split_whitespace().take(2).collect::<Vec<_>>();
            Err(SqlError::unsupported(words.join(" ")))
        }
    }
}

/// Parses a statement to fill with the parts that are understood.
fn blank_query(sql: &str) -> ast::Query {
    match parse(sql).map(|mut s| s.pop()) {
        Ok(Some(Sql::Query(query))) => *query,
        other => unreachable!("{other:?}"),
    }
}

fn unsupported_clause(statement: &impl std::fmt::Display) -> SqlError {
    let text: String = statement.to_string().chars().take(200).collect();
    SqlError::unsupported(format!("a clause in this statement: {text}"))
}

#[cfg(test)]
mod tests;
