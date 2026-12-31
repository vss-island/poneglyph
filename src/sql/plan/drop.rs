//! `DROP TABLE`, `DROP INDEX`, `DROP VIEW` and `DROP SEQUENCE`.

use sqlparser::ast::{ObjectType, Statement as Sql};

use super::schema::plan_drop_schemas;
use super::types::plan_drop_types;
use super::user::plan_drop_users;
use super::{Plan, relations_named};
use crate::sql::catalog::Catalog;
use crate::sql::error::SqlError;
use crate::sql::name::Name;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DropKind {
    Table,
    Index,
    View,
    Sequence,
}

/// Tables, indexes or views to drop. Whether they are there is only looked up when the statement runs.
#[derive(Clone, Debug)]
pub(crate) struct DropPlan {
    pub kind: DropKind,
    pub names: Vec<Name>,
    pub if_exists: bool,
    /// Also drops what depends on them.
    pub cascade: bool,
}

pub(super) fn plan_drop(sql: &Sql, catalog: &Catalog) -> Result<Plan, SqlError> {
    let Sql::Drop {
        object_type,
        if_exists,
        names,
        cascade,
        restrict,
        purge,
        temporary,
        table,
    } = sql
    else {
        unreachable!("this is only for DROP");
    };
    let has_more = *purge || *temporary || table.is_some();
    let is_user = matches!(object_type, ObjectType::Role | ObjectType::User);
    if is_user && !has_more && !*cascade && !*restrict {
        return plan_drop_users(names, *if_exists);
    }
    if *object_type == ObjectType::Type && !has_more {
        // Whatever depends on a type keeps it, also with CASCADE.
        return plan_drop_types(names, *if_exists, catalog);
    }
    if *object_type == ObjectType::Schema && !has_more {
        return plan_drop_schemas(names, *if_exists, *cascade);
    }
    let kind = match object_type {
        ObjectType::Table => DropKind::Table,
        ObjectType::Index => DropKind::Index,
        ObjectType::View => DropKind::View,
        ObjectType::Sequence => DropKind::Sequence,
        other => return Err(SqlError::unsupported(format!("DROP {other}"))),
    };
    if has_more {
        return Err(super::unsupported_clause(sql));
    }
    Ok(Plan::Drop(DropPlan {
        kind,
        names: relations_named(names, catalog)?,
        if_exists: *if_exists,
        cascade: *cascade,
    }))
}
