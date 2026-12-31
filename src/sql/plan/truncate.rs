//! `TRUNCATE`.

use sqlparser::ast::{CascadeOption, Statement as Sql, TruncateIdentityOption};

use super::{Plan, relation_named};
use crate::sql::catalog::Catalog;
use crate::sql::error::SqlError;
use crate::sql::name::Name;

/// Tables to empty. Whether they are there is only looked up when the statement runs.
#[derive(Clone, Debug)]
pub(crate) struct TruncatePlan {
    pub names: Vec<Name>,
    /// Lets their numbered columns begin again.
    pub restarts: bool,
    /// Also empties the tables that refer to them.
    pub cascade: bool,
}

pub(super) fn plan_truncate(sql: &Sql, catalog: &Catalog) -> Result<Plan, SqlError> {
    let Sql::Truncate(truncate) = sql else {
        unreachable!("this is only for TRUNCATE");
    };
    let is_other =
        truncate.if_exists || truncate.partitions.is_some() || truncate.on_cluster.is_some();
    if is_other {
        return Err(super::unsupported_clause(sql));
    }
    // No table has others below it, so ONLY and * change nothing.
    let names = truncate
        .table_names
        .iter()
        .map(|t| relation_named(&t.name, catalog));
    Ok(Plan::Truncate(TruncatePlan {
        names: names.collect::<Result<_, _>>()?,
        restarts: truncate.identity == Some(TruncateIdentityOption::Restart),
        cascade: truncate.cascade == Some(CascadeOption::Cascade),
    }))
}
