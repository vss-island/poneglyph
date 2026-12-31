//! Statements with an INSERT, UPDATE or DELETE in their `WITH`.

use std::sync::Arc;

use sqlparser::ast;

use super::locks::about_inner_lock;
use super::query::{Untyped, plan_for_update, plan_query};
use super::with::{changes_rows, check_name, count_uses, plan_one, uses};
use super::{
    Derived, Kept, Named, Plan, Reader, Select, Tables, With, plan_write, unsupported_clause,
};
use crate::sql::bind::is_varchar;
use crate::sql::catalog::{Catalog, Column, Relation};
use crate::sql::error::{SqlError, code};
use crate::sql::value::{Type, Value};

/// Such a statement. All of its parts read the rows as they were before it.
#[derive(Clone, Debug)]
pub(crate) struct WithChanges {
    /// They run in this order. Each can read the rows of those before it.
    pub parts: Vec<(Arc<Named>, Plan)>,
    /// The statement after the `WITH`.
    pub last: Plan,
    /// Whether all of this stands for a `MERGE`.
    pub is_merge: bool,
}

/// Whether a query in `WITH` is a part of its own, because it changes rows or keeps others from changing them.
fn is_part(query: &ast::Query) -> bool {
    changes_rows(query) || !query.locks.is_empty()
}

/// Whether a statement is for [`plan_with_changes`].
pub(super) fn has_changes(query: &ast::Query) -> bool {
    let with = query.with.iter().flat_map(|with| &with.cte_tables);
    with.into_iter().any(|cte| is_part(&cte.query))
}

pub(super) fn plan_with_changes(
    query: &ast::Query,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
    is_merge: bool,
) -> Result<Plan, SqlError> {
    let mut rest = query.clone();
    let Some(with) = rest.with.take() else {
        return Err(unsupported_clause(query));
    };
    let mut tables = Tables::new(catalog);
    let mut parts = Vec::new();
    let all_uses = count_uses(&with, |name| uses(&rest, name));
    for (index, (cte, count)) in with.cte_tables.iter().zip(all_uses).enumerate() {
        let (name, names) = check_name(&with, index)?;
        let (named, plan) = if is_part(&cte.query) {
            let plan = match changes_rows(&cte.query) {
                true => plan_changing(&cte.query, &tables, params)?,
                false => plan_for_update(&cte.query, false, &tables, params)
                    .map_err(|e| about_inner_lock(&name, e))?,
            };
            let columns = plan.columns();
            let has_rows = columns.is_some();
            // Only to name the columns.
            let rows = Select::of_columns(columns.unwrap_or_default());
            let columns = Derived::new(name.clone(), rows, names)?.columns;
            (named(&name, columns, has_rows), plan)
        } else {
            let (derived, step) = plan_one(
                &with,
                index,
                (&name, names),
                &tables,
                params,
                &mut Vec::new(),
            )?;
            let named = named(&name, derived.columns, true);
            let shown = Select {
                with: vec![With {
                    result: named.clone(),
                    select: derived.select,
                    step,
                }],
                tables: vec![reader(&named)],
                ..Select::of_columns(columns_of(&named))
            };
            (named, Plan::Select(Arc::new(shown)))
        };
        tables = tables.and(name, reader(&named));
        // What nobody reads only had to be checked.
        if count > 0 || changes_rows(&cte.query) {
            parts.push((named, plan));
        }
    }
    let mut last = if changes_rows(&rest) {
        plan_changing(&rest, &tables, params)?.showing_names()
    } else if rest.locks.is_empty() {
        let mut select = plan_query(&rest, &tables, params, &mut Vec::new(), Untyped::Gets(&[]))?;
        select.show_names();
        Plan::Select(Arc::new(select))
    } else {
        plan_for_update(&rest, true, &tables, params)?
    };
    if is_merge {
        for plan in parts.iter_mut().map(|(_, plan)| plan).chain([&mut last]) {
            plan.be_part_of_merge()?;
        }
    }
    Ok(Plan::WithChanges(Arc::new(WithChanges {
        parts,
        last,
        is_merge,
    })))
}

/// Resolves an INSERT, UPDATE or DELETE that the parser has taken for a query.
pub(super) fn plan_changing(
    query: &ast::Query,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    use ast::SetExpr::{Delete, Insert, Update};
    let (Insert(change) | Update(change) | Delete(change)) = &*query.body else {
        return Err(unsupported_clause(query));
    };
    if has_changes(query) {
        let message = "WITH clause containing a data-modifying statement must be at the top level";
        return Err(SqlError::new(code::UNSUPPORTED, message));
    }
    let mut blank = super::blank_query("SELECT 1");
    blank.with.clone_from(&query.with);
    blank.body.clone_from(&query.body);
    if blank != *query {
        return Err(unsupported_clause(query));
    }
    plan_write(change, query.with.as_ref(), tables, params)
}

fn named(name: &str, columns: Vec<Column>, has_rows: bool) -> Arc<Named> {
    Arc::new(Named {
        name: name.into(),
        columns,
        has_rows,
    })
}

fn reader(named: &Arc<Named>) -> Relation {
    Relation::With(Reader {
        of: named.clone(),
        rows: None,
    })
}

fn columns_of(named: &Named) -> Vec<super::OutputColumn> {
    let column = |c: &Column| super::OutputColumn {
        name: c.name.clone(),
        ty: c.ty,
        is_varchar: is_varchar(c),
    };
    named.columns.iter().map(column).collect()
}

impl Plan {
    fn be_part_of_merge(&mut self) -> Result<(), SqlError> {
        match self {
            Self::Change(change) => {
                let change = Arc::make_mut(change);
                change.is_merge = true;
                // So that it finds a row as often as there are others for it.
                change.rows.distinct_on = 0;
            }
            Self::Insert(insert) => {
                // Its values are the output of a query, which could have more than they can.
                let Some(Relation::Query(values)) = insert.query.tables.first() else {
                    return Ok(());
                };
                let (code, what) = match (&values.select.grouping, &values.select.tables[..]) {
                    (Some(_), _) => (code::GROUPING, "aggregate functions"),
                    (_, [Relation::Windowed(windowed), ..]) if windowed.calls.is_empty() => {
                        (code::UNSUPPORTED, "set-returning functions")
                    }
                    (_, [Relation::Windowed(_), ..]) => (code::WINDOWING, "window functions"),
                    _ => return Ok(()),
                };
                let message = format!("{what} are not allowed in VALUES");
                return Err(SqlError::new(code, message));
            }
            _ => (),
        }
        Ok(())
    }

    /// The same with the rows of the parts before it, and with the time of the whole statement.
    pub fn with_rows(&self, before: &[(Arc<Named>, Arc<Kept>)], time: &Value) -> Self {
        let fill = |select: &mut Select| {
            select.fill_statement_time(time);
            for (named, rows) in before {
                select.fill_with(named, rows);
            }
        };
        let mut plan = self.clone();
        match &mut plan {
            Self::Select(select) => fill(Arc::make_mut(select)),
            Self::SelectForUpdate(select) => fill(&mut Arc::make_mut(select).rows),
            Self::Insert(insert) => fill(&mut Arc::make_mut(insert).query),
            Self::Change(change) => fill(&mut Arc::make_mut(change).rows),
            _ => {}
        }
        plan
    }
}
