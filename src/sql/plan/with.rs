//! `WITH`, which gives names to queries that the rest of a statement can read like tables.
//!
//! A query that is read once becomes a part of the one that reads it, as if it stood in FROM there. So conditions
//! can go into it. The others run once, before the query with the `WITH`, and their rows are kept.

use std::ops::ControlFlow;
use std::sync::Arc;

use sqlparser::ast::{self, CteAsMaterialized};

use super::{Derived, Select, plan_subquery};
use crate::sql::bind::{Around, name_of, split_name};
use crate::sql::catalog::{Catalog, Column, Relation};
use crate::sql::error::{SqlError, code};
use crate::sql::memory::Reserved;
use crate::sql::value::{Type, Value};

/// With more queries than this within each other, one in `WITH` isn't put into another one, because running a
/// query within others takes stack space for each.
const MAX_NESTED: usize = 8;

/// A query in `WITH` that runs once.
#[derive(Clone, Debug)]
pub(crate) struct With {
    pub result: Arc<Named>,
    pub select: Select,
}

/// What the readers of a [`With`] know about it. Two are the same only if they are the same `Arc`.
#[derive(Debug)]
pub(crate) struct Named {
    pub name: String,
    pub columns: Vec<Column>,
}

/// The place in FROM of a query in `WITH` that runs once.
#[derive(Clone, Debug)]
pub(crate) struct Reader {
    pub of: Arc<Named>,
    /// `None` until the query has run.
    pub rows: Option<Arc<Kept>>,
}

/// The rows of a [`With`].
#[derive(Debug)]
pub(crate) struct Kept {
    /// Postgres runs the query only when somebody reads it. So it matters only then that it has failed.
    pub rows: Result<Vec<Vec<Value>>, SqlError>,
    pub _memory: Option<Reserved>,
}

/// The names that stand for a table at some place in a statement.
#[derive(Clone)]
pub(crate) struct Tables<'a> {
    /// What there is without `WITH`. Only these can be changed.
    pub catalog: &'a Catalog,
    /// From `WITH`. The last one with a name counts.
    with: Vec<(String, Relation)>,
}

impl<'a> Tables<'a> {
    pub fn new(catalog: &'a Catalog) -> Self {
        Self {
            catalog,
            with: Vec::new(),
        }
    }

    pub fn find(&self, schema: Option<&str>, name: &str) -> Result<Relation, SqlError> {
        let mut with = self.with.iter().rev();
        match with.find(|(n, _)| schema.is_none() && n == name) {
            Some((_, relation)) => Ok(relation.clone()),
            None => self.catalog.find(schema, name),
        }
    }
}

/// Resolves the queries in `WITH`. Returns the tables for the rest of the statement, and what has to run before it.
/// `count` tells how often the rest names a table.
pub(super) fn plan_with<'a>(
    with: &ast::With,
    count: impl Fn(&str) -> usize,
    tables: &Tables<'a>,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
) -> Result<(Tables<'a>, Vec<With>), SqlError> {
    if with.recursive {
        return Err(SqlError::unsupported("WITH RECURSIVE"));
    }
    let mut tables = tables.clone();
    let mut kept: Vec<With> = Vec::new();
    let mut names: Vec<String> = Vec::new();
    for (index, cte) in with.cte_tables.iter().enumerate() {
        let ast::TableAlias { columns, at, .. } = &cte.alias;
        if cte.from.is_some() || at.is_some() || columns.iter().any(|c| c.data_type.is_some()) {
            return Err(super::unsupported_clause(cte));
        }
        let name = name_of(&cte.alias.name);
        if names.contains(&name) {
            let message = format!("WITH query name \"{name}\" specified more than once");
            return Err(SqlError::new(code::DUPLICATE_ALIAS, message));
        }
        names.push(name.clone());
        let select = plan_subquery(&cte.query, &tables, params, around)?;
        let columns = columns.iter().map(|c| name_of(&c.name)).collect();
        let mut query = Derived::new(name.clone(), select, columns)?;

        let later = with.cte_tables[index + 1..].iter();
        let uses = later.map(|cte| uses(&*cte.query, &name)).sum::<usize>() + count(&name);
        if uses == 0 {
            continue; // Nobody would see its rows. It only had to be checked.
        }
        let select = &mut query.select;
        // The one that reads it can be in another query, where the row around it is another one, or run for many
        // rows.
        let runs_once = uses > 1
            || cte.materialized == Some(CteAsMaterialized::Materialized)
            || select.needs_outer()
            || select.is_random()
            || select.depth() > MAX_NESTED;
        let relation = if runs_once {
            let result = Arc::new(Named {
                name: name.clone(),
                columns: query.columns,
            });
            kept.push(With {
                result: result.clone(),
                select: query.select,
            });
            Relation::With(Reader {
                of: result,
                rows: None,
            })
        } else {
            Relation::Query(Arc::new(query))
        };
        tables.with.push((name, relation));
    }
    Ok((tables, kept))
}

/// How often a part of a statement names a table, or more if some of these mean another one.
pub(super) fn uses(part: &impl ast::Visit, name: &str) -> usize {
    let mut count = 0;
    let _ = ast::visit_relations(part, |found| {
        if let Ok((None, found)) = split_name(found)
            && found == name
        {
            count += 1;
        }
        ControlFlow::<()>::Continue(())
    });
    count
}

impl Select {
    /// Puts in the rows of a query in `WITH`, wherever this or a query within reads it.
    pub fn fill_with(&mut self, name: &Arc<Named>, rows: &Arc<Kept>) {
        for relation in &mut self.tables {
            if let Relation::With(reader) = relation
                && Arc::ptr_eq(&reader.of, name)
            {
                reader.rows = Some(rows.clone());
            }
        }
        self.visit_inner(|select| select.fill_with(name, rows));
    }

    /// Whether this or a query within reads a query of a `WITH` outside that hasn't run yet.
    pub fn waits_for_with(&mut self) -> bool {
        self.waits_for_others(&mut Vec::new())
    }

    fn waits_for_others(&mut self, own: &mut Vec<Arc<Named>>) -> bool {
        let before = own.len();
        own.extend(self.with.iter().map(|with| with.result.clone()));
        let mut waits = self.tables.iter().any(|relation| match relation {
            Relation::With(Reader { of, rows: None }) => !own.iter().any(|n| Arc::ptr_eq(n, of)),
            _ => false,
        });
        self.visit_inner(|select| waits |= select.waits_for_others(own));
        own.truncate(before);
        waits
    }

    /// How many queries are within each other at most, with this one.
    fn depth(&mut self) -> usize {
        let mut deepest = 0;
        self.visit_inner(|select| deepest = deepest.max(select.depth()));
        1 + deepest
    }
}
