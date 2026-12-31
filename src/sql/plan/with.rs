//! `WITH`, which gives names to queries that the rest of a statement can read like tables.
//!
//! A query that is read once becomes a part of the one that reads it, as if it stood in FROM there. So conditions
//! can go into it. The others run once, before the query with the `WITH`, and their rows are kept.

use std::cell::Cell;
use std::ops::ControlFlow;
use std::rc::Rc;
use std::sync::Arc;

use sqlparser::ast::{self, CteAsMaterialized};

use super::recursive::{Step, plan_recursive};
use super::view::Views;
use super::{Derived, Select, plan_subquery};
use crate::sql::bind::{Around, name_of, split_name};
use crate::sql::catalog::{Catalog, Column, Relation};
use crate::sql::enums::Types;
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
    /// Of a query that reads its own rows.
    pub step: Option<Step>,
}

/// What the readers of a [`With`] know about it. Two are the same only if they are the same `Arc`.
#[derive(Debug)]
pub(crate) struct Named {
    pub name: String,
    pub columns: Vec<Column>,
    /// Not if it is a change without `RETURNING`.
    pub has_rows: bool,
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
    /// The types that somebody has made, as this query names them.
    pub types: &'a Types,
    /// From `WITH`. The last one with a name counts.
    with: Vec<(String, Relation)>,
    pub(super) views: Views<'a>,
    /// How much all `GROUPING SETS` of the statement take so far, see [`Self::take_for_sets`].
    pub(super) for_sets: Rc<Cell<usize>>,
}

impl<'a> Tables<'a> {
    pub fn new(catalog: &'a Catalog) -> Self {
        Self {
            catalog,
            types: &catalog.types,
            with: Vec::new(),
            views: Views::default(),
            for_sets: Rc::default(),
        }
    }

    /// Must be called with how many keys the sets of a query have together, and with how many branches a `GROUPING` gets. A
    /// short text can ask for more of them than fit into the memory.
    pub fn take_for_sets(&self, count: usize) -> Result<(), SqlError> {
        self.check_for_sets(count)?;
        self.for_sets.set(self.for_sets.get() + count);
        Ok(())
    }

    /// Whether so many are still possible.
    pub fn check_for_sets(&self, count: usize) -> Result<(), SqlError> {
        const MOST: usize = 500_000;
        let all = self.for_sets.get().saturating_add(count);
        if all > MOST {
            let message = "the grouping sets in this statement are too many";
            return Err(SqlError::new(code::TOO_COMPLEX, message));
        }
        Ok(())
    }

    /// The same with one more.
    pub fn and(&self, name: String, relation: Relation) -> Self {
        let mut tables = self.clone();
        tables.with.push((name, relation));
        tables
    }

    pub fn find(&self, schema: Option<&str>, name: &str) -> Result<Relation, SqlError> {
        let mut with = self.with.iter().rev();
        match with.find(|(n, _)| schema.is_none() && n == name) {
            Some((_, Relation::With(reader))) if !reader.of.has_rows => {
                let message = format!("WITH query \"{name}\" does not have a RETURNING clause");
                Err(SqlError::new(code::UNSUPPORTED, message))
            }
            Some((_, relation)) => Ok(relation.clone()),
            None => self.find_lasting(schema, name),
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
    let mut tables = tables.clone();
    let mut kept: Vec<With> = Vec::new();
    let all_uses = count_uses(with, count);
    for (index, (cte, count)) in with.cte_tables.iter().zip(all_uses).enumerate() {
        let (name, columns) = check_name(with, index)?;
        let (mut query, step) = plan_one(with, index, (&name, columns), &tables, params, around)?;

        if count == 0 {
            // Nobody would see its rows. It and the others that name it only have to be checked.
            tables.with.push((name, Relation::Query(Arc::new(query))));
            continue;
        }
        let select = &mut query.select;
        // The one that reads it can be in another query, where the row around it is another one, or run for many
        // rows.
        let runs_once = count > 1
            || step.is_some()
            || cte.materialized == Some(CteAsMaterialized::Materialized)
            || select.needs_outer()
            || select.is_random()
            || select.depth() > MAX_NESTED;
        let relation = if runs_once {
            let result = Arc::new(Named {
                name: name.clone(),
                columns: query.columns,
                has_rows: true,
            });
            kept.push(With {
                result: result.clone(),
                select: query.select,
                step,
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

/// How often each query in a `WITH` is read. `count` tells it for the rest of the statement.
pub(super) fn count_uses(with: &ast::With, count: impl Fn(&str) -> usize) -> Vec<usize> {
    // Only what is read itself counts as a reader, so this begins with the last. What changes rows always runs.
    let mut all_uses = vec![0; with.cte_tables.len()];
    for (index, cte) in with.cte_tables.iter().enumerate().rev() {
        let name = name_of(&cte.alias.name);
        let later = with.cte_tables.iter().zip(&all_uses).skip(index + 1);
        let later = later.filter(|(cte, count)| **count > 0 || changes_rows(&cte.query));
        all_uses[index] = later
            .map(|(cte, _)| uses(&*cte.query, &name))
            .sum::<usize>()
            + count(&name);
    }
    all_uses
}

/// Whether a query in `WITH` is an INSERT, UPDATE or DELETE.
pub(super) fn changes_rows(query: &ast::Query) -> bool {
    use ast::SetExpr::{Delete, Insert, Update};
    matches!(&*query.body, Insert(_) | Update(_) | Delete(_))
}

/// The name of a query in `WITH`, and the names that its first columns get.
pub(super) fn check_name(
    with: &ast::With,
    index: usize,
) -> Result<(String, Vec<String>), SqlError> {
    let cte = &with.cte_tables[index];
    let ast::TableAlias { columns, at, .. } = &cte.alias;
    if cte.from.is_some() || at.is_some() || columns.iter().any(|c| c.data_type.is_some()) {
        return Err(super::unsupported_clause(cte));
    }
    let name = name_of(&cte.alias.name);
    let mut before = with.cte_tables[..index].iter();
    if before.any(|cte| name_of(&cte.alias.name) == name) {
        let message = format!("WITH query name \"{name}\" specified more than once");
        return Err(SqlError::new(code::DUPLICATE_ALIAS, message));
    }
    let columns = columns.iter().map(|c| name_of(&c.name)).collect();
    if with.recursive {
        let mut later = with.cte_tables[index + 1..].iter();
        let later = later.find(|c| uses(&*cte.query, &name_of(&c.alias.name)) > 0);
        if let Some(later) = later {
            let what = format!(
                "a query in WITH RECURSIVE that reads {}, a later one",
                later.alias.name
            );
            return Err(SqlError::unsupported(what).hint("Put it after that one."));
        }
    }
    Ok((name, columns))
}

/// Resolves one of the queries in `WITH`.
pub(super) fn plan_one(
    with: &ast::With,
    index: usize,
    (name, columns): (&str, Vec<String>),
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
) -> Result<(Derived, Option<Step>), SqlError> {
    let query = &with.cte_tables[index].query;
    if with.recursive && uses(&**query, name) > 0 {
        let (query, step) = plan_recursive(query, name, columns, tables, params, around)?;
        return Ok((query, Some(step)));
    }
    let select = plan_subquery(query, tables, params, around)?;
    Ok((Derived::new(name.into(), select, columns)?, None))
}

/// How often a part of a statement names a table, without where a `WITH` within it gives the name to something else.
pub(super) fn uses(part: &impl ast::Visit, name: &str) -> usize {
    let mut uses = Uses {
        name,
        count: 0,
        hidden_by: Vec::new(),
    };
    let _ = part.visit(&mut uses);
    uses.count
}

struct Uses<'a> {
    name: &'a str,
    count: usize,
    /// For each query around this place, whether its `WITH` has the name.
    hidden_by: Vec<bool>,
}

impl ast::Visitor for Uses<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
        let names = query.with.iter().flat_map(|with| &with.cte_tables);
        let hides = |cte: &ast::Cte| name_of(&cte.alias.name) == self.name;
        let first = names.clone().position(hides);
        if let Some(first) = first
            && !self.hidden_by.contains(&true)
        {
            // These don't know the new one yet, unless the queries know each other.
            let is_known = query.with.as_ref().is_some_and(|with| with.recursive);
            let before = names.take(if is_known { 0 } else { first + 1 });
            self.count += before
                .map(|cte| uses(&*cte.query, self.name))
                .sum::<usize>();
        }
        self.hidden_by.push(first.is_some());
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
        self.hidden_by.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, found: &ast::ObjectName) -> ControlFlow<()> {
        if !self.hidden_by.contains(&true)
            && let Ok((None, found)) = split_name(found)
            && found == self.name
        {
            self.count += 1;
        }
        ControlFlow::Continue(())
    }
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

    /// Whether this or a query within reads a query of a `WITH` outside that hasn't run yet, except for these.
    pub fn waits_for_with(&mut self, known: impl Into<Vec<Arc<Named>>>) -> bool {
        self.waits_for_others(&mut known.into())
    }

    fn waits_for_others(&mut self, own: &mut Vec<Arc<Named>>) -> bool {
        let before = own.len();
        for with in &self.with {
            own.push(with.result.clone());
            own.extend(with.step.iter().map(|step| step.last.clone()));
        }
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
