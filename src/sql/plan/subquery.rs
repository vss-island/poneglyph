//! Queries within other statements.

use std::collections::HashSet;
use std::sync::Arc;

use sqlparser::ast;

use super::query::plan_query;
use super::{Joined, OutputColumn, Select, SortKey};
use crate::sql::bind::Around;
use crate::sql::catalog::{Catalog, Column, Relation, Table};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::value::{Type, Value};

/// A query in an expression.
#[derive(Clone, Debug)]
pub(crate) struct Subquery {
    pub select: Select,
    pub kind: SubqueryKind,
    /// What it needs from the row around it. Its own expressions have [`Expr::Outer`] for these. Without any
    /// columns here, it runs once, before everything else.
    pub args: Vec<Expr>,
}

impl Subquery {
    /// Whether it can have another result for every row.
    pub fn is_dependent(&self) -> bool {
        self.args.iter().any(|arg| !arg.columns().is_empty())
    }
}

/// What an expression needs from a [`Subquery`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SubqueryKind {
    /// The value of its only row, or null if it has none.
    Value,
    /// Whether it has a row.
    Exists,
    /// The values of all rows, for `IN`.
    Set,
}

/// A query in FROM.
#[derive(Clone, Debug)]
pub(crate) struct Derived {
    /// What the query around it calls this. It is only for messages.
    pub name: String,
    pub columns: Vec<Column>,
    pub select: Select,
}

/// Resolves a query within another statement.
pub(in crate::sql) fn plan_subquery(
    query: &ast::Query,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
) -> Result<Select, SqlError> {
    if let Some(lock) = query.locks.first() {
        let what = format!("FOR {} in a subquery", lock.lock_type);
        return Err(SqlError::unsupported(what));
    }
    plan_query(query, catalog, params, around)
}

impl Derived {
    /// `names` are those of the first columns, if they get others.
    pub fn new(name: String, select: Select, names: Vec<String>) -> Result<Self, SqlError> {
        if names.len() > select.columns.len() {
            let message = format!(
                "table \"{name}\" has {} columns available but {} columns specified",
                select.columns.len(),
                names.len()
            );
            return Err(SqlError::new(code::BAD_REFERENCE, message));
        }
        let mut names = names.into_iter();
        let column = |c: &OutputColumn| Column::new(&names.next().unwrap_or(c.name.clone()), c.ty);
        Ok(Self {
            name,
            columns: select.columns.iter().map(column).collect(),
            select,
        })
    }

    /// The column of the table in the query that this column shows as it is. A condition on that one can be
    /// checked before anything is grouped or sorted.
    pub fn origin(&self, column: usize) -> Option<usize> {
        let select = &self.select;
        if select.limit.is_some() || select.offset.is_some() {
            return None;
        }
        let Expr::Column(index) = select.output.get(column)? else {
            return None;
        };
        match &select.grouping {
            None => Some(*index),
            Some(grouping) => match grouping.keys.get(*index)? {
                Expr::Column(index) => Some(*index),
                _ => None,
            },
        }
    }

    /// The query with those conditions of `filter` that can be checked in it. They have to be checked again
    /// outside, where the others are.
    pub fn with_conditions(&self, filter: Option<&Expr>) -> Select {
        let mut select = self.select.clone();
        let mut rest: Vec<_> = filter.into_iter().collect();
        while let Some(condition) = rest.pop() {
            if let Expr::And(a, b) = condition {
                rest.extend([&**b, &**a]);
                continue;
            }
            let has_origin = |column| self.origin(column).is_some();
            // What has no columns can be something random, which would be computed for other rows.
            if condition.columns().is_empty() || !condition.has_only(&has_origin) {
                continue;
            }
            let mut condition = condition.clone();
            condition.visit(&mut |e| {
                if let Expr::Column(index) = e {
                    *index = self.origin(*index).expect("it has one");
                }
            });
            if !condition.has(Expr::is_random) {
                select.add_condition(condition);
            }
        }
        select
    }
}

impl Select {
    /// Leaves out more rows of the tables.
    pub fn add_condition(&mut self, condition: Expr) {
        self.filter = Some(match self.filter.take() {
            None => condition,
            // What the query itself leaves out may be what the other condition fails for.
            Some(filter) => Expr::And(filter.into(), condition.into()),
        });
    }

    /// Calls `f` on every expression, also on what the subqueries need from the rows, but not on those of
    /// other queries within.
    pub fn visit(&mut self, mut f: impl FnMut(&mut Expr)) {
        if let Some(grouping) = &mut self.grouping {
            grouping.keys.iter_mut().for_each(&mut f);
            let args = grouping.aggregates.iter_mut();
            args.filter_map(|a| a.arg.as_mut()).for_each(&mut f);
        }
        let order = self.order.iter_mut().filter_map(|o| match &mut o.by {
            SortKey::Output(_) => None,
            SortKey::Expr(e) => Some(e),
        });
        self.output
            .iter_mut()
            .chain(&mut self.filter)
            .chain(&mut self.having)
            .chain(&mut self.limit)
            .chain(&mut self.offset)
            .chain(order)
            .for_each(&mut f);
        if let Some(joined) = &mut self.joined {
            joined.visit(&mut f);
        }
        let args = self.subqueries.iter_mut().flat_map(|s| &mut s.args);
        args.for_each(&mut f);
    }

    /// Calls `f` on every query within this one, but not on those within these.
    pub fn visit_inner(&mut self, mut f: impl FnMut(&mut Self)) {
        for relation in &mut self.tables {
            if let Relation::Query(query) = relation {
                f(&mut Arc::make_mut(query).select);
            }
        }
        for subquery in &mut self.subqueries {
            f(&mut subquery.select);
        }
    }

    /// Puts in the values of the row around this query.
    pub fn fill_outer(&mut self, values: &[Value]) {
        self.visit(|e| e.fill_outer(values));
        // For a query in FROM, it is the same row.
        for relation in &mut self.tables {
            if let Relation::Query(query) = relation {
                Arc::make_mut(query).select.fill_outer(values);
            }
        }
    }

    /// Every table that this reads, also in queries within.
    pub fn all_tables(&self) -> Vec<&Arc<Table>> {
        let mut seen = HashSet::new();
        let mut tables = Vec::new();
        let mut rest = vec![self];
        while let Some(select) = rest.pop() {
            for relation in &select.tables {
                match relation {
                    Relation::Table(table) if seen.insert(table.number) => tables.push(table),
                    Relation::Query(query) => rest.push(&query.select),
                    Relation::Table(_) | Relation::Schema(_) => {}
                }
            }
            rest.extend(select.subqueries.iter().map(|s| &s.select));
        }
        tables
    }
}

impl Joined {
    /// Calls `f` on every condition.
    pub fn visit(&mut self, f: &mut impl FnMut(&mut Expr)) {
        if let Self::Join {
            left, right, on, ..
        } = self
        {
            left.visit(f);
            right.visit(f);
            on.iter_mut().for_each(f);
        }
    }
}
