//! Queries within other statements.

use std::collections::HashSet;
use std::sync::Arc;

use sqlparser::ast;

use super::create_table_as::limit_of;
use super::query::{Untyped, plan_query};
use super::{GroupPlan, Joined, Order, OutputColumn, Select, SortKey, Tables};
use crate::sql::bind::{Aggregate, Around};
use crate::sql::catalog::{Column, Relation, Table};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::name::Name;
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
    /// The same with an [`Expr::Row`] as the value.
    Rows,
    /// The same in their order, for `ARRAY`.
    Array,
    /// All rows in their order, as arrays with items of different types. [`SetFunction::Field`] makes a table of them.
    ///
    /// [`SetFunction::Field`]: super::SetFunction::Field
    Table,
}

/// A query in FROM.
#[derive(Clone, Debug)]
pub(crate) struct Derived {
    /// What the query around it calls this. It is only for messages.
    pub name: String,
    /// The view that it is.
    pub view: Option<Name>,
    pub columns: Vec<Column>,
    pub select: Select,
}

/// Resolves a query within another statement.
pub(in crate::sql) fn plan_subquery(
    query: &ast::Query,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
) -> Result<Select, SqlError> {
    plan_source(query, tables, params, around, &[])
}

/// The same for a query whose rows go into columns of these types, see [`plan_query`].
pub(super) fn plan_source(
    query: &ast::Query,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
    types: &[Type],
) -> Result<Select, SqlError> {
    if let Some(lock) = query.locks.first() {
        let what = format!("FOR {} in a subquery", lock.lock_type);
        return Err(SqlError::unsupported(what));
    }
    plan_query(query, tables, params, around, Untyped::Gets(types))
}

impl GroupPlan {
    /// Whether the groups of all sets have this key, if there are several.
    fn has_everywhere(&self, key: usize) -> bool {
        self.sets.iter().all(|set| set.contains(&key))
    }
}

/// What the readers of a query see. A comparison with a `char(n)` needs to know what is a `varchar`, so they have limits.
pub(super) fn columns_of(select: &Select) -> Vec<Column> {
    let columns = select.columns.iter().enumerate();
    let columns = columns.map(|(index, c)| Column {
        limit: limit_of(select, index),
        ..Column::new(&c.name, c.ty)
    });
    columns.collect()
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
        let mut columns = columns_of(&select);
        for (column, name) in columns.iter_mut().zip(names) {
            column.name = name;
        }
        Ok(Self {
            name,
            view: None,
            columns,
            select,
        })
    }
}

impl Select {
    /// A query that shows the rows of this one as they are.
    pub fn within(self, name: &str) -> Result<Self, SqlError> {
        let columns = self.columns.clone();
        let derived = Derived::new(name.into(), self, Vec::new())?;
        Ok(Self {
            tables: vec![Relation::Query(Arc::new(derived))],
            ..Self::of_columns(columns)
        })
    }

    /// Shows all columns of a table, which is still missing.
    pub fn of_columns(columns: Vec<OutputColumn>) -> Self {
        Self {
            with: Vec::new(),
            tables: Vec::new(),
            joined: None,
            filter: None,
            grouping: None,
            having: None,
            output: (0..columns.len()).map(Expr::Column).collect(),
            columns,
            order: Vec::new(),
            distinct_on: 0,
            limit: None,
            offset: None,
            subqueries: Vec::new(),
            first_of_each: None,
        }
    }

    /// The column of the table that this column of the result shows as it is. A condition on that one can be
    /// checked before anything is grouped or sorted.
    pub fn origin(&self, column: usize) -> Option<usize> {
        if self.limit.is_some() || self.offset.is_some() {
            return None;
        }
        let Expr::Column(index) = self.output.get(column)? else {
            return None;
        };
        // Another condition would change which row is the first. Equal numbers can look different.
        let decides = |o: &Order| match &o.by {
            SortKey::Output(by) => matches!(self.output[*by], Expr::Column(i) if i == *index),
            SortKey::Expr(by) => matches!(by, Expr::Column(i) if i == index),
        };
        if self.distinct_on > 0
            && (self.columns[column].ty.has_equal_forms()
                || !self.order[..self.distinct_on].iter().any(decides))
        {
            return None;
        }
        match &self.grouping {
            None => Some(*index),
            // The rows of a set without this key have a null there.
            Some(grouping) if !grouping.has_everywhere(*index) => None,
            Some(grouping) => match grouping.keys.get(*index)? {
                Expr::Column(index) => Some(*index),
                _ => None,
            },
        }
    }

    /// Adds those conditions on the result that can be checked in this query. They have to be checked again
    /// outside, where the others are.
    ///
    /// A condition that can fail, such as `text::int = 1`, must not see a row that something else leaves out: its message would
    /// show a value to somebody who may only read a view without that row. So it is only added if the other conditions here
    /// are checked before it.
    pub fn add_conditions(&mut self, filter: Option<&Expr>) {
        let is_last = self.joined.is_none() && self.subqueries.is_empty() && self.having.is_none();
        self.add_conditions_if(filter, is_last);
    }

    /// The same, but only those that can't fail unless `can_fail`.
    pub fn add_conditions_if(&mut self, filter: Option<&Expr>, mut can_fail: bool) {
        let mut rest: Vec<_> = filter.into_iter().collect();
        while let Some(condition) = rest.pop() {
            if let Expr::And(a, b) = condition {
                rest.extend([&**b, &**a]);
                continue;
            }
            let has_origin = |column| self.origin(column).is_some();
            // What has no columns can be something random, which would be computed for other rows.
            if condition.columns().is_empty()
                || !condition.has_only(&has_origin)
                || condition.has(Expr::is_random)
            {
                // It is only checked outside, so later than what follows it would be here.
                can_fail = false;
                continue;
            }
            if !can_fail && !condition.cannot_fail() {
                continue;
            }
            let mut condition = condition.clone();
            condition.visit(&mut |e| {
                if let Expr::Column(index) = e {
                    *index = self.origin(*index).expect("it has one");
                }
            });
            self.add_condition(condition);
        }
    }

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
            args.flat_map(Aggregate::exprs).for_each(&mut f);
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
        self.visit_tables(f);
    }

    /// Calls `f` on every expression that the rows in FROM are computed from.
    pub fn visit_tables(&mut self, mut f: impl FnMut(&mut Expr)) {
        for relation in &mut self.tables {
            if let Relation::Computed(computed) = relation {
                Arc::make_mut(computed).exprs().for_each(&mut f);
            }
        }
    }

    /// Calls `f` on every query within this one, but not on those within these.
    pub fn visit_inner(&mut self, mut f: impl FnMut(&mut Self)) {
        self.visit_sources(&mut f);
        for subquery in &mut self.subqueries {
            f(&mut subquery.select);
        }
    }

    /// Calls `f` on every query in FROM, in `WITH` and in an operation such as `UNION`, and on the one that window functions
    /// see. For these, the row around them is that around this query.
    pub fn visit_sources(&mut self, mut f: impl FnMut(&mut Self)) {
        for relation in &mut self.tables {
            match relation {
                Relation::Query(query) => f(&mut Arc::make_mut(query).select),
                Relation::Operation(operation) => {
                    let inputs = &mut Arc::make_mut(operation).inputs;
                    inputs.iter_mut().for_each(&mut f);
                }
                Relation::Windowed(windowed) => f(&mut Arc::make_mut(windowed).rows),
                Relation::Table(_)
                | Relation::Schema(_)
                | Relation::With(_)
                | Relation::Computed(_) => {}
            }
        }
        for with in &mut self.with {
            f(&mut with.select);
            if let Some(step) = &mut with.step {
                f(&mut step.select);
            }
        }
    }

    /// Puts in the values of the row around this query.
    pub fn fill_outer(&mut self, values: &[Value]) {
        self.visit(|e| e.fill_outer(values));
        self.visit_sources(|select| select.fill_outer(values));
    }

    /// Gives new numbers to what this needs from the row around it.
    pub fn renumber_outer(&mut self, numbers: &[usize]) {
        self.visit(|e| {
            e.visit(&mut |e| {
                if let Expr::Outer(index) = e {
                    *index = numbers[*index];
                }
            });
        });
        self.visit_sources(|select| select.renumber_outer(numbers));
    }

    /// Whether this needs something from the row around it.
    pub fn needs_outer(&mut self) -> bool {
        let mut found = false;
        self.visit(|e| found |= e.has(|e| matches!(e, Expr::Outer(_))));
        self.visit_sources(|select| found |= select.needs_outer());
        found
    }

    /// See [`Expr::fill_statement_time`].
    pub fn fill_statement_time(&mut self, time: &Value) {
        self.visit(|e| e.fill_statement_time(time));
        self.visit_inner(|select| select.fill_statement_time(time));
    }

    /// Whether this, or a query within it, has something new every time.
    pub fn is_random(&mut self) -> bool {
        let mut found = false;
        self.visit(|e| found |= e.has(Expr::is_random));
        self.visit_inner(|select| found |= select.is_random());
        found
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
                    Relation::Operation(operation) => rest.extend(&operation.inputs),
                    Relation::Windowed(windowed) => rest.push(&windowed.rows),
                    Relation::Table(_)
                    | Relation::Schema(_)
                    | Relation::With(_)
                    | Relation::Computed(_) => {}
                }
            }
            rest.extend(select.subqueries.iter().map(|s| &s.select));
            rest.extend(select.with.iter().map(|w| &w.select));
            let steps = select.with.iter().flat_map(|w| &w.step);
            rest.extend(steps.map(|step| &step.select));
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

    /// All conditions.
    pub fn conditions(&self) -> Vec<&Expr> {
        let Self::Join {
            left, right, on, ..
        } = self
        else {
            return Vec::new();
        };
        let mut all = left.conditions();
        all.extend(right.conditions());
        all.extend(on);
        all
    }
}
