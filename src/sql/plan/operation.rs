//! `UNION`, `INTERSECT` and `EXCEPT`.
//!
//! What comes out is a query that reads the [`Operation`] like a table. It leaves out the rows that are there twice,
//! unless it is one with `ALL`, and it has the `ORDER BY` and `LIMIT` for the whole result.

use std::sync::Arc;

use sqlparser::ast::{self, SetExpr, SetQuantifier};

use super::query::{NotInOutput, Untyped, plan_body, plan_limits, plan_order};
use super::{GroupPlan, OutputColumn, Select, Tables, blank_query, unsupported_clause};
use crate::sql::bind::{Around, Binder, Scope, Typed};
use crate::sql::catalog::{Column, Relation};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::value::{Type, Value};

/// Queries whose rows are put together. All have columns of the same types.
#[derive(Clone, Debug)]
pub(crate) struct Operation {
    pub kind: OperationKind,
    /// Whether it counts how often a row is there. Otherwise equal rows may come out several times, and whoever reads
    /// them has to leave out the others.
    pub is_all: bool,
    /// With the names of the first query's columns.
    pub columns: Vec<Column>,
    /// At least two.
    pub inputs: Vec<Select>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OperationKind {
    Union,
    /// The rows of the first query that all others have too.
    Intersect,
    /// The rows of the first query that no other has.
    Except,
}

impl OperationKind {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Union => "UNION",
            Self::Intersect => "INTERSECT",
            Self::Except => "EXCEPT",
        }
    }
}

/// Resolves a query, without its `WITH`, whose body is an operation.
pub(super) fn plan_operation_query(
    query: &ast::Query,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
) -> Result<Select, SqlError> {
    let mut understood = blank_query("SELECT 1");
    understood.with.clone_from(&query.with);
    understood.body.clone_from(&query.body);
    understood.order_by.clone_from(&query.order_by);
    understood.limit_clause.clone_from(&query.limit_clause);
    understood.locks.clone_from(&query.locks); // For `plan_for_update`.
    if understood != *query {
        return Err(unsupported_clause(query));
    }
    let mut select = plan_operation(&query.body, tables, params, around)?;
    // Nothing can be qualified with this name.
    let scope = Scope::of_relation("\0", select.tables[0].clone());
    let mut binder = Binder::new(params, around, scope, Some(tables));
    let (columns, output) = (&select.columns, &select.output);
    let rule = NotInOutput::OfOperation;
    select.order = plan_order(query, &mut binder, &[], columns, output, rule)?;
    binder.scope = Scope::default(); // It can't use the columns.
    (select.limit, select.offset) = plan_limits(query, &mut binder)?;
    select.subqueries = binder.subqueries;
    Ok(select)
}

fn plan_operation(
    body: &SetExpr,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
) -> Result<Select, SqlError> {
    let SetExpr::SetOperation {
        op,
        set_quantifier,
        left,
        right,
    } = body
    else {
        unreachable!("the caller has looked");
    };
    let kind = match op {
        ast::SetOperator::Union => OperationKind::Union,
        ast::SetOperator::Intersect => OperationKind::Intersect,
        ast::SetOperator::Except => OperationKind::Except,
        ast::SetOperator::Minus => return Err(SqlError::unsupported(op)),
    };
    let is_all = match set_quantifier {
        SetQuantifier::All => true,
        SetQuantifier::None | SetQuantifier::Distinct => false,
        _ => return Err(SqlError::unsupported(format!("{op} {set_quantifier}"))),
    };
    let mut left = plan_input(left, tables, params, around)?;
    let mut right = plan_input(right, tables, params, around)?;
    if left.select.columns.len() != right.select.columns.len() {
        let name = kind.name();
        let message = format!("each {name} query must have the same number of columns");
        return Err(SqlError::new(code::SYNTAX, message));
    }
    let mut binder = Binder::new(params, around, Scope::default(), None);
    for index in 0..left.select.columns.len() {
        let types = [left.type_of(index), right.type_of(index)];
        let ty = Binder::common_type(types, kind.name())?;
        left.convert(index, ty, &mut binder)?;
        right.convert(index, ty, &mut binder)?;
    }

    let names = left.select.columns.clone();
    let mut inputs = Vec::new();
    for (is_first, select) in [(true, left.select), (false, right.select)] {
        match select.as_operation() {
            // `a EXCEPT b EXCEPT c` leaves out what is in one of the others.
            Some(inner)
                if inner.kind == kind
                    && (inner.is_all == is_all || kind == OperationKind::Union && !is_all)
                    && (is_first || kind != OperationKind::Except) =>
            {
                inputs.extend(inner.inputs.iter().cloned());
            }
            _ => inputs.push(select),
        }
    }
    Ok(Select::of_operation(kind, is_all, names, inputs))
}

/// One side of an operation.
pub(super) struct Input {
    pub select: Select,
    /// Which columns of its output have no type yet, such as a null.
    is_untyped: Vec<bool>,
}

pub(super) fn plan_input(
    body: &SetExpr,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
) -> Result<Input, SqlError> {
    let mut is_untyped = Vec::new();
    let select = match body {
        SetExpr::SetOperation { .. } => plan_operation(body, tables, params, around)?,
        _ => {
            let mut query = blank_query("SELECT 1");
            *query.body = body.clone();
            let untyped = Untyped::Stays(&mut is_untyped);
            plan_body(&query, tables, params, around, untyped)?
        }
    };
    is_untyped.resize(select.columns.len(), false);
    Ok(Input { select, is_untyped })
}

impl Input {
    pub fn type_of(&self, column: usize) -> Option<Type> {
        (!self.is_untyped[column]).then_some(self.select.columns[column].ty)
    }

    pub fn convert(
        &mut self,
        column: usize,
        to: Type,
        binder: &mut Binder,
    ) -> Result<(), SqlError> {
        let from = self.type_of(column);
        self.select.convert_output(column, from, to, binder)
    }
}

impl Select {
    /// Reads all columns of an operation.
    fn of_operation(
        kind: OperationKind,
        is_all: bool,
        columns: Vec<OutputColumn>,
        inputs: Vec<Self>,
    ) -> Self {
        let output: Vec<_> = (0..columns.len()).map(Expr::Column).collect();
        let operation = Operation {
            kind,
            is_all,
            columns: columns.iter().map(|c| Column::new(&c.name, c.ty)).collect(),
            inputs,
        };
        let mut select = Self {
            tables: vec![Relation::Operation(Arc::new(operation))],
            output,
            columns,
            ..Self::nothing()
        };
        if !is_all {
            select.make_distinct();
        }
        select
    }

    /// If this is nothing but an operation, without a `LIMIT` or something else for its result.
    fn as_operation(&self) -> Option<&Operation> {
        match &self.tables[..] {
            [Relation::Operation(operation)]
                if self.with.is_empty()
                    && self.subqueries.is_empty()
                    && self.order.is_empty()
                    && self.limit.is_none()
                    && self.offset.is_none() =>
            {
                Some(operation)
            }
            _ => None,
        }
    }

    /// Gives a column of the result another type. `from` is `None` if it has none yet.
    fn convert_output(
        &mut self,
        column: usize,
        from: Option<Type>,
        to: Type,
        binder: &mut Binder,
    ) -> Result<(), SqlError> {
        self.columns[column].ty = to;
        // Equal values stay equal, so this can as well be done before.
        if self.as_operation().is_some()
            && let [Relation::Operation(operation)] = &mut self.tables[..]
        {
            let operation = Arc::make_mut(operation);
            operation.columns[column].ty = to;
            for input in &mut operation.inputs {
                input.convert_output(column, from, to, binder)?;
            }
            return Ok(());
        }
        let expr = std::mem::replace(&mut self.output[column], Expr::Column(0));
        self.output[column] = binder.convert(Typed::maybe(expr, from), to, false)?;
        Ok(())
    }

    /// Leaves out rows that are there twice. It must not have groups or an end yet.
    pub fn make_distinct(&mut self) {
        let output = (0..self.output.len()).map(Expr::Column).collect();
        let mut keys = std::mem::replace(&mut self.output, output);
        if keys.is_empty() {
            // Without a key there would be a group even without rows.
            keys.push(Expr::Const(Value::Null));
        }
        self.grouping = Some(GroupPlan {
            keys,
            sets: Vec::new(),
            aggregates: Vec::new(),
        });
    }

    /// Whether the groups are only there to leave out equal rows, and are the rows of the result.
    pub fn is_only_distinct(&self) -> bool {
        self.having.is_none()
            && self.grouping.as_ref().is_some_and(|grouping| {
                grouping.sets.is_empty()
                    && grouping.aggregates.is_empty()
                    && grouping.keys.len() == self.output.len()
            })
            && are_the_first_columns(&self.output)
    }

    /// The same if its rows are groups as they come in.
    pub fn is_distinct_already(&self) -> bool {
        let keys = self.grouping.as_ref().map(|grouping| &grouping.keys);
        self.is_only_distinct() && keys.is_some_and(|keys| are_the_first_columns(keys))
    }
}

/// Whether these are the first columns in their order, and nothing else.
pub(crate) fn are_the_first_columns(exprs: &[Expr]) -> bool {
    let is_same = |(i, e): (usize, &Expr)| matches!(e, Expr::Column(at) if *at == i);
    exprs.iter().enumerate().all(is_same)
}
