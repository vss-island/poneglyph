//! SELECT: its output, grouping and order.

use std::ops::ControlFlow;
use std::sync::Arc;

use sqlparser::ast::{self, AccessExpr, Expr as Ast, SelectItem, SetExpr, Visit};

use super::computed::plan_values;
use super::from::{plan_from, plan_table, qualified};
use super::operation::plan_operation_query;
use super::{
    Derived, GroupPlan, Order, OutputColumn, Plan, Select, SelectForUpdate, SortKey, Tables,
    blank_query, plan_with, unsupported_clause, uses,
};
use crate::sql::bind::{
    Around, Binder, Grouping, Item, NamedTable, Scope, Typed, aggregate_name, column_type, name_of,
    order_options, split_name,
};
use crate::sql::catalog::{Catalog, Relation};
use crate::sql::enums::Types;
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::needs::{self, Need};
use crate::sql::rights::Rights;
use crate::sql::value::Type;

/// What becomes of literals and parameters in the output that have no type.
pub(super) enum Untyped<'a> {
    /// They get these types, or text if there are no more of them. In INSERT, these are the types of the columns that
    /// they go into, as in Postgres.
    Gets(&'a [Type]),
    /// The caller gives them one. This tells which columns of the output that are.
    Stays(&'a mut Vec<bool>),
}

/// Resolves a SELECT.
pub(super) fn plan_query(
    query: &ast::Query,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
    untyped: Untyped,
) -> Result<Select, SqlError> {
    let Some(with) = &query.with else {
        return plan_body(query, tables, params, around, untyped);
    };
    let count = |name: &str| {
        uses(&query.body, name) + uses(&query.order_by, name) + uses(&query.limit_clause, name)
    };
    let (tables, with) = plan_with(with, count, tables, params, around)?;
    let select = plan_body(query, &tables, params, around, untyped)?;
    Ok(Select { with, ..select })
}

/// Resolves a query without its `WITH`.
pub(super) fn plan_body(
    query: &ast::Query,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
    untyped: Untyped,
) -> Result<Select, SqlError> {
    let select = match &*query.body {
        SetExpr::Select(select) => select,
        SetExpr::Values(values) => {
            let types = match untyped {
                Untyped::Gets(types) => types,
                Untyped::Stays(_) => &[], // As in Postgres, these are texts.
            };
            return plan_values((query, values), tables, params, around, types);
        }
        SetExpr::Query(inner) if inner.locks.is_empty() => {
            let mut understood = blank_query("SELECT 1");
            understood.with.clone_from(&query.with);
            understood.body.clone_from(&query.body);
            understood.order_by.clone_from(&query.order_by);
            understood.limit_clause.clone_from(&query.limit_clause);
            if understood != *query {
                return Err(unsupported_clause(query));
            }
            // What stands behind the parentheses is a part of the query in them.
            let mut inner = inner.clone();
            let twice = |what: &str| {
                let message = format!("multiple {what} clauses not allowed");
                Err(SqlError::new(code::SYNTAX, message))
            };
            if query.with.is_some() && inner.with.is_some() {
                return twice("WITH");
            }
            if query.order_by.is_some()
                && std::mem::replace(&mut inner.order_by, understood.order_by).is_some()
            {
                return twice("ORDER BY");
            }
            // One of these can be inside and the other one behind.
            let (limit, offset) = limits_of(query)?;
            let (inner_limit, inner_offset) = limits_of(&inner)?;
            if offset.is_some() && inner_offset.is_some() {
                return twice("OFFSET");
            }
            if limit.is_some() && inner_limit.is_some() {
                return twice("LIMIT");
            }
            inner.limit_clause = Some(ast::LimitClause::LimitOffset {
                limit: limit.or(inner_limit).cloned(),
                offset: offset.or(inner_offset).cloned(),
                limit_by: Vec::new(),
            });
            return plan_query(&inner, tables, params, around, untyped);
        }
        SetExpr::SetOperation { .. } => return plan_operation_query(query, tables, params, around),
        SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) => {
            let message =
                "WITH clause containing a data-modifying statement must be at the top level";
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        _ => return Err(unsupported_clause(query)),
    };
    let (is_distinct, distinct_on) = match &select.distinct {
        None | Some(ast::Distinct::All) => (false, &[][..]),
        Some(ast::Distinct::Distinct) => (true, &[][..]),
        Some(ast::Distinct::On(list)) => (false, &list[..]),
    };
    let mut understood = blank_query("SELECT 1");
    understood.with.clone_from(&query.with);
    understood.order_by.clone_from(&query.order_by);
    understood.limit_clause.clone_from(&query.limit_clause);
    understood.locks.clone_from(&query.locks); // For `plan_for_update`.
    if let SetExpr::Select(s) = &mut *understood.body {
        s.distinct.clone_from(&select.distinct);
        s.projection.clone_from(&select.projection);
        s.from.clone_from(&select.from);
        s.selection.clone_from(&select.selection);
        s.group_by.clone_from(&select.group_by);
        s.having.clone_from(&select.having);
        s.named_window.clone_from(&select.named_window);
        s.window_before_qualify = select.window_before_qualify;
    }
    if understood != *query {
        return Err(unsupported_clause(query));
    }

    let mut binder = Binder::new(params, around, Scope::default(), Some(tables));
    let (tables, joined) = plan_from(&select.from, tables, &mut binder)?;
    let filter = select.selection.as_ref();
    let filter = filter
        .map(|e| binder.bind_condition(e, "WHERE"))
        .transpose()?;

    let items = expand_wildcards(&select.projection, &binder)?;
    let order = order_of(query)?;
    let ast::GroupByExpr::Expressions(group_by, modifiers) = &select.group_by else {
        return Err(SqlError::unsupported("GROUP BY ALL"));
    };
    if !modifiers.is_empty() {
        return Err(unsupported_clause(query));
    }
    let grouped = !group_by.is_empty()
        || select.having.is_some()
        || items.iter().any(|(e, _)| has_aggregate(e))
        || order.iter().any(|o| has_aggregate(&o.expr))
        || distinct_on.iter().any(has_aggregate)
        || has_aggregate(&select.named_window);
    if grouped {
        let mut keys = Vec::new();
        let mut with_subqueries = Vec::new();
        // `GROUP BY (a, b)` is the same as without the parentheses.
        let group_by = group_by.iter().flat_map(|mut e| {
            while let ast::Expr::Nested(inner) = e {
                e = inner;
            }
            match e {
                ast::Expr::Tuple(items) => &items[..],
                e => std::slice::from_ref(e),
            }
        });
        for e in group_by {
            let e = match position(e, items.len(), "GROUP BY")? {
                Some(index) => &items[index].0,
                None => output_alias(e, &items, &binder).unwrap_or(e),
            };
            let before = binder.subqueries.len();
            let key = binder.bind_key(e)?;
            if binder.subqueries.len() > before {
                with_subqueries.push((e.clone(), keys.len()));
            }
            keys.push(key);
        }
        binder.grouping = Some(Grouping {
            keys,
            aggregates: Vec::new(),
            with_subqueries,
        });
    }

    binder.name_windows(&select.named_window)?;

    binder.windows = Some(Vec::new());
    binder.sets = Some(Vec::new());
    let mut output = Vec::new();
    let mut columns = Vec::new();
    let types = match &untyped {
        // What is compared must have a type before that.
        Untyped::Gets(types) if !is_distinct => *types,
        _ => &[],
    };
    let mut stays = Vec::new();
    for (e, name) in &items {
        let bound = binder.bind(e)?;
        stays.push(bound.ty.is_none() && !is_distinct && matches!(untyped, Untyped::Stays(_)));
        let is_varchar = bound.is_varchar;
        let ty = bound.ty.or(types.get(output.len()).copied());
        let ty = ty.unwrap_or(Type::Text);
        output.push(match stays.last() {
            Some(true) => bound.expr,
            _ => binder.convert(bound, ty, false)?,
        });
        columns.push(OutputColumn {
            name: name.clone(),
            ty,
            is_varchar,
        });
    }
    let having = select.having.as_ref();
    let having = having
        .map(|e| {
            let (windows, sets) = (binder.windows.take(), binder.sets.take());
            let having = binder.bind_condition(e, "HAVING");
            (binder.windows, binder.sets) = (windows, sets);
            having
        })
        .transpose()?;
    let rule = match is_distinct {
        true => NotInOutput::OfDistinct,
        false => NotInOutput::IsComputed,
    };
    let mut order = plan_order(query, &mut binder, &items, &columns, &output, rule)?;
    let on = plan_distinct_on(
        (distinct_on, query),
        &order,
        &mut binder,
        &items,
        &columns,
        &output,
    )?;
    let distinct_on = order_for_distinct_on(on, &mut order, &output)?;
    let windows = binder.windows.take().unwrap_or_default();
    let sets = binder.sets.take().unwrap_or_default();
    if let Untyped::Stays(result) = untyped {
        for o in &order {
            if let SortKey::Output(index) = o.by
                && std::mem::take(&mut stays[index])
            {
                let expr = std::mem::replace(&mut output[index], Expr::Column(0));
                output[index] = binder.convert(Typed::maybe(expr, None), Type::Text, false)?;
            }
        }
        *result = stays;
    }
    // Of the columns that the output can use.
    let types: Vec<_> = match &binder.grouping {
        None => {
            let columns = tables.iter().flat_map(|t| t.columns());
            columns.map(|column| column.ty).collect()
        }
        Some(grouping) => {
            let keys = grouping.keys.iter().map(|k| k.ty.unwrap_or(Type::Text));
            keys.chain(grouping.aggregates.iter().map(|a| a.ty))
                .collect()
        }
    };
    let grouping = binder.grouping.take().map(|g| GroupPlan {
        keys: g.keys.into_iter().map(|k| k.expr).collect(),
        aggregates: g.aggregates,
    });

    let (limit, offset) = plan_limits(query, &mut binder)?;
    let mut planned = Select {
        with: Vec::new(),
        tables,
        joined,
        filter,
        grouping,
        having,
        output,
        columns,
        order,
        distinct_on,
        limit,
        offset,
        subqueries: binder.subqueries,
        first_of_each: None,
    };
    if !windows.is_empty() || !sets.is_empty() {
        let subqueries = std::mem::take(&mut planned.subqueries);
        planned = planned.with_windows(windows, sets, &types, &subqueries);
    }
    if is_distinct && planned.grouping.is_none() {
        planned.make_distinct();
    } else if is_distinct {
        planned = planned.distinct_groups()?;
    }
    planned.use_computed();
    Ok(planned)
}

impl Select {
    /// Leaves out equal rows of a query with groups, before its order and limits are applied.
    fn distinct_groups(mut self) -> Result<Self, SqlError> {
        let subqueries = std::mem::take(&mut self.subqueries);
        let (limit, offset) = (self.limit.take(), self.offset.take());
        let columns = self.columns.clone();
        let order = std::mem::take(&mut self.order);
        self.take_subqueries(&subqueries);
        let groups = Derived::new("unnamed_subquery".into(), self, Vec::new())?;
        let mut select = Self {
            tables: vec![Relation::Query(Arc::new(groups))],
            output: (0..columns.len()).map(Expr::Column).collect(),
            columns,
            order,
            limit,
            offset,
            ..Self::nothing()
        };
        select.take_subqueries(&subqueries);
        select.make_distinct();
        Ok(select)
    }
}

/// What `ORDER BY` can name that isn't in the output.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum NotInOutput {
    /// Whatever can be computed.
    IsComputed,
    /// Nothing, because several rows with different values may have become one.
    OfDistinct,
    /// The same for `UNION` and the others.
    OfOperation,
}

fn order_of(query: &ast::Query) -> Result<&[ast::OrderByExpr], SqlError> {
    match &query.order_by {
        None => Ok(&[]),
        Some(ast::OrderBy {
            kind: ast::OrderByKind::Expressions(list),
            interpolate: None,
        }) => Ok(list),
        Some(order) => Err(SqlError::unsupported(order)),
    }
}

/// Resolves the `ORDER BY` of a query. `items` are the expressions of its output, if it is a SELECT.
pub(super) fn plan_order(
    query: &ast::Query,
    binder: &mut Binder,
    items: &[(Ast, String)],
    columns: &[OutputColumn],
    output: &[Expr],
    rule: NotInOutput,
) -> Result<Vec<Order>, SqlError> {
    let mut orders = Vec::new();
    for o in order_of(query)? {
        let by = sort_key(&o.expr, "ORDER BY", binder, items, columns, output, rule)?;
        let (descending, nulls_first) = order_options(o)?;
        orders.push(Order {
            by,
            descending,
            nulls_first,
        });
    }
    Ok(orders)
}

/// Resolves an expression in `ORDER BY`, or one in the clause that is called so and follows the same rules.
fn sort_key(
    e: &Ast,
    clause: &str,
    binder: &mut Binder,
    items: &[(Ast, String)],
    columns: &[OutputColumn],
    output: &[Expr],
    rule: NotInOutput,
) -> Result<SortKey, SqlError> {
    let alias = match e {
        Ast::Identifier(name) => {
            let name = name_of(name);
            let mut same = (0..columns.len()).filter(|i| columns[*i].name == name);
            let first = same.next();
            let differs = |first: usize| {
                same.any(|i| {
                    columns[i].ty != columns[first].ty || !output[i].is_identical(&output[first])
                })
            };
            if first.is_some_and(differs) {
                let message = format!("{clause} \"{name}\" is ambiguous");
                return Err(SqlError::new(code::AMBIGUOUS, message));
            }
            first
        }
        _ => None,
    };
    Ok(match alias.or(position(e, output.len(), clause)?) {
        Some(index) => SortKey::Output(index),
        None => {
            // Two subqueries are only known to be the same by how they are written.
            let same = || items.iter().position(|(item, _)| item == e);
            let same = (rule == NotInOutput::OfDistinct).then(same).flatten();
            let expr = match same {
                Some(_) => None,
                None => Some(binder.bind_output(e)?.0),
            };
            let is_it = |e: &Expr| expr.as_ref().is_some_and(|expr| e.is_identical(expr));
            match (same.or_else(|| output.iter().position(is_it)), rule) {
                (Some(index), _) => SortKey::Output(index),
                (None, NotInOutput::IsComputed) => SortKey::Expr(expr.expect("it was bound")),
                (None, NotInOutput::OfDistinct) => {
                    let message =
                        "for SELECT DISTINCT, ORDER BY expressions must appear in select list";
                    return Err(SqlError::new(code::BAD_REFERENCE, message));
                }
                (None, NotInOutput::OfOperation) => {
                    let message = "invalid UNION/INTERSECT/EXCEPT ORDER BY clause";
                    let hint = "Only names and positions of result columns can be used. Put the query in FROM to sort by an expression.";
                    return Err(SqlError::new(code::UNSUPPORTED, message).hint(hint));
                }
            }
        }
    })
}

/// Resolves the expressions of `DISTINCT ON` in a query that has this order.
fn plan_distinct_on(
    (on, query): (&[Ast], &ast::Query),
    order: &[Order],
    binder: &mut Binder,
    items: &[(Ast, String)],
    columns: &[OutputColumn],
    output: &[Expr],
) -> Result<Vec<SortKey>, SqlError> {
    let rule = NotInOutput::IsComputed;
    let sorted_by = order_of(query)?;
    let key = |e: &Ast| {
        // Two subqueries are only known to be the same by how they are written.
        let same = sorted_by.iter().position(|o| o.expr == *e);
        match same {
            Some(index) => Ok(order[index].by.clone()),
            None => sort_key(e, "DISTINCT ON", binder, items, columns, output, rule),
        }
    };
    on.iter().map(key).collect()
}

/// Makes the order begin with what `DISTINCT ON` names, so that rows which are the same for it are next to each other.
/// Returns how many items that are.
fn order_for_distinct_on(
    on: Vec<SortKey>,
    order: &mut Vec<Order>,
    output: &[Expr],
) -> Result<usize, SqlError> {
    let expr = |key: &SortKey| match key {
        SortKey::Output(index) => output[*index].clone(),
        SortKey::Expr(e) => e.clone(),
    };
    let on: Vec<_> = on.into_iter().map(|key| (expr(&key), key)).collect();
    let is_on = |o: &Order| on.iter().any(|(e, _)| e.is_identical(&expr(&o.by)));
    let count = order.iter().take_while(|o| is_on(o)).count();
    let is_there = |e: &Expr| {
        let mut before = order[..count].iter();
        before.any(|o| expr(&o.by).is_identical(e))
    };
    let mut missing = Vec::<(Expr, SortKey)>::new();
    for (e, key) in &on {
        if !is_there(e) && !missing.iter().any(|(known, _)| known.is_identical(e)) {
            missing.push((e.clone(), key.clone()));
        }
    }
    if !missing.is_empty() && count < order.len() {
        let message = "SELECT DISTINCT ON expressions must match initial ORDER BY expressions";
        return Err(SqlError::new(code::BAD_REFERENCE, message));
    }
    let count = count + missing.len();
    order.extend(missing.into_iter().map(|(_, by)| Order {
        by,
        descending: false,
        nulls_first: false,
    }));
    Ok(count)
}

fn limits_of(query: &ast::Query) -> Result<(Option<&Ast>, Option<&ast::Offset>), SqlError> {
    match &query.limit_clause {
        None => Ok((None, None)),
        Some(ast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) if limit_by.is_empty() => Ok((limit.as_ref(), offset.as_ref())),
        Some(limit) => Err(SqlError::unsupported(limit)),
    }
}

/// Resolves `LIMIT` and `OFFSET`.
pub(super) fn plan_limits(
    query: &ast::Query,
    binder: &mut Binder,
) -> Result<(Option<Expr>, Option<Expr>), SqlError> {
    let (limit, offset) = limits_of(query)?;
    let mut count = |e, clause: &str| {
        let before = binder.subqueries.len();
        let bound = binder.bind(e)?;
        if !bound.expr.columns().is_empty() || binder.has_dependent(before) {
            let message = format!("argument of {clause} must not contain variables");
            return Err(SqlError::new(code::BAD_REFERENCE, message));
        }
        binder.convert(bound, Type::Int8, true) // Rounds, as Postgres does.
    };
    let limit = limit.map(|e| count(e, "LIMIT")).transpose()?;
    let offset = offset.map(|o| count(&o.value, "OFFSET")).transpose()?;
    Ok((limit, offset))
}

/// Plans a query with `FOR UPDATE` or `FOR SHARE` at its end.
pub(super) fn plan_for_update(
    query: &ast::Query,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    let tables = Tables::new(catalog);
    let mut rows = plan_query(query, &tables, params, &mut Vec::new(), Untyped::Gets(&[]))?;
    let refuse = |what: &str| {
        let lock = &query.locks[0].lock_type;
        SqlError::new(
            code::UNSUPPORTED,
            format!("FOR {lock} is not allowed with {what}"),
        )
    };
    match &*query.body {
        SetExpr::SetOperation { .. } => return Err(refuse("UNION, INTERSECT or EXCEPT")),
        SetExpr::Select(select) if !matches!(select.distinct, None | Some(ast::Distinct::All)) => {
            return Err(refuse("DISTINCT"));
        }
        SetExpr::Values(_) => return Err(refuse("VALUES")),
        _ => {}
    }
    if rows.grouping.is_some() {
        return Err(refuse("GROUP BY, HAVING or aggregate functions"));
    }
    for lock in &query.locks {
        if let Some(nonblock) = &lock.nonblock {
            let message = format!("FOR {} {nonblock}", lock.lock_type);
            return Err(SqlError::unsupported(message));
        }
    }
    let not_found = |of: &ast::ObjectName| {
        let name = of.to_string();
        let name = name.trim_matches('"');
        let message = format!("relation \"{name}\" in FOR UPDATE clause not found in FROM clause");
        SqlError::new(code::NO_TABLE, message)
    };
    rows.show_names();
    let mut named = query.locks.iter().filter_map(|lock| lock.of.as_ref());
    let table = match rows.tables.as_slice() {
        [] => {
            return match named.next() {
                Some(of) => Err(not_found(of)),
                None => Ok(Plan::Select(Arc::new(rows))),
            };
        }
        [Relation::Table(table)] => table.clone(),
        [Relation::Windowed(_)] => return Err(refuse("window functions")),
        [table] => return Err(refuse(&format!("\"{}\"", table.name()))),
        _ => {
            let hint = "Ask for the rows of each table in a statement of its own.";
            return Err(SqlError::unsupported("FOR UPDATE with a join").hint(hint));
        }
    };
    // What the query calls the table.
    let SetExpr::Select(select) = &*query.body else {
        unreachable!("it was planned");
    };
    let (_, name) = plan_table(&select.from[0].relation, &tables)?;
    for of in named {
        if split_name(of)? != (None, name.clone()) {
            return Err(not_found(of));
        }
    }
    needs::note(Need {
        columns: (0..table.columns.len()).collect(),
        is_any: true,
        ..Need::of(&table.name, Rights::UPDATE)
    });
    let columns = std::mem::take(&mut rows.columns);
    rows.output
        .extend(table.key.iter().map(|i| Expr::Column(*i)));
    rows.output.push(Expr::Column(table.columns.len()));
    Ok(Plan::SelectForUpdate(Arc::new(SelectForUpdate {
        table,
        rows,
        columns,
    })))
}

/// The most columns of a result, as in Postgres. The protocol counts them in 16 bits.
pub(super) const MAX_OUTPUT: usize = 1_664;

/// Replaces `*` with the columns it stands for, and names every column.
pub(super) fn expand_wildcards(
    items: &[SelectItem],
    binder: &Binder,
) -> Result<Vec<(Ast, String)>, SqlError> {
    let mut result = Vec::new();
    for item in items {
        if result.len() > MAX_OUTPUT {
            break; // The rest would only take memory.
        }
        let wildcard = match item {
            SelectItem::UnnamedExpr(e) => {
                result.push((e.clone(), column_name(e)));
                continue;
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                result.push((expr.clone(), name_of(alias)));
                continue;
            }
            SelectItem::Wildcard(options)
            | SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::ObjectName(_),
                options,
            ) => options,
            _ => return Err(SqlError::unsupported(item)),
        };
        if *wildcard != ast::WildcardAdditionalOptions::default() {
            return Err(SqlError::unsupported(item));
        }
        let add = |result: &mut Vec<_>, t: &NamedTable, item: Option<&Item>| {
            for (index, c) in t.table.columns().iter().enumerate() {
                if !c.is_dropped() && item.is_none_or(|item| !item.is_hidden(t.first + index)) {
                    let name = t.table.name_of_position(index);
                    result.push((qualified(t, &name), c.name.clone()));
                }
            }
        };
        if let SelectItem::QualifiedWildcard(
            ast::SelectItemQualifiedWildcardKind::ObjectName(name),
            _,
        ) = item
        {
            let (schema, name) = split_name(name)?;
            add(
                &mut result,
                binder.table_around(schema.as_deref(), &name)?,
                None,
            );
            continue;
        }
        if binder.scope.items.is_empty() {
            let message = "SELECT * with no tables specified is not valid";
            return Err(SqlError::new(code::SYNTAX, message));
        }
        for item in &binder.scope.items {
            let merged = item.merged.iter();
            result.extend(merged.map(|m| (m.value.clone(), m.name.clone())));
            for table in &item.tables {
                add(&mut result, table, Some(item));
            }
        }
    }
    check_output(result.len())?;
    Ok(result)
}

/// Refuses a result with that many columns if they are too many.
pub(super) fn check_output(count: usize) -> Result<(), SqlError> {
    if count <= MAX_OUTPUT {
        return Ok(());
    }
    let message = format!("a result can have at most {MAX_OUTPUT} columns");
    Err(SqlError::new(code::TOO_MANY_COLUMNS, message))
}

/// The name that Postgres gives to a column without an alias.
fn column_name(e: &Ast) -> String {
    let own = own_name(e);
    own.or_else(|| weak_name(e)).unwrap_or("?column?".into())
}

/// The name of a column or function, also from inside a cast or CASE.
fn own_name(e: &Ast) -> Option<String> {
    match e {
        Ast::Identifier(name) => Some(name_of(name)),
        Ast::CompoundIdentifier(parts) => parts.last().map(name_of),
        Ast::Function(f) => split_name(&f.name).ok().map(|(_, name)| name),
        Ast::Nested(e) | Ast::Cast { expr: e, .. } => own_name(e),
        Ast::Case { else_result, .. } => own_name(else_result.as_ref()?),
        Ast::Array(_) => Some("array".into()),
        Ast::Collate { expr, .. } => own_name(expr),
        Ast::CompoundFieldAccess { root, access_chain } => {
            let names = access_chain.iter().rev();
            let mut names = names.filter_map(|part| match part {
                AccessExpr::Dot(name) => Some(name),
                AccessExpr::Subscript(_) => None,
            });
            own_name(names.next().unwrap_or(root))
        }
        Ast::Extract { .. } => Some("extract".into()),
        Ast::Ceil { .. } => Some("ceil".into()),
        Ast::Floor { .. } => Some("floor".into()),
        Ast::Position { .. } => Some("position".into()),
        Ast::Substring { shorthand, .. } => {
            let name = if *shorthand { "substr" } else { "substring" };
            Some(name.into())
        }
        Ast::Trim { trim_where, .. } => {
            let name = match trim_where {
                None | Some(ast::TrimWhereField::Both) => "btrim",
                Some(ast::TrimWhereField::Leading) => "ltrim",
                Some(ast::TrimWhereField::Trailing) => "rtrim",
            };
            Some(name.into())
        }
        Ast::AtTimeZone { .. } => Some("timezone".into()),
        Ast::Exists { negated: false, .. } => Some("exists".into()),
        // It has the name of its column.
        Ast::Subquery(query) => {
            let mut body = &query.body;
            loop {
                body = match &**body {
                    SetExpr::Query(query) => &query.body,
                    // It has the names of its first query.
                    SetExpr::SetOperation { left, .. } => left,
                    SetExpr::Values(_) => return Some("column1".into()),
                    SetExpr::Select(select) => {
                        return match select.projection.first()? {
                            SelectItem::UnnamedExpr(e) => Some(column_name(e)),
                            SelectItem::ExprWithAlias { alias, .. } => Some(name_of(alias)),
                            _ => None,
                        };
                    }
                    _ => return None,
                };
            }
        }
        _ => None,
    }
}

/// The name for a cast or CASE that has nothing better inside.
fn weak_name(e: &Ast) -> Option<String> {
    let mut ty = match e {
        Ast::Nested(e) | Ast::CompoundFieldAccess { root: e, .. } => return weak_name(e),
        Ast::Case { .. } => return Some("case".into()),
        Ast::Interval(_) => return Some("interval".into()),
        Ast::Cast { data_type, .. } => data_type,
        Ast::TypedString(s) => &s.data_type,
        _ => return None,
    };
    if let ast::DataType::Array(
        ast::ArrayElemTypeDef::SquareBracket(element, _)
        | ast::ArrayElemTypeDef::Qualified(element, _),
    ) = ty
    {
        ty = element;
    }
    if let ast::DataType::Custom(name, _) = ty {
        return split_name(name).ok().map(|(_, name)| name);
    }
    let known = column_type(ty, Types::none()).ok()?.0;
    let name = match known.element().unwrap_or(known) {
        Type::Bool => "bool",
        Type::Int2 => "int2",
        Type::Int4 => "int4",
        Type::Int8 => "int8",
        Type::Timestamptz => "timestamptz",
        Type::Timestamp => "timestamp",
        Type::Time => "time",
        Type::Real => "float4",
        Type::Double => "float8",
        Type::Text if *ty != ast::DataType::Text => "varchar",
        Type::Char(_) => "bpchar",
        ty => ty.name(),
    };
    Some(name.into())
}

/// Whether an expression has an aggregate function. Those of its subqueries are their own.
fn has_aggregate(e: &impl Visit) -> bool {
    /// How many queries it is in.
    struct Search(usize);
    impl ast::Visitor for Search {
        type Break = ();

        fn pre_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
            self.0 += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
            self.0 -= 1;
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, e: &Ast) -> ControlFlow<()> {
            match e {
                Ast::Function(f)
                    if self.0 == 0 && f.over.is_none() && aggregate_name(&f.name).is_some() =>
                {
                    ControlFlow::Break(())
                }
                _ => ControlFlow::Continue(()),
            }
        }
    }
    e.visit(&mut Search(0)).is_break()
}

/// Reads the number of an output column, such as in `ORDER BY 2`. Returns its index.
fn position(e: &Ast, count: usize, clause: &str) -> Result<Option<usize>, SqlError> {
    let Ast::Value(value) = e else {
        return Ok(None);
    };
    let ast::Value::Number(text, _) = &value.value else {
        return Ok(None);
    };
    match text.parse::<usize>() {
        Ok(n) if (1..=count).contains(&n) => Ok(Some(n - 1)),
        _ => {
            let message = format!("{clause} position {text} is not in select list");
            Err(SqlError::new(code::BAD_REFERENCE, message))
        }
    }
}

/// The expression behind an alias in `GROUP BY`. A column of the table with that name goes first.
fn output_alias<'a>(e: &Ast, items: &'a [(Ast, String)], binder: &Binder) -> Option<&'a Ast> {
    let Ast::Identifier(name) = e else {
        return None;
    };
    let name = name_of(name);
    if !matches!(binder.scope.find(&name), Ok(None)) {
        return None;
    }
    items.iter().find(|(_, n)| *n == name).map(|(e, _)| e)
}
