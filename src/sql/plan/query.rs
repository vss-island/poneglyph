//! SELECT: its output, grouping and order.

use std::ops::ControlFlow;
use std::sync::Arc;

use sqlparser::ast::{self, Expr as Ast, SelectItem, SetExpr, Visit};

use super::from::{plan_from, plan_table, qualified};
use super::{
    GroupPlan, Order, OutputColumn, Plan, Select, SelectForUpdate, SortKey, Tables, blank_query,
    plan_with, unsupported_clause, uses,
};
use crate::sql::bind::{
    Around, Binder, Grouping, Item, NamedTable, Scope, Typed, aggregate_kind, column_type, name_of,
    split_name,
};
use crate::sql::catalog::{Catalog, Relation};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::value::Type;

/// Resolves a SELECT. In INSERT, `types` are those of the columns that its values go into. Literals and parameters
/// take them, as in Postgres, if they have no other.
pub(super) fn plan_query(
    query: &ast::Query,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
    types: &[Type],
) -> Result<Select, SqlError> {
    let Some(with) = &query.with else {
        return plan_body(query, tables, params, around, types);
    };
    let count = |name: &str| {
        uses(&query.body, name) + uses(&query.order_by, name) + uses(&query.limit_clause, name)
    };
    let (tables, with) = plan_with(with, count, tables, params, around)?;
    let select = plan_body(query, &tables, params, around, types)?;
    Ok(Select { with, ..select })
}

/// Resolves a query without its `WITH`.
fn plan_body(
    query: &ast::Query,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
    types: &[Type],
) -> Result<Select, SqlError> {
    let select = match &*query.body {
        SetExpr::Select(select) => select,
        SetExpr::Query(inner) if inner.locks.is_empty() => {
            // Only parentheses around it.
            let mut understood = blank_query("SELECT 1");
            understood.with.clone_from(&query.with);
            if query.with.is_some() && inner.with.is_some() {
                let message = "multiple WITH clauses not allowed";
                return Err(SqlError::new(code::SYNTAX, message));
            }
            understood.body.clone_from(&query.body);
            if understood != *query {
                return Err(unsupported_clause(query));
            }
            return plan_query(inner, tables, params, around, types);
        }
        SetExpr::Values(_) => return Err(SqlError::unsupported("VALUES outside INSERT")),
        SetExpr::SetOperation { op, .. } => return Err(SqlError::unsupported(op)),
        SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) => {
            return Err(SqlError::unsupported("INSERT, UPDATE or DELETE in WITH"));
        }
        _ => return Err(unsupported_clause(query)),
    };
    // ALL is what happens without DISTINCT.
    if !matches!(select.distinct, None | Some(ast::Distinct::All)) {
        return Err(SqlError::unsupported("SELECT DISTINCT").hint("Use GROUP BY."));
    }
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
    let order = match &query.order_by {
        None => &[][..],
        Some(ast::OrderBy {
            kind: ast::OrderByKind::Expressions(list),
            interpolate: None,
        }) => list,
        Some(order) => return Err(SqlError::unsupported(order)),
    };
    let ast::GroupByExpr::Expressions(group_by, modifiers) = &select.group_by else {
        return Err(SqlError::unsupported("GROUP BY ALL"));
    };
    if !modifiers.is_empty() {
        return Err(unsupported_clause(query));
    }
    let grouped = !group_by.is_empty()
        || select.having.is_some()
        || items.iter().any(|(e, _)| has_aggregate(e))
        || order.iter().any(|o| has_aggregate(&o.expr));
    if grouped {
        let mut keys = Vec::new();
        let mut with_subqueries = Vec::new();
        for e in group_by {
            let e = match position(e, items.len(), "GROUP BY")? {
                Some(index) => &items[index].0,
                None => output_alias(e, &items, &binder).unwrap_or(e),
            };
            let before = binder.subqueries.len();
            let (expr, ty) = binder.bind_output(e)?;
            if binder.subqueries.len() > before {
                with_subqueries.push((e.clone(), keys.len()));
            }
            keys.push(Typed { expr, ty: Some(ty) });
        }
        binder.grouping = Some(Grouping {
            keys,
            aggregates: Vec::new(),
            with_subqueries,
        });
    }

    let mut output = Vec::new();
    let mut columns = Vec::new();
    for (e, name) in &items {
        let bound = binder.bind(e)?;
        let ty = bound.ty.or(types.get(output.len()).copied());
        let ty = ty.unwrap_or(Type::Text);
        output.push(binder.convert(bound, ty, false)?);
        columns.push(OutputColumn {
            name: name.clone(),
            ty,
        });
    }
    let having = select.having.as_ref();
    let having = having
        .map(|e| binder.bind_condition(e, "HAVING"))
        .transpose()?;
    let mut orders = Vec::new();
    for o in order {
        let alias = match &o.expr {
            Ast::Identifier(name) => {
                let name = name_of(name);
                let mut same = (0..columns.len()).filter(|i| columns[*i].name == name);
                let first = same.next();
                let differs = |first: usize| {
                    same.any(|i| {
                        columns[i].ty != columns[first].ty
                            || !output[i].is_identical(&output[first])
                    })
                };
                if first.is_some_and(differs) {
                    let message = format!("ORDER BY \"{name}\" is ambiguous");
                    return Err(SqlError::new(code::AMBIGUOUS, message));
                }
                first
            }
            _ => None,
        };
        let by = match alias.or(position(&o.expr, output.len(), "ORDER BY")?) {
            Some(index) => SortKey::Output(index),
            None => {
                let expr = binder.bind_output(&o.expr)?.0;
                match output.iter().position(|e| e.is_identical(&expr)) {
                    Some(index) => SortKey::Output(index),
                    None => SortKey::Expr(expr),
                }
            }
        };
        let descending = match &o.options.sort {
            None | Some(ast::OrderBySort::Asc) => false,
            Some(ast::OrderBySort::Desc) => true,
            Some(_) => return Err(SqlError::unsupported(o)),
        };
        if o.with_fill.is_some() {
            return Err(SqlError::unsupported(o));
        }
        orders.push(Order {
            by,
            descending,
            nulls_first: o.options.nulls_first.unwrap_or(descending),
        });
    }
    let grouping = binder.grouping.take().map(|g| GroupPlan {
        keys: g.keys.into_iter().map(|k| k.expr).collect(),
        aggregates: g.aggregates,
    });

    let (limit, offset) = match &query.limit_clause {
        None => (None, None),
        Some(ast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) if limit_by.is_empty() => (limit.as_ref(), offset.as_ref().map(|o| &o.value)),
        Some(limit) => return Err(SqlError::unsupported(limit)),
    };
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
    let offset = offset.map(|e| count(e, "OFFSET")).transpose()?;
    Ok(Select {
        with: Vec::new(),
        tables,
        joined,
        filter,
        grouping,
        having,
        output,
        columns,
        order: orders,
        limit,
        offset,
        subqueries: binder.subqueries,
    })
}

/// Plans a query with `FOR UPDATE` or `FOR SHARE` at its end.
pub(super) fn plan_for_update(
    query: &ast::Query,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    let tables = Tables::new(catalog);
    let mut rows = plan_query(query, &tables, params, &mut Vec::new(), &[])?;
    let refuse = |what: &str| {
        let lock = &query.locks[0].lock_type;
        SqlError::new(
            code::UNSUPPORTED,
            format!("FOR {lock} is not allowed with {what}"),
        )
    };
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
    let mut named = query.locks.iter().filter_map(|lock| lock.of.as_ref());
    let table = match rows.tables.as_slice() {
        [] => {
            return match named.next() {
                Some(of) => Err(not_found(of)),
                None => Ok(Plan::Select(Arc::new(rows))),
            };
        }
        [Relation::Table(table)] => table.clone(),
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
                    result.push((qualified(&t.name, &name), c.name.clone()));
                }
            }
        };
        if let SelectItem::QualifiedWildcard(
            ast::SelectItemQualifiedWildcardKind::ObjectName(name),
            _,
        ) = item
        {
            let (schema, name) = split_name(name)?;
            add(&mut result, binder.table(schema.as_deref(), &name)?, None);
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
    if result.len() > MAX_OUTPUT {
        let message = format!("a result can have at most {MAX_OUTPUT} columns");
        return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
    }
    Ok(result)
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
        Ast::Exists { negated: false, .. } => Some("exists".into()),
        // It has the name of its column.
        Ast::Subquery(query) => match &*query.body {
            SetExpr::Select(select) => match select.projection.first()? {
                SelectItem::UnnamedExpr(e) => Some(column_name(e)),
                SelectItem::ExprWithAlias { alias, .. } => Some(name_of(alias)),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// The name for a cast or CASE that has nothing better inside.
fn weak_name(e: &Ast) -> Option<String> {
    let ty = match e {
        Ast::Nested(e) => return weak_name(e),
        Ast::Case { .. } => return Some("case".into()),
        Ast::Cast { data_type, .. } => data_type,
        Ast::TypedString(s) => &s.data_type,
        _ => return None,
    };
    let name = match column_type(ty).ok()?.0 {
        Type::Bool => "bool",
        Type::Int2 => "int2",
        Type::Int4 => "int4",
        Type::Int8 => "int8",
        Type::Timestamptz => "timestamptz",
        Type::Text if *ty != ast::DataType::Text => "varchar",
        ty => ty.name(),
    };
    Some(name.into())
}

/// Whether an expression has an aggregate function. Those of its subqueries are their own.
fn has_aggregate(e: &Ast) -> bool {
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
                Ast::Function(f) if self.0 == 0 && aggregate_kind(&f.name).is_some() => {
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
