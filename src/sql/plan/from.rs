//! The tables in FROM, and how they are joined.

use std::ops::ControlFlow;
use std::sync::Arc;

use sqlparser::ast::{self, Expr as Ast, Ident, SetExpr, TableFactor, Visit};

use super::computed::plan_function;
use super::{
    Computed, Derived, JoinKind, Joined, Tables, blank_query, plan_subquery, unsupported_clause,
};
use crate::sql::bind::{
    Binder, Found, Item, Merged, NamedTable, Scope, aggregate_name, function_name, name_of,
    set_function, split_name,
};
use crate::sql::catalog::Relation;
use crate::sql::error::{SqlError, code};
use crate::sql::expr::{CompareOp, Expr};
use crate::sql::name::PUBLIC;
use crate::sql::value::{Type, Value};

/// More tables than this can't be joined, because handling a join takes stack space for each.
pub(super) const MAX_TABLES: usize = 100;

/// What was found in FROM so far.
#[derive(Default)]
struct From {
    tables: Vec<Relation>,
    /// With the schemas of those without another name.
    names: Vec<(String, Option<String>)>,
    /// Of all tables together.
    columns: usize,
}

impl From {
    /// Adds a table. Also returns the function if that is one that needs the rows of the tables before it, whose columns are
    /// in `before`. Then the caller has to put it together with these, see [`Lateral`].
    fn add(
        &mut self,
        relation: &TableFactor,
        (before, by_row): (Scope, bool),
        known: &Tables,
        binder: &mut Binder,
    ) -> Result<(Joined, NamedTable, Option<Arc<Computed>>), SqlError> {
        let mut lateral = None;
        let query = query_of_call(relation).or_else(|| query_of_renamed(relation));
        let relation = query.as_ref().unwrap_or(relation);
        let named = match relation {
            TableFactor::Derived { .. } => {
                let (query, name, rows) = plan_derived(relation, (before, by_row), known, binder)?;
                // Several can be without a name, and nothing can be qualified with it.
                let name = name.unwrap_or_else(|| format!("\0{}", self.names.len()));
                match rows {
                    None => (Relation::Query(Arc::new(query)), name),
                    Some(rows) => {
                        let computed = Computed::of_query(query.name, query.columns, rows);
                        let computed = Arc::new(computed);
                        lateral = Some(computed.clone());
                        (Relation::Computed(computed), name)
                    }
                }
            }
            _ if let Some((computed, name, needs_rows)) =
                plan_function(relation, before, binder)? =>
            {
                let computed = Arc::new(computed);
                lateral = needs_rows.then(|| computed.clone());
                (Relation::Computed(computed), name)
            }
            _ => plan_table(relation, known)?,
        };
        let schema = match relation {
            TableFactor::Table {
                name, alias: None, ..
            } if !named.0.schema().is_empty() => Some(match known.is_in_view() {
                // It can be in another one now.
                true => split_name(name)?.0.unwrap_or_else(|| PUBLIC.into()),
                false => named.0.schema().into(),
            }),
            _ => None,
        };
        let (joined, named) = self.add_table(named, schema)?;
        Ok((joined, named, lateral))
    }

    fn add_table(
        &mut self,
        (table, name): (Relation, String),
        schema: Option<String>,
    ) -> Result<(Joined, NamedTable), SqlError> {
        // Two tables with the same name can be from different schemas.
        let mut others = self.names.iter().filter(|(other, _)| *other == name);
        if others.any(|(_, other)| schema.is_none() || other.is_none() || *other == schema) {
            let message = format!("table name \"{name}\" specified more than once");
            return Err(SqlError::new(code::DUPLICATE_ALIAS, message));
        }
        if self.names.len() == MAX_TABLES {
            let message = format!("a query can use at most {MAX_TABLES} tables");
            return Err(SqlError::new(code::TOO_COMPLEX, message));
        }
        self.names.push((name.clone(), schema.clone()));
        let named = NamedTable {
            name,
            schema,
            table: table.clone(),
            first: self.columns,
        };
        self.columns += table.columns().len();
        self.tables.push(table);
        Ok((Joined::Table(self.tables.len() - 1), named))
    }
}

/// Finds the tables in FROM and how they are joined, and lets the binder use the names of their columns.
pub(super) fn plan_from(
    list: &[ast::TableWithJoins],
    known: &Tables,
    binder: &mut Binder,
) -> Result<(Vec<Relation>, Option<Joined>), SqlError> {
    let mut from = From::default();
    let all = plan_items(list, &mut from, known, binder)?;
    Ok((from.tables, all))
}

/// The same for the other tables of an UPDATE or DELETE. The changed one comes last, but its names come first. Also returns
/// how many columns are before those of the changed table.
pub(super) fn plan_from_and(
    list: &[ast::TableWithJoins],
    changed: (Relation, String),
    known: &Tables,
    binder: &mut Binder,
) -> Result<(Vec<Relation>, Joined, usize), SqlError> {
    let mut from = From::default();
    let others = plan_items(list, &mut from, known, binder)?;
    let first = from.columns;
    let (changed, named) = {
        let schema = match &changed.0 {
            Relation::Table(t) if t.name.plain() == changed.1 => Some(t.name.schema().into()),
            _ => None,
        };
        from.add_table(changed, schema)?
    };
    let mut items = std::mem::take(&mut binder.scope).items;
    items.insert(
        0,
        Item {
            tables: vec![named],
            merged: Vec::new(),
        },
    );
    binder.scope = Scope::new(items);
    let joined = match others {
        None => changed,
        Some(others) => both(others, changed),
    };
    Ok((from.tables, joined, first))
}

fn plan_items(
    list: &[ast::TableWithJoins],
    from: &mut From,
    known: &Tables,
    binder: &mut Binder,
) -> Result<Option<Joined>, SqlError> {
    let mut items = Vec::new();
    let mut all: Option<Joined> = None;
    for item in list {
        let before = Scope::new(items.clone());
        let (relation, joins) = without_parentheses(item);
        let (mut joined, table, lateral) = from.add(relation, (before, false), known, binder)?;
        // Whether `joined` has the tables of the items before this one.
        let mut has_others = lateral.is_some();
        if let Some(function) = lateral {
            let lateral = Lateral::new(function, all.take(), JoinKind::Inner)?;
            joined = lateral.join(None, from, binder)?;
        }
        let mut names = Item {
            tables: vec![table],
            merged: Vec::new(),
        };
        // Whether a condition of a join has a subquery that needs the row.
        let mut has_dependent = false;
        for join in joins {
            let first = binder.subqueries.len();
            let (right, tables, lateral) = if let Some(inner) = in_parentheses(&join.relation) {
                let before: Vec<_> = items.iter().chain([&names]).cloned().collect();
                let (right, tables) = plan_inner(inner, &before, from, known, binder)?;
                (right, tables, None)
            } else {
                let before = items.iter().chain([&names]).cloned();
                let before = Scope::new(before.collect());
                let before = (before, has_subquery_on_left(join));
                let (right, table, lateral) = from.add(&join.relation, before, known, binder)?;
                (right, vec![table], lateral)
            };
            let is_inner_dependent = binder.has_dependent(first);
            let before = binder.subqueries.len();
            let (kind, on) = plan_join(join, &mut names, tables, binder)?;
            if is_inner_dependent && lateral.is_none() && kind != JoinKind::Inner {
                return Err(dependent_condition());
            }
            if has_others && matches!(kind, JoinKind::Right | JoinKind::Full) {
                let what = "RIGHT or FULL JOIN after something that uses columns of tables before the comma";
                return Err(SqlError::unsupported(what));
            }
            if let Some(function) = lateral {
                let on = match on {
                    // The rows without a match must stay, so the query itself leaves out what doesn't match.
                    Some(on) if kind == JoinKind::Left => {
                        let first = from.columns - function.columns.len();
                        binder.filter_lateral(&function, on, first)?
                    }
                    on => on,
                };
                // It may need the items before this one, too.
                let left = match all.take() {
                    None => joined,
                    Some(all) => both(all, joined),
                };
                has_others |= !items.is_empty();
                let lateral = Lateral::new(function, Some(left), kind)?;
                joined = lateral.join(on, from, binder)?;
                has_dependent = false;
                continue;
            }
            has_dependent |= binder.has_dependent(before);
            // Such a condition is checked when all tables are joined, which must not change the result.
            if has_dependent && !matches!(kind, JoinKind::Inner | JoinKind::Left)
                || kind == JoinKind::Left && binder.has_dependent(before)
            {
                return Err(dependent_condition());
            }
            joined = Joined::Join {
                kind,
                left: Box::new(joined),
                right: Box::new(right),
                on,
            };
        }
        items.push(names);
        all = Some(match all {
            None => joined,
            Some(left) => both(left, joined),
        });
    }
    binder.scope = Scope::new(items);
    Ok(all)
}

/// Whether this is a LEFT JOIN with a subquery in its ON. That can need the row, which is only possible within a query that runs
/// for each row.
fn has_subquery_on_left(join: &ast::Join) -> bool {
    use ast::JoinOperator as Op;
    let (Op::Left(ast::JoinConstraint::On(on)) | Op::LeftOuter(ast::JoinConstraint::On(on))) =
        &join.join_operator
    else {
        return false;
    };
    struct Queries;
    impl ast::Visitor for Queries {
        type Break = ();
        fn pre_visit_query(&mut self, _: &ast::Query) -> ControlFlow<()> {
            ControlFlow::Break(())
        }
    }
    on.visit(&mut Queries).is_break()
}

fn dependent_condition() -> SqlError {
    let what = "a subquery in the ON of an outer join, or before RIGHT or FULL JOIN, that uses columns of the joined tables";
    SqlError::unsupported(what).hint("Compute it in a query in FROM, and join that.")
}

/// The joins in parentheses, if this is that and nothing else.
fn in_parentheses(relation: &TableFactor) -> Option<&ast::TableWithJoins> {
    match relation {
        TableFactor::NestedJoin {
            table_with_joins,
            alias: None,
        } => Some(table_with_joins),
        _ => None,
    }
}

/// The first table and what is joined with it. `(a JOIN b) JOIN c` is the same as `a JOIN b JOIN c`.
fn without_parentheses(mut item: &ast::TableWithJoins) -> (&TableFactor, Vec<&ast::Join>) {
    let mut joins = vec![&item.joins];
    while let Some(inner) = in_parentheses(&item.relation) {
        joins.push(&inner.joins);
        item = inner;
    }
    (&item.relation, joins.into_iter().rev().flatten().collect())
}

/// Joins that others are joined with, as in `a LEFT JOIN (b JOIN c ON …) ON …`. Their conditions only know each other.
/// `outside` has the tables before the parentheses. A query after `LATERAL` can name them, too, but isn't possible then.
fn plan_inner(
    item: &ast::TableWithJoins,
    outside: &[Item],
    from: &mut From,
    known: &Tables,
    binder: &mut Binder,
) -> Result<(Joined, Vec<NamedTable>), SqlError> {
    let mut add = |relation: &TableFactor, before: Scope, binder: &mut Binder| {
        if let Some(inner) = in_parentheses(relation) {
            return plan_inner(inner, &before.items, from, known, binder);
        }
        let (joined, table, lateral) = from.add(relation, (before, false), known, binder)?;
        match lateral {
            None => Ok((joined, vec![table])),
            Some(_) => Err(SqlError::unsupported(
                "a function or query that uses columns of tables, in a join in parentheses",
            )),
        }
    };
    let (relation, joins) = without_parentheses(item);
    let first = binder.subqueries.len();
    let (mut joined, tables) = add(relation, Scope::new(outside.to_vec()), binder)?;
    let mut names = Item {
        tables,
        merged: Vec::new(),
    };
    for join in joins {
        let before = outside.iter().chain([&names]).cloned();
        let before = Scope::new(before.collect());
        let (right, tables) = add(&join.relation, before, binder)?;
        let (kind, on) = plan_join(join, &mut names, tables, binder)?;
        if !names.merged.is_empty() {
            let what = "USING in a join in parentheses";
            return Err(SqlError::unsupported(what).hint("Use ON."));
        }
        if kind != JoinKind::Inner && binder.has_dependent(first) {
            return Err(dependent_condition());
        }
        joined = Joined::Join {
            kind,
            left: Box::new(joined),
            right: Box::new(right),
            on,
        };
    }
    Ok((joined, names.tables))
}

fn both(left: Joined, right: Joined) -> Joined {
    Joined::Join {
        kind: JoinKind::Inner,
        left: Box::new(left),
        right: Box::new(right),
        on: None,
    }
}

/// A function in FROM that runs for every row of the tables before it.
struct Lateral {
    function: Arc<Computed>,
    left: Joined,
    kind: JoinKind,
}

impl Lateral {
    fn new(
        function: Arc<Computed>,
        left: Option<Joined>,
        kind: JoinKind,
    ) -> Result<Self, SqlError> {
        if matches!(kind, JoinKind::Right | JoinKind::Full) {
            let message =
                "what comes after RIGHT or FULL JOIN can't use columns of the tables before it";
            return Err(SqlError::new(code::BAD_REFERENCE, message));
        }
        Ok(Self {
            function,
            left: left.expect("it uses columns of tables before it"),
            kind,
        })
    }

    /// Makes one table of the function and of all others so far. It has the same columns in the same order.
    fn join(
        self,
        on: Option<Expr>,
        from: &mut From,
        binder: &mut Binder,
    ) -> Result<Joined, SqlError> {
        let is_left = self.kind == JoinKind::Left;
        let on = on.filter(|e| *e != Expr::Const(Value::Bool(true)));
        if is_left && on.is_some() {
            let what =
                "LEFT JOIN with a condition and a function that uses columns of other tables";
            return Err(SqlError::unsupported(what).hint("Only ON true is possible."));
        }
        from.tables.pop(); // This is the function.
        let tables = std::mem::take(&mut from.tables);
        let subqueries = std::mem::take(&mut binder.subqueries);
        let query = Derived::for_each_row(
            (tables, self.left),
            &self.function,
            is_left,
            on,
            &subqueries,
        );
        from.tables = vec![Relation::Query(Arc::new(query))];
        Ok(Joined::Table(0))
    }
}

/// Adds tables to those that they are joined with. Returns the condition.
fn plan_join(
    join: &ast::Join,
    names: &mut Item,
    tables: Vec<NamedTable>,
    binder: &mut Binder,
) -> Result<(JoinKind, Option<Expr>), SqlError> {
    use ast::JoinOperator as Op;
    let (kind, constraint) = match &join.join_operator {
        Op::Join(c) | Op::Inner(c) => (JoinKind::Inner, c),
        Op::Left(c) | Op::LeftOuter(c) => (JoinKind::Left, c),
        Op::Right(c) | Op::RightOuter(c) => (JoinKind::Right, c),
        Op::FullOuter(c) => (JoinKind::Full, c),
        Op::CrossJoin(ast::JoinConstraint::None) => {
            names.tables.extend(tables);
            return Ok((JoinKind::Inner, None));
        }
        _ => return Err(unsupported_clause(join)),
    };
    if join.global {
        return Err(unsupported_clause(join));
    }
    let columns = match constraint {
        ast::JoinConstraint::On(condition) => {
            names.tables.extend(tables);
            // It can use the tables that are joined here, but not others in FROM.
            binder.scope = Scope::new(vec![names.clone()]);
            let on = binder.bind_condition(condition, "JOIN/ON")?;
            return Ok((kind, Some(on)));
        }
        ast::JoinConstraint::Using(columns) => {
            let columns = columns.iter().map(|column| match split_name(column)? {
                (None, name) => Ok(name),
                _ => Err(unsupported_clause(join)),
            });
            columns.collect::<Result<Vec<_>, _>>()?
        }
        ast::JoinConstraint::Natural => {
            let columns = common_columns(names, &tables);
            if columns.is_empty() {
                names.tables.extend(tables);
                return Ok((kind, None));
            }
            columns
        }
        ast::JoinConstraint::UsingAlias(..) => return Err(unsupported_clause(join)),
        ast::JoinConstraint::None => {
            return Err(SqlError::new(code::SYNTAX, "a JOIN needs ON or USING"));
        }
    };

    let mut on: Option<Expr> = None;
    let mut merged: Vec<Merged> = Vec::new();
    for column in columns {
        let name = column;
        if merged.iter().any(|m| m.name == name) {
            let message = format!("column name \"{name}\" appears more than once in USING clause");
            return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
        }
        let missing = |side: &str| {
            let message = format!(
                "column \"{name}\" specified in USING clause does not exist in {side} table"
            );
            SqlError::new(code::NO_COLUMN, message)
        };
        let mut found = names.find(&name);
        let (left, size, mut hidden) = match found.next().ok_or_else(|| missing("left"))? {
            Found::Merged(m) => (m.value.clone(), m.size, Vec::new()),
            Found::Column(t, index) => (qualified(t, &name), 1, vec![t.first + index]),
        };
        if found.next().is_some() {
            let message =
                format!("common column name \"{name}\" appears more than once in left table");
            return Err(SqlError::new(code::AMBIGUOUS, message));
        }
        drop(found);
        let mut found = tables.iter().flat_map(|table| {
            let positions = table.table.positions(&name);
            positions.map(move |index| (table, index))
        });
        let (table, index) = found.next().ok_or_else(|| missing("right"))?;
        if found.next().is_some() {
            let message =
                format!("common column name \"{name}\" appears more than once in right table");
            return Err(SqlError::new(code::AMBIGUOUS, message));
        }
        drop(found);
        hidden.push(table.first + index);
        // What an earlier USING has merged is part of the new column.
        hidden.extend(
            names
                .merged
                .iter()
                .filter(|m| m.name == name)
                .flat_map(|m| m.hidden.clone()),
        );
        let right = qualified(table, &name);

        let mut both = names.clone();
        both.tables.extend(tables.iter().cloned());
        binder.scope = Scope::new(vec![both]);
        let sides = vec![binder.bind(&left)?, binder.bind(&right)?];
        let types = [sides[0].ty, sides[1].ty];
        let ty = match types[0] {
            // Of this and another text, Postgres takes the first one.
            Some(Type::Char(_)) if types[1] == Some(Type::Text) => Type::Char(0),
            _ => Binder::common_type(types, "JOIN/USING")?,
        };
        let is_varchar = sides[0].is_varchar && ty == Type::Text;
        // Not always as that type: a `real` and an `integer` are compared as `double precision`.
        let [a, b] = <[_; 2]>::try_from(sides).expect("two went in");
        let (a, b) = binder.pair("=", a, b)?;
        let same = Expr::Compare(CompareOp::Equal, a, b);
        on = Some(match on {
            None => same,
            Some(on) => Expr::And(Box::new(on), Box::new(same)),
        });
        let [left, right] =
            [(left, types[0]), (right, types[1])].map(|(e, from)| match (from, ty) {
                (Some(from), _) if from == ty => e,
                // They only have other lengths.
                (Some(Type::Char(_)), Type::Char(_)) => e,
                _ => cast_to(e, ty),
            });
        merged.push(Merged {
            name,
            value: match kind {
                // Equal numbers can look different, such as 1 and 1.00. Postgres shows the one that
                // has the type already.
                JoinKind::Inner if types[0] != Some(ty) && types[1] == Some(ty) => right,
                JoinKind::Inner | JoinKind::Left => left,
                JoinKind::Right => right,
                JoinKind::Full if is_varchar => ast::Expr::Cast {
                    kind: ast::CastKind::Cast,
                    expr: Box::new(coalesce(left, right)),
                    data_type: ast::DataType::Varchar(None),
                    format: None,
                },
                JoinKind::Full => coalesce(left, right),
                JoinKind::Semi | JoinKind::Anti => unreachable!("no statement names them"),
            },
            size: match kind {
                JoinKind::Full => size + 1,
                _ => size,
            },
            hidden,
        });
    }
    names.tables.extend(tables);
    names
        .merged
        .retain(|old| merged.iter().all(|new| new.name != old.name));
    merged.append(&mut names.merged);
    names.merged = merged;
    Ok((kind, on))
}

/// The names that columns of both sides have, in the order of the left one.
fn common_columns(left: &Item, right: &[NamedTable]) -> Vec<String> {
    let of_table = |table: &NamedTable| {
        let columns = table.table.columns().iter();
        let there = columns.filter(|column| !column.is_dropped());
        there.map(|c| c.name.clone()).collect::<Vec<_>>()
    };
    let merged = left.merged.iter().map(|m| m.name.clone());
    let mut names: Vec<String> = Vec::new();
    for name in merged.chain(left.tables.iter().flat_map(of_table)) {
        let mut right = right.iter();
        if !names.contains(&name) && right.any(|t| t.table.positions(&name).next().is_some()) {
            names.push(name);
        }
    }
    names
}

pub(super) fn qualified(table: &NamedTable, column: &str) -> Ast {
    // Another table can have the same name in another schema.
    let names = table
        .schema
        .as_deref()
        .into_iter()
        .chain([&*table.name, column]);
    let names = names.map(|name| Ident::with_quote('"', name));
    Ast::CompoundIdentifier(names.collect())
}

/// Different types only fit together if they are texts, numbers, or a date and a time. An oid is a number too.
fn cast_to(e: Ast, ty: Type) -> Ast {
    Ast::Cast {
        kind: ast::CastKind::Cast,
        expr: Box::new(e),
        data_type: match ty {
            Type::Text => ast::DataType::Text,
            Type::Char(_) => ast::DataType::Custom(vec![Ident::new("bpchar")].into(), Vec::new()),
            Type::Int4 => ast::DataType::Integer(None),
            Type::Int8 => ast::DataType::BigInt(None),
            Type::Numeric => ast::DataType::Numeric(ast::ExactNumberInfo::None),
            Type::Timestamptz => ast::DataType::Timestamp(None, ast::TimezoneInfo::Tz),
            Type::Timestamp => ast::DataType::Timestamp(None, ast::TimezoneInfo::None),
            Type::Real => ast::DataType::Real,
            Type::Double => ast::DataType::DoublePrecision,
            Type::Oid => ast::DataType::Custom(vec![Ident::new("oid")].into(), Vec::new()),
            ty => unreachable!("nothing is converted to {ty}"),
        },
        format: None,
    }
}

fn coalesce(a: Ast, b: Ast) -> Ast {
    let args = [a, b].map(|e| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)));
    Ast::Function(ast::Function {
        name: ast::ObjectName::from(vec![Ident::new("coalesce")]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: args.into(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

/// A function in FROM that returns a single value is a query of one row: `f(a) AS x` means
/// `LATERAL (SELECT f(a)) AS x (x)`. `None` for everything else.
fn query_of_call(from: &TableFactor) -> Option<TableFactor> {
    let (name, alias, args) = match from {
        TableFactor::Table {
            name,
            alias,
            args: Some(args),
            with_ordinality: false,
            ..
        } if args.settings.is_none() => (name, alias, &args.args),
        // It can use the tables before it anyway.
        TableFactor::Function {
            lateral: true,
            name,
            args,
            with_ordinality: false,
            alias,
        } => (name, alias, args),
        _ => return None,
    };
    let function = function_name(name)?;
    let is_known = set_function(&function).is_some() || aggregate_name(name).is_some();
    if is_known {
        return None;
    }
    let mut query = blank_query("SELECT f()");
    let SetExpr::Select(select) = &mut *query.body else {
        unreachable!("it is a SELECT");
    };
    if let [ast::SelectItem::UnnamedExpr(Ast::Function(call))] = &mut select.projection[..]
        && let ast::FunctionArguments::List(list) = &mut call.args
    {
        call.name.clone_from(name);
        list.args.clone_from(args);
    }
    let mut alias = alias.clone().unwrap_or_else(|| ast::TableAlias {
        explicit: true,
        name: Ident::with_quote('"', function),
        columns: Vec::new(),
        at: None,
    });
    if alias.columns.is_empty() {
        alias.columns.push(ast::TableAliasColumnDef {
            name: alias.name.clone(),
            data_type: None,
        });
    }
    Some(TableFactor::Derived {
        lateral: true,
        subquery: Box::new(query),
        alias: Some(alias),
        sample: None,
    })
}

/// A table whose columns get other names: `t AS x (a, b)` means `(SELECT * FROM t) AS x (a, b)`. `None` for everything else.
fn query_of_renamed(from: &TableFactor) -> Option<TableFactor> {
    let mut plain = from.clone();
    let TableFactor::Table {
        alias, args: None, ..
    } = &mut plain
    else {
        return None;
    };
    let alias = alias.take_if(|alias| !alias.columns.is_empty())?;
    let mut query = blank_query("SELECT * FROM t");
    let SetExpr::Select(select) = &mut *query.body else {
        unreachable!("it is a SELECT");
    };
    select.from[0].relation = plain;
    Some(TableFactor::Derived {
        lateral: false,
        subquery: Box::new(query),
        alias: Some(alias),
        sample: None,
    })
}

/// Resolves a query in FROM. Also returns its name, if it has one, and an expression with its rows if it uses columns of the
/// tables before it. After `LATERAL`, it can. With `by_row`, such a query always gives that expression.
fn plan_derived(
    from: &TableFactor,
    (before, by_row): (Scope, bool),
    known: &Tables,
    binder: &mut Binder,
) -> Result<(Derived, Option<String>, Option<Expr>), SqlError> {
    let TableFactor::Derived {
        lateral,
        subquery,
        alias,
        sample: None,
    } = from
    else {
        return Err(unsupported_clause(from));
    };
    let mut names = Vec::new();
    if let Some(alias) = alias {
        if alias.at.is_some() || alias.columns.iter().any(|c| c.data_type.is_some()) {
            return Err(unsupported_clause(from));
        }
        names.extend(alias.columns.iter().map(|c| name_of(&c.name)));
    }
    let alias = alias.as_ref().map(|alias| name_of(&alias.name));
    let (select, rows) = match lateral {
        true if before.tables().next().is_some() => {
            binder.bind_lateral(subquery, before, by_row)?
        }
        _ => {
            let select = plan_subquery(subquery, known, binder.params, binder.around)?;
            (select, None)
        }
    };
    let name = alias.clone().unwrap_or("unnamed_subquery".into());
    Ok((Derived::new(name, select, names)?, alias, rows))
}

/// Finds a table, and the name that its columns can be qualified with.
pub(super) fn plan_table(
    from: &TableFactor,
    known: &Tables,
) -> Result<(Relation, String), SqlError> {
    let TableFactor::Table {
        name,
        alias,
        args,
        // `ONLY t` and `t *` are about tables that inherit from it, and there are none.
        inheritance,
        ..
    } = from
    else {
        return Err(match from {
            TableFactor::NestedJoin { .. } => SqlError::unsupported("a join in parentheses"),
            TableFactor::Derived { .. } => {
                SqlError::new(code::SYNTAX, "this needs a table and not a query")
            }
            _ => unsupported_clause(from),
        });
    };
    let mut understood = blank_query("SELECT 1 FROM t");
    let SetExpr::Select(s) = &mut *understood.body else {
        unreachable!("it is a SELECT");
    };
    let mut blank = s.from.remove(0).relation;
    if let TableFactor::Table {
        name: blank_name,
        alias: blank_alias,
        args: blank_args,
        inheritance: blank_inheritance,
        ..
    } = &mut blank
    {
        *blank_inheritance = *inheritance;
        blank_args.clone_from(args);
        blank_name.clone_from(name);
        blank_alias.clone_from(alias);
    }
    let table_alias = match alias {
        Some(a) if a.columns.is_empty() && a.at.is_none() => Some(name_of(&a.name)),
        None => None,
        Some(_) => return Err(unsupported_clause(from)),
    };
    if blank != *from {
        return Err(unsupported_clause(from));
    }
    let (schema, name) = split_name(name)?;
    if let Some(args) = args {
        let args = args.args.iter().map(|arg| arg.to_string());
        let call = format!("{name}({})", args.collect::<Vec<_>>().join(", "));
        return Err(SqlError::new(
            code::NO_FUNCTION,
            format!("function {call} does not exist"),
        ));
    }
    let table = known.find(schema.as_deref(), &name)?;
    Ok((table, table_alias.unwrap_or(name)))
}
