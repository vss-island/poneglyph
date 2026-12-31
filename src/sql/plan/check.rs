//! The conditions of `CHECK`.

use std::ops::ControlFlow;
use std::sync::Arc;

use sqlparser::ast::{self, AccessExpr, Expr as Ast, Ident};

use super::create_table::{check_name, unsupported_constraint};
use super::parse::parse_expression;
use super::schema::with_schemas_of_types;
use crate::sql::bind::{Binder, Scope, name_of, name_with_dots};
use crate::sql::catalog::{Check, Table};
use crate::sql::enums::Types;
use crate::sql::error::{SqlError, code};
use crate::sql::expr::{Expr, Function};
use crate::sql::name::Name;

/// Resolves new `CHECK`s of a table, and gives names to those without one. Returns them with those that it has
/// already.
pub(super) fn plan_checks(
    table: &Arc<Table>,
    constraints: &[(Option<&Ident>, &ast::CheckConstraint)],
    types: &Types,
) -> Result<Vec<Check>, SqlError> {
    let mut checks = table.checks.clone();
    for (name, constraint) in constraints {
        if constraint.no_inherit || constraint.enforced.is_some() {
            return Err(unsupported_constraint(*constraint));
        }
        let condition = bind_check(table, &constraint.expr, types)?;
        let sql = with_schemas_of_types(&*constraint.expr, types).to_string();
        // Only the text is stored, so it must mean the same when it is read again.
        if check_condition(table, &sql).ok().as_ref() != Some(&condition) {
            return Err(unsupported_constraint(*constraint));
        }
        let is_taken = |name: &str| checks.iter().any(|check| check.name == name);
        let name = match name {
            Some(name) => {
                let name = name_of(name);
                check_name(&name)?;
                if is_taken(&name) {
                    let message = format!("check constraint \"{name}\" already exists");
                    return Err(SqlError::new(code::DUPLICATE_OBJECT, message));
                }
                name
            }
            None => {
                let mut columns = condition.columns();
                columns.sort_unstable();
                columns.dedup();
                let column = match *columns {
                    [index] => Some(&*table.columns[index].name),
                    _ => None,
                };
                constraint_name(table.name.plain(), column, "check", is_taken)
            }
        };
        checks.push(Check::new(name, sql, condition));
    }
    checks.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(checks)
}

/// The name that Postgres gives to a constraint. If it is taken, it gets a number.
pub(super) fn constraint_name(
    table: &str,
    column: Option<&str>,
    label: &str,
    is_taken: impl Fn(&str) -> bool,
) -> String {
    let labels = (0..).map(|n| match n {
        0 => label.into(),
        n => format!("{label}{n}"),
    });
    let mut names = labels.map(|label| short_name(table, column, &label));
    names.find(|name| !is_taken(name)).expect("endless")
}

/// The name of a constraint. It has at most 63 bytes, so the longer one of the two other
/// names is cut.
fn short_name(table: &str, column: Option<&str>, label: &str) -> String {
    let room = 63 - 1 - label.len() - usize::from(column.is_some());
    let mut lengths = [table.len(), column.map_or(0, str::len)];
    while lengths[0] + lengths[1] > room {
        let longer = usize::from(lengths[0] <= lengths[1]);
        lengths[longer] -= 1;
    }
    let start = |name: &str, length: usize| {
        let ends = name.char_indices().map(|(at, c)| at + c.len_utf8());
        let end = ends.take_while(|end| *end <= length).last();
        name[..end.unwrap_or(0)].to_string()
    };
    let table = start(table, lengths[0]);
    match column {
        Some(column) => format!("{table}_{}_{label}", start(column, lengths[1])),
        None => format!("{table}_{label}"),
    }
}

/// Reads the stored condition of a `CHECK`.
pub(crate) fn check_condition(table: &Arc<Table>, sql: &str) -> Result<Expr, SqlError> {
    let condition = parse_expression(sql)?;
    bind_check(table, &condition, &Types::of(&table.columns))
}

/// Puts together the name before the `[` in `t.a[1]`.
fn join_names(condition: &mut Ast) {
    // What is in an expression is visited before the expression.
    let _ = ast::visit_expressions_mut(condition, |e| {
        if let Ast::CompoundFieldAccess { root, access_chain } = e {
            let is_dot = |part: &&AccessExpr| matches!(part, AccessExpr::Dot(_));
            let dots = access_chain.iter().take_while(is_dot).count();
            if let Some(name) = name_with_dots(root, &access_chain[..dots]).filter(|_| dots > 0) {
                **root = Ast::CompoundIdentifier(name);
                access_chain.drain(..dots);
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// The text of an expression without the name of the table before those of its columns.
pub(in crate::sql) fn without_table(sql: &str) -> Result<String, SqlError> {
    let mut e = parse_expression(sql)?;
    join_names(&mut e);
    let _ = ast::visit_expressions_mut(&mut e, |e| {
        if let Ast::CompoundIdentifier(names) = e
            && let Some(column) = names.pop()
        {
            *e = Ast::Identifier(column);
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(e.to_string())
}

/// The text of a condition after a column or its table got another name.
pub(in crate::sql) fn renamed_condition(
    sql: &str,
    column: Option<(&str, &str)>,
    table: Option<&Name>,
) -> Result<String, SqlError> {
    let mut condition = parse_expression(sql)?;
    let new = |name: &str| Ident::with_quote('"', name);
    let rename = |ident: &mut Ident| {
        if let Some((from, to)) = column
            && name_of(ident) == from
        {
            *ident = new(to);
        }
    };
    join_names(&mut condition);
    let _ = ast::visit_expressions_mut(&mut condition, |e| {
        match e {
            Ast::Identifier(name) => rename(name),
            Ast::CompoundIdentifier(names) => {
                if let [schema @ .., of, name] = &mut names[..] {
                    rename(name);
                    if let Some(table) = table {
                        *of = new(table.plain());
                        if let [.., schema] = schema {
                            *schema = new(table.schema());
                        }
                    }
                }
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    Ok(condition.to_string())
}

fn bind_check(table: &Arc<Table>, condition: &Ast, types: &Types) -> Result<Expr, SqlError> {
    bind_fixed(table, condition, types, "a CHECK", |binder, condition| {
        binder.bind_condition(condition, "CHECK")
    })
}

/// Resolves an expression about a row, which must always have the same value for the same row. `what` is what it is for.
pub(super) fn bind_fixed(
    table: &Arc<Table>,
    e: &Ast,
    types: &Types,
    what: &str,
    bind: impl FnOnce(&mut Binder, &Ast) -> Result<Expr, SqlError>,
) -> Result<Expr, SqlError> {
    let mut params = Vec::new();
    let mut around = Vec::new();
    let mut binder = Binder::new(
        &mut params,
        &mut around,
        Scope::of(table.name.plain(), table),
        None,
    );
    binder.types = types;
    let mut bound = bind(&mut binder, e)?;
    if !params.is_empty() {
        let message = format!("there is no parameter ${}", params.len());
        return Err(SqlError::new(code::NO_PARAMETER, message));
    }
    // A row that is there must stay right, and all shards and copies must agree about it.
    let mut varies = false;
    bound.visit(&mut |e| {
        varies |= matches!(
            e,
            Expr::Call(
                Function::Now
                    | Function::UuidV7
                    | Function::UuidV4
                    | Function::UuidV7Beside
                    | Function::Random
                    | Function::Clock
                    | Function::StatementNow,
                _
            )
        );
    });
    if bound.has(|e| matches!(e, Expr::Catalog(function, ..) if function.has_effect())) {
        return Err(SqlError::unsupported(format!(
            "{what} with a function that does more than compute a value"
        )));
    }
    if bound.looks_up() {
        return Err(SqlError::unsupported(format!(
            "{what} that looks at the system tables"
        )));
    }
    if varies {
        return Err(SqlError::unsupported(format!(
            "{what} with the time or random values"
        )));
    }
    Ok(bound)
}
