//! `PREPARE` and `EXECUTE`. The session has the statements, so it does most of the work.

use sqlparser::ast::{self, Expr as Ast, Statement as Sql};

use super::{Select, Tables};
use crate::sql::bind::{Binder, Scope, column_type};
use crate::sql::catalog::Catalog;
use crate::sql::enums::Types;
use crate::sql::error::{SqlError, code};
use crate::sql::value::Type;

/// The types that a `PREPARE` gives its parameters. For others, the statement decides.
pub(crate) fn parameter_types(
    types: &[ast::DataType],
    known: &Types,
) -> Result<Vec<Option<Type>>, SqlError> {
    let types = types.iter().map(|ty| match ty {
        ast::DataType::Custom(name, _) if name.to_string() == "unknown" => Ok(None),
        ty => column_type(ty, known).map(|(ty, _)| Some(ty)),
    });
    types.collect()
}

/// Whether it can be prepared.
pub(crate) fn check_preparable(statement: &Sql) -> Result<(), SqlError> {
    let is_known = matches!(
        statement,
        Sql::Query(_) | Sql::Insert(_) | Sql::Update(_) | Sql::Delete(_) | Sql::Merge(_)
    );
    if is_known {
        return Ok(());
    }
    let text = statement.to_string();
    let word = text.split_whitespace().next().unwrap_or_default();
    Err(SqlError::new(
        code::SYNTAX,
        format!("syntax error at or near \"{word}\""),
    ))
}

/// A query with one row, which has the arguments of an `EXECUTE` as values of these types.
pub(crate) fn plan_arguments(
    name: &str,
    args: &[Ast],
    types: &[Type],
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Select, SqlError> {
    if args.len() != types.len() {
        let message = format!("wrong number of parameters for prepared statement \"{name}\"");
        let hint = format!("Expected {} but got {}.", types.len(), args.len());
        return Err(SqlError::new(code::SYNTAX, message).hint(hint));
    }
    let tables = Tables::new(catalog);
    let mut around = Vec::new();
    let mut binder = Binder::new(params, &mut around, Scope::default(), Some(&tables));
    let mut select = Select::nothing();
    for (index, (arg, ty)) in args.iter().zip(types).enumerate() {
        let value = binder.bind(arg)?;
        if !binder.subqueries.is_empty() {
            let message = "cannot use subquery in EXECUTE parameter";
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        let from = value.ty;
        let value = binder.convert(value, *ty, true).map_err(|e| match from {
            Some(from) if e.code == code::TYPE_MISMATCH => {
                let number = index + 1;
                let message = format!(
                    "parameter ${number} of type {from} cannot be coerced to the expected type {ty}"
                );
                SqlError::new(code::TYPE_MISMATCH, message)
                    .hint("You will need to rewrite or cast the expression.")
            }
            _ => e,
        })?;
        select.output.push(value);
    }
    Ok(select)
}
