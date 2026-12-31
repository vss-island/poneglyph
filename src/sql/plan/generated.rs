//! `GENERATED ALWAYS AS (…) STORED`.

use std::sync::Arc;

use sqlparser::ast::Expr as Ast;

use super::check::bind_fixed;
use super::parse::parse_expression;
use super::schema::with_schemas_of_types;
use super::write::convert_new_value;
use crate::sql::catalog::{Default, Table};
use crate::sql::enums::Types;
use crate::sql::error::{SqlError, code};
use crate::sql::generated::Generated;

/// What a column gets first. [`resolve_generated`] looks for the columns once they are all known.
pub(super) fn plan_generated(e: &Ast, types: &Types) -> Default {
    Default::Generated(Generated::unresolved(
        with_schemas_of_types(e, types).to_string(),
    ))
}

/// Like [`resolve_generated`], for a definition that isn't stored yet.
pub(super) fn resolve_new_generated(table: &mut Arc<Table>, types: &Types) -> Result<(), SqlError> {
    resolve_generated(table, types)?;
    // Only the text is stored, so it must mean the same when it is read again. Then only the types of the columns are known.
    let mut again = table.clone();
    let is_readable = resolve_generated(&mut again, &Types::of(&table.columns)).is_ok();
    if is_readable && again.generated().eq(table.generated()) {
        return Ok(());
    }
    let what = "a generated column with a type that no column of the table has";
    Err(SqlError::unsupported(what))
}

/// Resolves the expressions of all columns that are worked out.
pub(crate) fn resolve_generated(table: &mut Arc<Table>, types: &Types) -> Result<(), SqlError> {
    let mut resolved = Vec::new();
    for (index, generated) in table.generated() {
        let column = &table.columns[index];
        let e = parse_expression(&generated.sql)?;
        let value = bind_fixed(table, &e, types, "a generated column", |binder, e| {
            let bound = binder.bind(e)?;
            // The type can get more labels, and no row is written again then.
            if binder.lists_labels {
                let what = "a generated column with all values of an enum";
                return Err(SqlError::unsupported(what));
            }
            convert_new_value(binder, bound, column)
        })?;
        let new = Generated::new(generated.sql.clone(), value);
        let mut reads = new.reads.iter().map(|read| &table.columns[*read]);
        if let Some(other) = reads.find(|other| other.generated().is_some()) {
            let message = format!(
                "cannot use generated column \"{}\" in column generation expression",
                other.name
            );
            return Err(SqlError::new(code::BAD_DEFINITION, message)
                .hint("A generated column cannot reference another generated column."));
        }
        resolved.push((index, new));
    }
    if !resolved.is_empty() {
        let table = Arc::make_mut(table);
        for (index, new) in resolved {
            table.columns[index].default = Some(Default::Generated(new));
        }
    }
    Ok(())
}
