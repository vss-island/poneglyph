//! INSERT, UPDATE and DELETE.

use sqlparser::ast::{self, Expr as Ast, SelectItem, SetExpr, Statement as Sql};

use super::from::plan_table;
use super::parse::parse;
use super::query::expand_wildcards;
use super::{
    Change, Insert, MAX_CHANGED, OutputColumn, Returning, Select, blank_query, unsupported_clause,
};
use crate::sql::bind::{Binder, Scope, name_of, split_name};
use crate::sql::catalog::{Catalog, Column, Default, Relation};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::{Expr, Function};
use crate::sql::value::{Type, Value};

pub(super) fn plan_insert(
    insert: &ast::Insert,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Insert, SqlError> {
    let mut understood = match parse("INSERT INTO t VALUES (1)").map(|mut s| s.pop()) {
        Ok(Some(Sql::Insert(insert))) => insert,
        other => unreachable!("{other:?}"),
    };
    understood.table.clone_from(&insert.table);
    understood.columns.clone_from(&insert.columns);
    understood.source.clone_from(&insert.source);
    understood.on.clone_from(&insert.on);
    understood.returning.clone_from(&insert.returning);
    if understood != *insert {
        return Err(unsupported_clause(insert));
    }
    let ast::TableObject::TableName(name) = &insert.table else {
        return Err(unsupported_clause(insert));
    };
    let (schema, name) = split_name(name)?;
    let Relation::Table(table) = catalog.find(schema.as_deref(), &name)? else {
        let message = format!("cannot insert into \"{name}\"");
        return Err(SqlError::new(code::UNSUPPORTED, message));
    };

    // The table's column for each value of a row.
    let mut targets = Vec::new();
    for column in &insert.columns {
        let (None, column) = split_name(column)? else {
            return Err(SqlError::unsupported(format!("the column name {column}")));
        };
        let index = table.column(&column).ok_or_else(|| {
            let message = format!("column \"{column}\" of relation \"{name}\" does not exist");
            SqlError::new(code::NO_COLUMN, message)
        })?;
        if targets.contains(&index) {
            let message = format!("column \"{column}\" specified more than once");
            return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
        }
        targets.push(index);
    }
    let all_columns = targets.is_empty();
    if all_columns {
        targets = (0..table.columns.len()).collect();
    }

    let Some(source) = &insert.source else {
        return Err(SqlError::unsupported("INSERT without VALUES"));
    };
    let SetExpr::Values(values) = &*source.body else {
        return Err(SqlError::unsupported("INSERT … SELECT"));
    };
    let mut blank = blank_query("VALUES (1)");
    blank.body.clone_from(&source.body);
    if blank != **source {
        return Err(unsupported_clause(insert));
    }
    let mut binder = Binder {
        params,
        scope: Scope::default(),
        grouping: None,
    };
    let mut rows = Vec::new();
    for values in &values.rows {
        let values = &values.content;
        if values.len() > targets.len() || values.len() < targets.len() && !all_columns {
            let more = if values.len() > targets.len() {
                "expressions than target columns"
            } else {
                "target columns than expressions"
            };
            return Err(SqlError::new(
                code::SYNTAX,
                format!("INSERT has more {more}"),
            ));
        }
        let mut row: Vec<Expr> = table.columns.iter().map(default_value).collect();
        for (value, index) in values.iter().zip(&targets) {
            if is_default(value) {
                continue;
            }
            row[*index] = bind_new_value(&mut binder, value, &table.columns[*index])?;
        }
        rows.push(row);
    }

    let skip_existing = match &insert.on {
        None => false,
        Some(ast::OnInsert::OnConflict(conflict)) => {
            if conflict.action != ast::OnConflictAction::DoNothing {
                return Err(SqlError::unsupported("ON CONFLICT DO UPDATE"));
            }
            match &conflict.conflict_target {
                None => {}
                Some(ast::ConflictTarget::Columns {
                    columns,
                    predicate: None,
                }) => {
                    let mut named: Vec<_> =
                        columns.iter().map(|c| table.column(&name_of(c))).collect();
                    let mut key: Vec<_> = table.key.iter().map(|i| Some(*i)).collect();
                    named.sort();
                    key.sort();
                    if named != key {
                        let message = "ON CONFLICT must name the columns of the primary key";
                        return Err(SqlError::new(code::BAD_REFERENCE, message));
                    }
                }
                Some(_) => return Err(unsupported_clause(insert)),
            }
            true
        }
        Some(_) => return Err(unsupported_clause(insert)),
    };

    let returning = match &insert.returning {
        None => None,
        Some(items) => {
            binder.scope = Scope::of(&name, &table);
            let returning = plan_returning(items, &mut binder)?;
            Some(returning)
        }
    };
    Ok(Insert {
        table,
        rows,
        skip_existing,
        returning,
    })
}

fn plan_returning(items: &[SelectItem], binder: &mut Binder) -> Result<Returning, SqlError> {
    let mut returning = Returning {
        output: Vec::new(),
        columns: Vec::new(),
    };
    for (e, name) in expand_wildcards(items, binder)? {
        let (expr, ty) = binder.bind_output(&e)?;
        returning.output.push(expr);
        returning.columns.push(OutputColumn { name, ty });
    }
    Ok(returning)
}

/// Resolves an expression whose value goes into a column.
fn bind_new_value(binder: &mut Binder, value: &Ast, column: &Column) -> Result<Expr, SqlError> {
    let bound = binder.bind(value)?;
    binder.convert(bound, column.ty, true).map_err(|mut e| {
        if e.code == code::TYPE_MISMATCH {
            e.message = format!("column \"{}\": {}", column.name, e.message);
        }
        e
    })
}

pub(super) fn plan_update(
    update: &ast::Update,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Change, SqlError> {
    let mut understood = match parse("UPDATE t SET a = 1").map(|mut s| s.pop()) {
        Ok(Some(Sql::Update(update))) => update,
        other => unreachable!("{other:?}"),
    };
    understood.table.clone_from(&update.table);
    understood.assignments.clone_from(&update.assignments);
    understood.selection.clone_from(&update.selection);
    understood.returning.clone_from(&update.returning);
    if understood != *update {
        return Err(match update.from {
            Some(_) => SqlError::unsupported("UPDATE … FROM"),
            None => unsupported_clause(update),
        });
    }
    let set = Some(update.assignments.as_slice());
    let (condition, returning) = (update.selection.as_ref(), update.returning.as_deref());
    plan_change(&update.table, set, condition, returning, catalog, params)
}

pub(super) fn plan_delete(
    delete: &ast::Delete,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Change, SqlError> {
    let mut understood = match parse("DELETE FROM t").map(|mut s| s.pop()) {
        Ok(Some(Sql::Delete(delete))) => delete,
        other => unreachable!("{other:?}"),
    };
    understood.from.clone_from(&delete.from);
    understood.selection.clone_from(&delete.selection);
    understood.returning.clone_from(&delete.returning);
    if understood != *delete {
        return Err(match delete.using {
            Some(_) => SqlError::unsupported("DELETE … USING"),
            None => unsupported_clause(delete),
        });
    }
    let ast::FromTable::WithFromKeyword(from) = &delete.from else {
        return Err(unsupported_clause(delete));
    };
    let [from] = from.as_slice() else {
        return Err(unsupported_clause(delete));
    };
    let (condition, returning) = (delete.selection.as_ref(), delete.returning.as_deref());
    plan_change(from, None, condition, returning, catalog, params)
}

/// Resolves an UPDATE, or a DELETE if there is nothing to set.
fn plan_change(
    from: &ast::TableWithJoins,
    set: Option<&[ast::Assignment]>,
    condition: Option<&Ast>,
    returning: Option<&[SelectItem]>,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Change, SqlError> {
    if !from.joins.is_empty() {
        return Err(unsupported_clause(from));
    }
    let (relation, name) = plan_table(&from.relation, catalog)?;
    let Relation::Table(table) = relation else {
        let message = format!("cannot change \"{}\"", relation.name());
        return Err(SqlError::new(code::UNSUPPORTED, message));
    };
    let mut binder = Binder {
        params,
        scope: Scope::of(&name, &table),
        grouping: None,
    };
    let count = table.columns.len();
    let mut output: Vec<Expr> = (0..=count).map(Expr::Column).collect();
    let mut targets = Vec::new();
    for assignment in set.unwrap_or_default() {
        let ast::AssignmentTarget::ColumnName(column) = &assignment.target else {
            return Err(SqlError::unsupported("SET with several columns at once"));
        };
        let (None, column) = split_name(column)? else {
            return Err(SqlError::unsupported(format!("the column name {column}"))
                .hint("Name the column without its table."));
        };
        let index = table.column(&column).ok_or_else(|| {
            let message = format!(
                "column \"{column}\" of relation \"{}\" does not exist",
                table.name
            );
            SqlError::new(code::NO_COLUMN, message)
        })?;
        if targets.contains(&index) {
            let message = format!("multiple assignments to same column \"{column}\"");
            return Err(SqlError::new(code::SYNTAX, message));
        }
        targets.push(index);
        let column = &table.columns[index];
        output.push(if is_default(&assignment.value) {
            default_value(column)
        } else {
            bind_new_value(&mut binder, &assignment.value, column)?
        });
    }
    let filter = condition.map(|e| binder.bind_condition(e, "WHERE"));
    let filter = filter.transpose()?;
    let returning = returning.map(|items| plan_returning(items, &mut binder));
    let returning = returning.transpose()?;
    Ok(Change {
        table: table.clone(),
        rows: Select {
            tables: vec![Relation::Table(table)],
            joined: None,
            filter,
            grouping: None,
            having: None,
            output,
            columns: Vec::new(),
            order: Vec::new(),
            // With more rows the commit would be refused anyway, and all of them might not fit in
            // memory.
            limit: Some(Expr::Const(Value::Int(MAX_CHANGED as i64 + 1))),
            offset: None,
        },
        set: set.map(|_| targets),
        returning,
    })
}

fn is_default(e: &Ast) -> bool {
    matches!(e, Ast::Identifier(name) if name.quote_style.is_none() && name_of(name) == "default")
}

fn default_value(column: &Column) -> Expr {
    match &column.default {
        None => Expr::Const(Value::Null),
        Some(Default::Constant(value)) => Expr::Const(value.clone()),
        Some(Default::Now) => Expr::Call(Function::Now, Vec::new()),
        Some(Default::UuidV7) => Expr::Call(Function::UuidV7, Vec::new()),
        Some(Default::UuidV4) => Expr::Call(Function::UuidV4, Vec::new()),
    }
}
