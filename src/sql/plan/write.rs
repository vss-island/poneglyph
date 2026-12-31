//! INSERT, UPDATE and DELETE.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use sqlparser::ast::{self, Expr as Ast, SelectItem, SetExpr, Statement as Sql};

use super::computed_index::conflict_with;
use super::from::{plan_from_and, plan_table};
use super::parse::{PUT, conflict_target, parse};
use super::query::expand_wildcards;
use super::subquery::plan_source;
use super::{
    Change, Conflict, Derived, Insert, MAX_CHANGED, OnConflict, Order, OutputColumn, Returning,
    Select, SortKey, Tables, blank_query, unsupported_clause,
};
use crate::numbers::TableNumber;
use crate::sql::bind::{
    Binder, Scope, Typed, items_of, name_of, split_name, wrong_number_of_values,
};
use crate::sql::catalog::{Column, Default, Numbered, Relation, Table, Unique, UniqueKind};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::{Expr, Function};
use crate::sql::needs::{self, Need};
use crate::sql::rights::Rights;
use crate::sql::system::{CatalogFunction, Known, oid_of};
use crate::sql::value::{Type, Value};

pub(super) fn plan_insert(
    insert: &ast::Insert,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
) -> Result<Insert, SqlError> {
    let mut understood = match parse("INSERT INTO t VALUES (1)").map(|mut s| s.pop()) {
        Ok(Some(Sql::Insert(insert))) => insert,
        other => unreachable!("{other:?}"),
    };
    understood.table.clone_from(&insert.table);
    understood.table_alias.clone_from(&insert.table_alias);
    understood.columns.clone_from(&insert.columns);
    understood.source.clone_from(&insert.source);
    understood.overriding.clone_from(&insert.overriding);
    understood.on.clone_from(&insert.on);
    understood.returning.clone_from(&insert.returning);
    if understood != *insert {
        return Err(unsupported_clause(insert));
    }
    let ast::TableObject::TableName(name) = &insert.table else {
        return Err(unsupported_clause(insert));
    };
    let (schema, name) = split_name(name)?;
    let Relation::Table(table) = tables.catalog.find(schema.as_deref(), &name)? else {
        let message = format!("cannot insert into \"{name}\"");
        return Err(SqlError::new(code::UNSUPPORTED, message));
    };

    // What the rest of the statement calls the table.
    let alias = match &insert.table_alias {
        Some(alias) => name_of(&alias.alias),
        None => name.clone(),
    };

    // The table's column for each value of a row.
    let mut targets = named_columns(&table, &name, &insert.columns)?;
    let all_columns = targets.is_empty();
    if all_columns {
        targets = table.visible_columns().map(|(index, _)| index).collect();
    }

    let is_generated = |index: usize| table.columns[index].identity() == Some(Numbered::Always);
    let check_chosen = |index: usize| {
        if table.columns[index].generated().is_some() {
            let column = &table.columns[index].name;
            let message = format!("cannot insert a non-DEFAULT value into column \"{column}\"");
            return Err(SqlError::new(code::IDENTITY, message)
                .hint(format!("Column \"{column}\" is a generated column.")));
        }
        if insert.overriding.is_some() || !is_generated(index) {
            return Ok(());
        }
        let column = &table.columns[index].name;
        let message = format!("cannot insert a non-DEFAULT value into column \"{column}\"");
        Err(SqlError::new(code::IDENTITY, message)
            .hint("It is GENERATED ALWAYS. Use OVERRIDING SYSTEM VALUE to insert it nevertheless."))
    };
    // Then what the statement says for these doesn't count.
    let is_ignored = |index: usize| {
        insert.overriding == Some(ast::InsertOverriding::User)
            && table.columns[index].identity().is_some()
    };
    let check_count = |count: usize| {
        let more = match count.cmp(&targets.len()) {
            Ordering::Greater => "expressions than target columns",
            Ordering::Less if !all_columns => "target columns than expressions",
            _ => return Ok(()),
        };
        let message = format!("INSERT has more {more}");
        Err(SqlError::new(code::SYNTAX, message))
    };
    let mut around = Vec::new();
    let mut binder = Binder::new(params, &mut around, Scope::default(), Some(tables));
    let all = 0..table.columns.len();
    let defaults: Vec<Expr> = all.map(|index| default_value(&table, index)).collect();
    let mut query = Select::nothing();
    let mut rows = None;
    // How many columns the statement has values for.
    let mut count = 0;
    let values = insert.source.as_ref().map(|source| (source, &*source.body));
    if let Some((source, SetExpr::Values(values))) = values {
        let mut blank = blank_query("VALUES (1)");
        blank.body.clone_from(&source.body);
        if blank != **source {
            return Err(unsupported_clause(insert));
        }
        let rows = rows.insert(Vec::new());
        for values in &values.rows {
            let values = &values.content;
            check_count(values.len())?;
            count = count.max(values.len());
            let mut row = defaults.clone();
            for (value, index) in values.iter().zip(&targets) {
                if is_default(value) {
                    continue;
                }
                check_chosen(*index)?;
                let before = binder.subqueries.len();
                let value = bind_new_value(&mut binder, value, &table.columns[*index])?;
                if is_ignored(*index) {
                    // Nor do its subqueries run.
                    binder.subqueries.truncate(before);
                } else {
                    row[*index] = value;
                }
            }
            rows.push(row);
        }
    } else if let Some((source, _)) = values {
        let types: Vec<_> = targets.iter().map(|i| table.columns[*i].ty).collect();
        let source = plan_source(source, tables, binder.params, binder.around, &types)?;
        check_count(source.columns.len())?;
        count = source.columns.len();
        query.output = defaults;
        for (position, (from, index)) in source.columns.iter().zip(&targets).enumerate() {
            let value = Typed::new(Expr::Column(position), from.ty);
            check_chosen(*index)?;
            let value = convert_new_value(&mut binder, value, &table.columns[*index])?;
            if !is_ignored(*index) {
                query.output[*index] = value;
            }
        }
        // With more, the commit would be refused anyway.
        query.limit = Some(Expr::Const(Value::Int(MAX_CHANGED as i64 + 1)));
        let source = Derived::new(name.clone(), source, Vec::new())?;
        query.tables = vec![Relation::Query(Arc::new(source))];
    } else {
        // INSERT … DEFAULT VALUES
        rows = Some(vec![defaults]);
    }

    let on_conflict = match &insert.on {
        None => OnConflict::Fail,
        Some(ast::OnInsert::OnConflict(conflict)) => {
            let on = match &conflict.conflict_target {
                None if conflict.action != ast::OnConflictAction::DoNothing => {
                    let message = "ON CONFLICT DO UPDATE must name the columns of the primary key or of a UNIQUE constraint";
                    return Err(SqlError::new(code::SYNTAX, message)
                        .hint("For example, ON CONFLICT (id) DO UPDATE."));
                }
                None => Conflict::Any,
                Some(ast::ConflictTarget::Columns { columns, predicate }) => {
                    let (keys, condition) = conflict_target(columns, predicate.as_ref());
                    let types = binder.types;
                    // The expressions name it as the rest of the statement does.
                    let mut called = table.clone();
                    if insert.table_alias.is_some() {
                        Arc::make_mut(&mut called).name = alias.as_str().into();
                    }
                    conflict_with(&called, &keys, condition, types)?.ok_or_else(|| {
                        let message = "there is no unique or exclusion constraint matching the ON CONFLICT specification";
                        SqlError::new(code::BAD_REFERENCE, message).hint(
                            "It must have the columns, the expressions and the condition of the primary key, of a UNIQUE constraint or of a UNIQUE index.",
                        )
                    })?
                }
                Some(ast::ConflictTarget::OnConstraint(name)) => {
                    let (_, name) = split_name(name)?;
                    constraint_named(&table, &name)?
                }
            };
            match &conflict.action {
                ast::OnConflictAction::DoNothing => OnConflict::Skip(on),
                ast::OnConflictAction::DoUpdate(update) => {
                    binder.scope = conflict_scope(&alias, &table)?;
                    let before = binder.subqueries.len();
                    let set = bind_assignments(&mut binder, &table, 0, &update.assignments)?;
                    let filter = update.selection.as_ref();
                    let filter = filter.map(|e| binder.bind_condition(e, "WHERE"));
                    refuse_dependent(&binder, before, "ON CONFLICT")?;
                    OnConflict::Update {
                        on,
                        set,
                        filter: filter.transpose()?,
                    }
                }
            }
        }
        Some(_) => return Err(unsupported_clause(insert)),
    };

    let returning = match &insert.returning {
        None => None,
        Some(items) => {
            binder.scope = Scope::of(&alias, &table);
            let returning = plan_returning(items, &mut binder)?;
            Some(returning)
        }
    };
    // The others get their defaults.
    targets.truncate(count);
    if targets.is_empty() {
        targets = (0..table.columns.len()).collect();
    }
    needs::note(Need {
        columns: targets,
        is_any: count == 0,
        ..Need::of(&table.name, Rights::INSERT)
    });
    let is_read = |e: &Expr| e.columns().iter().any(|i| *i < table.columns.len());
    let mut reads = returning.iter().flat_map(|r| &r.output).any(is_read);
    // It looks for a row with these values.
    reads |= matches!(
        &on_conflict,
        OnConflict::Skip(Conflict::Key | Conflict::Unique(_))
    );
    if let OnConflict::Update { set, .. } = &on_conflict {
        reads = true;
        needs::note(Need {
            columns: set.iter().map(|(target, _)| *target).collect(),
            ..Need::of(&table.name, Rights::UPDATE)
        });
    }
    if reads {
        needs::note(Need::of(&table.name, Rights::SELECT));
    }
    query.subqueries = binder.subqueries;
    Ok(Insert {
        table,
        values: rows,
        query,
        on_conflict,
        returning,
        looks_up: false,
    })
}

/// What `ON CONFLICT ON CONSTRAINT` is about. A unique index is no constraint.
fn constraint_named(table: &Table, name: &str) -> Result<Conflict, SqlError> {
    if !table.has_hidden_key() && table.key_name().is_some_and(|key| key.plain() == name) {
        return Ok(Conflict::Key);
    }
    let mut uniques = table.uniques().filter(|(_, u)| u.is_filled);
    let is_it = |(_, u): &(_, &Unique)| u.kind != UniqueKind::Index && u.name.plain() == name;
    let (index, _) = uniques.find(is_it).ok_or_else(|| {
        let message = format!(
            "constraint \"{name}\" for table \"{}\" does not exist",
            table.name
        );
        SqlError::new(code::NO_SETTING, message)
    })?;
    Ok(Conflict::Unique(index.number))
}

/// The tables that `ON CONFLICT DO UPDATE` can name: the one with the row that is there, and `excluded` with the
/// new row.
fn conflict_scope(name: &str, table: &Arc<Table>) -> Result<Scope, SqlError> {
    const NEW: &str = "excluded";
    if name == NEW {
        let message = format!("table name \"{NEW}\" specified more than once");
        return Err(SqlError::new(code::DUPLICATE_ALIAS, message));
    }
    let mut scope = Scope::of(name, table);
    let mut new = Scope::of(NEW, table);
    new.items[0].tables[0].first = table.columns.len() + 1;
    scope.items.append(&mut new.items);
    Ok(scope)
}

/// The value and the column with its subscripts in `SET a[1] = 5`, which the parser gets as a call of [`PUT`].
fn put_into_item(value: &Ast) -> Option<(&Ast, &[ast::AccessExpr])> {
    let Ast::Function(call) = value else {
        return None;
    };
    let ast::FunctionArguments::List(list) = &call.args else {
        return None;
    };
    let is_put =
        matches!(&call.name.0[..], [ast::ObjectNamePart::Identifier(name)] if name.value == PUT);
    match &list.args[..] {
        [
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(value)),
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(Ast::CompoundFieldAccess {
                access_chain,
                ..
            })),
        ] if is_put => Some((value, access_chain)),
        _ => None,
    }
}

/// How many items of one column a statement can set. Each is a part around the one before, which takes stack space.
const MAX_ITEMS: usize = 1_000;

/// For an `UPDATE` that gives a value to a column that is worked out.
fn only_default(column: &Column) -> SqlError {
    let name = &column.name;
    let message = format!("column \"{name}\" can only be updated to DEFAULT");
    SqlError::new(code::IDENTITY, message).hint(format!("Column \"{name}\" is a generated column."))
}

/// Resolves what comes after `SET`. The columns of the table begin with the one of this number.
fn bind_assignments(
    binder: &mut Binder,
    table: &Table,
    first: usize,
    assignments: &[ast::Assignment],
) -> Result<Vec<(usize, Expr)>, SqlError> {
    let mut set: Vec<(usize, Expr)> = Vec::new();
    // Those of which only items are set, which can be several.
    let mut with_items: HashMap<usize, usize> = HashMap::new();
    for assignment in assignments {
        let targets = match &assignment.target {
            ast::AssignmentTarget::ColumnName(column) => std::slice::from_ref(column),
            ast::AssignmentTarget::Tuple(columns) => &columns[..],
        };
        let targets = targets.iter().map(|column| find_target(table, column));
        let targets = targets.collect::<Result<Vec<_>, _>>()?;
        let is_row = matches!(assignment.target, ast::AssignmentTarget::Tuple(_));
        let values = match is_row {
            true => NewValue::of_row(binder, &assignment.value, targets.len())?,
            false => vec![NewValue::Alone(&assignment.value)],
        };
        for (index, value) in targets.into_iter().zip(values) {
            let column = &table.columns[index];
            if let NewValue::Alone(e) = value
                && let Some((value, items)) = put_into_item(e)
            {
                let known = set.iter().position(|(target, _)| *target == index);
                if known.is_none() || with_items.contains_key(&index) {
                    if is_default(value) {
                        let message = "cannot set an array element to DEFAULT";
                        return Err(SqlError::new(code::UNSUPPORTED, message));
                    }
                    if column.generated().is_some() {
                        return Err(only_default(column));
                    }
                    let count = with_items.entry(index).or_default();
                    *count += 1;
                    if *count > MAX_ITEMS {
                        let message = format!(
                            "an UPDATE sets more than {MAX_ITEMS} items of the column \"{}\"",
                            column.name
                        );
                        return Err(SqlError::new(code::TOO_COMPLEX, message)
                            .hint("Set a slice such as a[1:2000], or the whole column."));
                    }
                    let place = known.unwrap_or(set.len());
                    if known.is_none() {
                        set.push((index, Expr::Column(first + index)));
                    }
                    let old = std::mem::replace(&mut set[place].1, Expr::Const(Value::Null));
                    let old = Typed::new(old, column.ty);
                    set[place].1 = binder.bind_put(old, items, value)?;
                    continue;
                }
            }
            if set.iter().any(|(target, _)| *target == index) {
                let message = format!("multiple assignments to same column \"{}\"", column.name);
                return Err(SqlError::new(code::SYNTAX, message));
            }
            let value = match value {
                NewValue::Alone(e) if is_default(e) => default_value(table, index),
                _ if column.generated().is_some() => return Err(only_default(column)),
                _ if column.identity() == Some(Numbered::Always) => {
                    let message =
                        format!("column \"{}\" can only be updated to DEFAULT", column.name);
                    return Err(SqlError::new(code::IDENTITY, message)
                        .hint("It is an identity column that is GENERATED ALWAYS."));
                }
                NewValue::Alone(e) => bind_new_value(binder, e, column)?,
                NewValue::Bound(value) => convert_new_value(binder, value, column)?,
            };
            set.push((index, value));
        }
    }
    Ok(set)
}

/// The column that a SET names.
fn find_target(table: &Table, name: &ast::ObjectName) -> Result<usize, SqlError> {
    let (None, column) = split_name(name)? else {
        return Err(SqlError::unsupported(format!("the column name {name}"))
            .hint("Name the column without its table."));
    };
    table.column(&column).ok_or_else(|| {
        let message = format!(
            "column \"{column}\" of relation \"{}\" does not exist",
            table.name
        );
        SqlError::new(code::NO_COLUMN, message)
    })
}

/// What a column gets in SET.
enum NewValue<'a> {
    Alone(&'a Ast),
    /// From a query with several columns.
    Bound(Typed),
}

impl<'a> NewValue<'a> {
    /// The values for so many columns in parentheses.
    fn of_row(binder: &mut Binder, value: &'a Ast, count: usize) -> Result<Vec<Self>, SqlError> {
        let values = match value {
            Ast::Subquery(query) => {
                let values = binder.bind_row_of(query)?;
                if values.len() != count {
                    return Err(wrong_number_of_values());
                }
                return Ok(values.into_iter().map(Self::Bound).collect());
            }
            _ => items_of(value).ok_or_else(|| {
                let message = "source for a multiple-column UPDATE item must be a sub-SELECT or \
                               ROW() expression";
                SqlError::new(code::UNSUPPORTED, message)
            })?,
        };
        match values.len() == count {
            true => Ok(values.into_iter().map(Self::Alone).collect()),
            false => Err(wrong_number_of_values()),
        }
    }
}

/// Refuses subqueries from this one on that need the row around them.
fn refuse_dependent(binder: &Binder, first: usize, clause: &str) -> Result<(), SqlError> {
    match binder.has_dependent(first) {
        false => Ok(()),
        true => {
            let what = format!("a subquery in {clause} that uses columns of the changed row");
            Err(SqlError::unsupported(what))
        }
    }
}

/// The positions of the columns that an INSERT names.
pub(super) fn named_columns(
    table: &Table,
    name: &str,
    columns: &[ast::ObjectName],
) -> Result<Vec<usize>, SqlError> {
    let mut targets = Vec::new();
    for column in columns {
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
    Ok(targets)
}

fn plan_returning(items: &[SelectItem], binder: &mut Binder) -> Result<Returning, SqlError> {
    let mut returning = Returning {
        output: Vec::new(),
        columns: Vec::new(),
    };
    let before = binder.subqueries.len();
    for (e, name) in expand_wildcards(items, binder)? {
        let bound = binder.bind_key(&e)?;
        returning.output.push(bound.expr);
        returning.columns.push(OutputColumn {
            name,
            ty: bound.ty.unwrap_or(Type::Text),
            is_varchar: bound.is_varchar,
        });
    }
    refuse_dependent(binder, before, "RETURNING")?;
    Ok(returning)
}

/// Resolves an expression whose value goes into a column.
fn bind_new_value(binder: &mut Binder, value: &Ast, column: &Column) -> Result<Expr, SqlError> {
    let bound = binder.bind(value)?;
    convert_new_value(binder, bound, column)
}

pub(super) fn convert_new_value(
    binder: &mut Binder,
    bound: Typed,
    column: &Column,
) -> Result<Expr, SqlError> {
    binder.convert(bound, column.ty, true).map_err(|mut e| {
        if e.code == code::TYPE_MISMATCH {
            e.message = format!("column \"{}\": {}", column.name, e.message);
        }
        e
    })
}

pub(super) fn plan_update(
    update: &ast::Update,
    tables: &Tables,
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
    let others = match &update.from {
        None => None,
        Some(ast::UpdateTableFromKind::AfterSet(others)) => {
            understood.from.clone_from(&update.from);
            Some(others.as_slice())
        }
        Some(ast::UpdateTableFromKind::BeforeSet(_)) => return Err(unsupported_clause(update)),
    };
    if understood != *update {
        return Err(unsupported_clause(update));
    }
    let set = Some(update.assignments.as_slice());
    let (condition, returning) = (update.selection.as_ref(), update.returning.as_deref());
    let from = (&update.table, others.unwrap_or_default());
    plan_change(from, set, condition, returning, tables, params)
}

pub(super) fn plan_delete(
    delete: &ast::Delete,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
) -> Result<Change, SqlError> {
    let mut understood = match parse("DELETE FROM t").map(|mut s| s.pop()) {
        Ok(Some(Sql::Delete(delete))) => delete,
        other => unreachable!("{other:?}"),
    };
    understood.from.clone_from(&delete.from);
    understood.selection.clone_from(&delete.selection);
    understood.returning.clone_from(&delete.returning);
    understood.using.clone_from(&delete.using);
    if understood != *delete {
        return Err(unsupported_clause(delete));
    }
    let ast::FromTable::WithFromKeyword(from) = &delete.from else {
        return Err(unsupported_clause(delete));
    };
    let [from] = from.as_slice() else {
        return Err(unsupported_clause(delete));
    };
    let (condition, returning) = (delete.selection.as_ref(), delete.returning.as_deref());
    let from = (from, delete.using.as_deref().unwrap_or_default());
    plan_change(from, None, condition, returning, tables, params)
}

impl Change {
    /// A DELETE of the rows that meet a condition.
    pub fn deletion(table: &Arc<Table>, filter: Option<Expr>) -> Self {
        let output = (0..=table.columns.len()).map(Expr::Column).collect();
        Self {
            table: table.clone(),
            rows: Select {
                filter,
                // With more rows the commit would be refused anyway, and all of them might not fit in
                // memory.
                limit: Some(Expr::Const(Value::Int(MAX_CHANGED as i64 + 1))),
                ..Select::simple(table, output)
            },
            set: None,
            returning: None,
            looks_up: false,
            is_merge: false,
        }
    }
}

/// Resolves an UPDATE, or a DELETE if there is nothing to set. `others` are the tables after `FROM` or `USING`.
fn plan_change(
    (from, others): (&ast::TableWithJoins, &[ast::TableWithJoins]),
    set: Option<&[ast::Assignment]>,
    condition: Option<&Ast>,
    returning: Option<&[SelectItem]>,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
) -> Result<Change, SqlError> {
    if !from.joins.is_empty() {
        return Err(unsupported_clause(from));
    }
    // Whether it has to be readable is only clear at the end.
    let (found, _) = needs::collect(|| plan_table(&from.relation, &Tables::new(tables.catalog)));
    let (relation, name) = found?;
    let Relation::Table(table) = relation else {
        let message = format!("cannot change \"{}\"", relation.name());
        return Err(SqlError::new(code::UNSUPPORTED, message));
    };
    let mut around = Vec::new();
    let mut binder = Binder::new(params, &mut around, Scope::of(&name, &table), Some(tables));
    let mut rows = Change::deletion(&table, None).rows;
    // How many columns the other tables have, which are before those of this one.
    let mut first = 0;
    if !others.is_empty() {
        let changed = Relation::Table(Arc::new(table.with_time()));
        let joined;
        (rows.tables, joined, first) = plan_from_and(others, (changed, name), tables, &mut binder)?;
        rows.joined = Some(joined);
        // If several rows of the others fit, one of them changes the row.
        let sorted = table.key.iter().map(|index| Order {
            by: SortKey::Output(*index),
            descending: false,
            nulls_first: false,
        });
        rows.order = sorted.collect();
        rows.distinct_on = rows.order.len();
    }
    let count = table.columns.len();
    let mut output: Vec<Expr> = (first..=first + count).map(Expr::Column).collect();
    let set = set.map(|assignments| bind_assignments(&mut binder, &table, first, assignments));
    let set = set.transpose()?;
    output.extend(set.iter().flatten().map(|(_, value)| value.clone()));
    let filter = condition.map(|e| binder.bind_condition(e, "WHERE"));
    let filter = filter.transpose()?;
    let returning = returning.map(|items| plan_returning(items, &mut binder));
    let returning = returning.transpose()?;
    if let Some(returning) = &returning {
        let used: HashSet<_> = returning.output.iter().flat_map(Expr::columns).collect();
        output.extend((0..first).map(|index| match used.contains(&index) {
            true => Expr::Column(index),
            false => Expr::Const(Value::Null),
        }));
    }
    needs::note(match &set {
        Some(set) => Need {
            columns: set.iter().map(|(target, _)| *target).collect(),
            ..Need::of(&table.name, Rights::UPDATE)
        },
        None => Need::of(&table.name, Rights::DELETE),
    });
    let own = first..first + count;
    let values = set.iter().flatten().map(|(_, value)| value);
    let shown = returning.iter().flat_map(|returning| &returning.output);
    let for_subqueries = binder.subqueries.iter().flat_map(|subquery| &subquery.args);
    let used = values.chain(&filter).chain(shown).chain(for_subqueries);
    if used
        .flat_map(Expr::columns)
        .any(|column| own.contains(&column))
    {
        needs::note(Need::of(&table.name, Rights::SELECT));
    }
    let mut rows = Select {
        output,
        filter,
        subqueries: binder.subqueries,
        ..rows
    };
    rows.use_computed();
    Ok(Change {
        rows,
        table,
        set: set.map(|set| set.into_iter().map(|(target, _)| target).collect()),
        returning,
        looks_up: false,
        is_merge: false,
    })
}

pub(super) fn is_default(e: &Ast) -> bool {
    matches!(e, Ast::Identifier(name) if name.quote_style.is_none() && name_of(name) == "default")
}

/// `is_own` says that the column is an identity, so that nobody needs a right on its sequence.
fn next_number(of: Option<TableNumber>, is_own: bool) -> Expr {
    let oid = of.map_or(Value::Null, |number| Value::Int(oid_of(number)));
    let mut args = vec![Expr::Const(oid)];
    args.extend(is_own.then_some(Expr::Const(Value::Bool(true))));
    Expr::Catalog(CatalogFunction::NextNumber, args, Known::default())
}

pub(crate) fn default_value(table: &Table, index: usize) -> Expr {
    let column = &table.columns[index];
    match &column.default {
        None | Some(Default::Generated(_)) => Expr::Const(Value::Null),
        Some(Default::Constant(value)) => Expr::Const(value.clone()),
        Some(Default::Now) => {
            let now = Expr::Call(Function::Now, Vec::new());
            match column.ty {
                Type::Timestamptz => now,
                ty => Expr::Cast(now.into(), Type::Timestamptz, ty),
            }
        }
        Some(Default::UuidV7) => Expr::Call(Function::UuidV7, Vec::new()),
        Some(Default::UuidV4) => Expr::Call(Function::UuidV4, Vec::new()),
        Some(Default::Computed(_, value)) => value.clone(),
        Some(Default::Number(_)) => {
            let sequence = table.sequence_of(index);
            next_number(
                sequence.map(|sequence| sequence.number),
                column.identity().is_some(),
            )
        }
        Some(Default::Sequence(_, number)) => match column.ty {
            Type::Int2 | Type::Int4 | Type::Int8 => next_number(*number, false),
            ty => Expr::Cast(next_number(*number, false).into(), Type::Int8, ty),
        },
    }
}
