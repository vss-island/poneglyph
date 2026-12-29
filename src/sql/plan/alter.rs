//! `ALTER TABLE` and `ALTER INDEX`.
//!
//! None of these changes a stored row. So they take the same time for any table, and rows of the old form, which
//! transactions can still write for a moment, stay right:
//!
//! - A new column has a value for the rows that lack it, see [`Column::missing`].
//! - A dropped column stays where it is, and nobody can see it any more.
//! - A column can only get a type that has all values of the old one, stored in the same way.

use std::sync::Arc;

use sqlparser::ast::{
    self, AlterColumnOperation, AlterIndexOperation, AlterTableOperation as Operation, ColumnDef,
    Expr as Ast, ObjectName, RenameTableNameKind,
};

use super::Plan;
use super::check::{plan_checks, renamed_condition};
use super::create_table::{MAX_COLUMNS, NewColumn, check_name, plan_column, plan_default};
use super::reference::plan_references;
use super::write::default_value;
use crate::sql::bind::{column_type, name_of, split_name};
use crate::sql::catalog::{Catalog, Column, Default, Limit, NewIndex, Pending, Table, TableIndex};
use crate::sql::error::{SqlError, code};
use crate::sql::value::{Type, Value};

/// How to change a table or an index. What that means for it is only worked out when the statement runs.
#[derive(Clone, Debug)]
pub(crate) enum AlterPlan {
    Table {
        name: String,
        if_exists: bool,
        /// Made one after another, in this order.
        changes: Vec<TableChange>,
    },
    RenameIndex {
        name: String,
        to: String,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum TableChange {
    AddColumn {
        column: Box<ColumnDef>,
        if_not_exists: bool,
    },
    DropColumn {
        name: String,
        if_exists: bool,
    },
    RenameColumn {
        name: String,
        to: String,
    },
    SetDefault {
        column: String,
        value: Option<Box<Ast>>,
    },
    SetNotNull {
        column: String,
    },
    DropNotNull {
        column: String,
    },
    SetType {
        column: String,
        ty: Type,
        limit: Limit,
    },
    DropConstraint {
        name: String,
        if_exists: bool,
    },
    RenameConstraint {
        name: String,
        to: String,
    },
    Rename {
        to: String,
    },
}

/// The name of something in the only schema.
fn public_name(name: &ObjectName) -> Result<String, SqlError> {
    match split_name(name)? {
        (Some(schema), _) if schema != "public" => {
            Err(SqlError::unsupported("a schema other than public"))
        }
        (_, name) => Ok(name),
    }
}

/// The new name of a table or an index, which stays in its schema.
fn new_name(name: &ObjectName) -> Result<String, SqlError> {
    let (None, name) = split_name(name)? else {
        let message = "the new name can't have a schema";
        return Err(SqlError::new(code::SYNTAX, message));
    };
    check_name(&name)?;
    Ok(name)
}

pub(super) fn plan_alter_table(alter: &ast::AlterTable) -> Result<Plan, SqlError> {
    let ast::AlterTable {
        name,
        if_exists,
        only: _, // No table inherits from another one.
        operations,
        location: None,
        on_cluster: None,
        table_type: None,
        end_token: _,
    } = alter
    else {
        return Err(super::unsupported_clause(alter));
    };
    let changes = operations.iter().map(plan_change);
    let mut changes = changes.collect::<Result<Vec<_>, _>>()?;
    let is_name = |change: &TableChange| {
        use TableChange::{Rename, RenameColumn, RenameConstraint};
        matches!(
            change,
            Rename { .. } | RenameColumn { .. } | RenameConstraint { .. }
        )
    };
    if changes.len() > 1 && changes.iter().any(is_name) {
        let message = "RENAME can't be together with other changes";
        return Err(SqlError::new(code::SYNTAX, message));
    }
    // Postgres does it in this order, so one can replace a column by another one of the same name.
    changes.sort_by_key(|change| match change {
        TableChange::DropColumn { .. }
        | TableChange::DropConstraint { .. }
        | TableChange::DropNotNull { .. }
        | TableChange::SetDefault { value: None, .. } => 0,
        TableChange::SetType { .. } => 1,
        TableChange::AddColumn { .. } => 2,
        TableChange::SetNotNull { .. } => 3,
        _ => 4,
    });
    Ok(Plan::Alter(AlterPlan::Table {
        name: public_name(name)?,
        if_exists: *if_exists,
        changes,
    }))
}

pub(super) fn plan_alter_index(
    name: &ObjectName,
    operation: &AlterIndexOperation,
) -> Result<Plan, SqlError> {
    let AlterIndexOperation::RenameIndex { index_name } = operation;
    Ok(Plan::Alter(AlterPlan::RenameIndex {
        name: public_name(name)?,
        to: new_name(index_name)?,
    }))
}

fn plan_change(operation: &Operation) -> Result<TableChange, SqlError> {
    let other = || {
        let text: String = operation.to_string().chars().take(200).collect();
        SqlError::unsupported(format!("ALTER TABLE … {text}"))
    };
    Ok(match operation {
        Operation::AddColumn {
            column_keyword: _,
            if_not_exists,
            column_def,
            column_position: None,
        } => {
            plan_column(column_def)?;
            TableChange::AddColumn {
                column: Box::new(column_def.clone()),
                if_not_exists: *if_not_exists,
            }
        }
        // Nothing but constraints can depend on a column, and Postgres drops these in any case.
        Operation::DropColumn {
            has_column_keyword: _,
            column_names,
            if_exists,
            drop_behavior: _,
        } => match &column_names[..] {
            [name] => TableChange::DropColumn {
                name: name_of(name),
                if_exists: *if_exists,
            },
            _ => return Err(other()),
        },
        Operation::RenameColumn {
            old_column_name,
            new_column_name,
        } => {
            let to = name_of(new_column_name);
            check_name(&to)?;
            TableChange::RenameColumn {
                name: name_of(old_column_name),
                to,
            }
        }
        Operation::RenameTable {
            table_name: RenameTableNameKind::To(name),
        } => TableChange::Rename {
            to: new_name(name)?,
        },
        Operation::RenameConstraint { old_name, new_name } => {
            let to = name_of(new_name);
            check_name(&to)?;
            TableChange::RenameConstraint {
                name: name_of(old_name),
                to,
            }
        }
        // Nothing can depend on a constraint. Foreign keys only refer to primary keys.
        Operation::DropConstraint {
            if_exists,
            name,
            drop_behavior: _,
        } => TableChange::DropConstraint {
            name: name_of(name),
            if_exists: *if_exists,
        },
        Operation::AlterColumn { column_name, op } => {
            let column = name_of(column_name);
            match op {
                AlterColumnOperation::SetNotNull => TableChange::SetNotNull { column },
                AlterColumnOperation::DropNotNull => TableChange::DropNotNull { column },
                AlterColumnOperation::SetDefault { value } => TableChange::SetDefault {
                    column,
                    value: Some(Box::new(value.clone())),
                },
                AlterColumnOperation::DropDefault => TableChange::SetDefault {
                    column,
                    value: None,
                },
                AlterColumnOperation::SetDataType {
                    data_type,
                    using: None,
                    had_set: _,
                } => {
                    let (ty, limit) = column_type(data_type)?;
                    TableChange::SetType { column, ty, limit }
                }
                _ => return Err(other()),
            }
        }
        _ => return Err(other()),
    })
}

/// A table on its way to a new definition.
struct Draft<'a> {
    catalog: &'a Catalog,
    /// The names of everything that the transaction makes.
    is_new: &'a dyn Fn(&str) -> bool,
    /// What its columns and constraints are now. The indexes are below.
    table: Arc<Table>,
    /// Its indexes, with their names.
    indexes: Vec<(String, TableIndex)>,
    /// The time of the statement.
    now: &'a Value,
}

impl AlterPlan {
    /// Works out the new definitions. `None` if there is nothing to change.
    pub fn resolve(
        &self,
        catalog: &Catalog,
        is_new: &dyn Fn(&str) -> bool,
        now: &Value,
    ) -> Result<Option<Pending>, SqlError> {
        let (table, changes) = match self {
            Self::Table {
                name,
                if_exists,
                changes,
            } => match catalog.table(name) {
                Some(table) => (table, changes),
                None if catalog.has(name) => {
                    let message = format!("\"{name}\" is not a table");
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                }
                None if *if_exists => return Ok(None),
                None => return Err(SqlError::no_table(name)),
            },
            Self::RenameIndex { name, to } => {
                let Some((table, _)) = catalog.index(name) else {
                    if catalog.has(name) {
                        let message = format!("\"{name}\" is not an index");
                        return Err(SqlError::new(code::WRONG_OBJECT, message));
                    }
                    return Err(SqlError::no_table(name));
                };
                let mut draft = Draft::new(catalog, is_new, table, now);
                draft.rename_index(name, to)?;
                return draft.finish(table).map(Some);
            }
        };
        if table.placed_by.is_none() {
            let what = "altering a table from before rows had an order";
            return Err(SqlError::unsupported(what).hint("Copy the rows into a new table."));
        }
        let mut draft = Draft::new(catalog, is_new, table, now);
        for change in changes {
            draft.change(change)?;
        }
        draft.finish(table).map(Some)
    }
}

impl<'a> Draft<'a> {
    fn new(
        catalog: &'a Catalog,
        is_new: &'a dyn Fn(&str) -> bool,
        table: &Arc<Table>,
        now: &'a Value,
    ) -> Self {
        Self {
            catalog,
            is_new,
            table: table.clone(),
            indexes: catalog.indexes_of(table),
            now,
        }
    }

    fn table(&mut self) -> &mut Table {
        Arc::make_mut(&mut self.table)
    }

    fn column(&self, name: &str) -> Result<usize, SqlError> {
        self.table.column(name).ok_or_else(|| {
            let table = &self.table.name;
            let message = format!("column \"{name}\" of relation \"{table}\" does not exist");
            SqlError::new(code::NO_COLUMN, message)
        })
    }

    /// Fails if there is a column with this name.
    fn check_free(&self, column: &str) -> Result<(), SqlError> {
        if self.table.column(column).is_none() {
            return Ok(());
        }
        let table = &self.table.name;
        let message = format!("column \"{column}\" of relation \"{table}\" already exists");
        Err(SqlError::new(code::DUPLICATE_COLUMN, message))
    }

    fn change(&mut self, change: &TableChange) -> Result<(), SqlError> {
        match change {
            TableChange::AddColumn {
                column,
                if_not_exists,
            } => {
                if *if_not_exists && self.table.column(&name_of(&column.name)).is_some() {
                    return Ok(());
                }
                self.add_column(plan_column(column)?)
            }
            TableChange::DropColumn { name, if_exists } => {
                if *if_exists && self.table.column(name).is_none() {
                    return Ok(());
                }
                self.drop_column(name)
            }
            TableChange::RenameColumn { name, to } => {
                let index = self.column(name)?;
                self.check_free(to)?;
                for check in &mut self.table().checks {
                    check.sql = renamed_condition(&check.sql, Some((name, to)), None)?;
                }
                self.table().columns[index].name.clone_from(to);
                Ok(())
            }
            TableChange::SetDefault { column, value } => {
                let index = self.column(column)?;
                let value = value.as_deref();
                let value = value.map(|e| plan_default(e, &self.table.columns[index]));
                self.table().columns[index].default = value.transpose()?.flatten();
                Ok(())
            }
            TableChange::SetNotNull { column } => {
                let index = self.column(column)?;
                if self.table.columns[index].not_null {
                    return Ok(());
                }
                Err(SqlError::unsupported("ALTER COLUMN … SET NOT NULL"))
            }
            TableChange::DropNotNull { column } => {
                let index = self.column(column)?;
                if self.table.key.contains(&index) {
                    let message = format!("column \"{column}\" is in a primary key");
                    return Err(SqlError::new(code::BAD_TABLE, message));
                }
                self.table().columns[index].not_null = false;
                Ok(())
            }
            TableChange::SetType { column, ty, limit } => {
                let index = self.column(column)?;
                let old = &self.table.columns[index];
                if !is_wider((old.ty, old.limit), (*ty, *limit)) {
                    let message = format!(
                        "the new type of \"{column}\", because it doesn't have all values of the old one in the same form"
                    );
                    return Err(SqlError::unsupported(message).hint(
                        "Add another column, fill it with UPDATE, drop the old one and rename the new one.",
                    ));
                }
                let new = &mut self.table().columns[index];
                (new.ty, new.limit) = (*ty, *limit);
                Ok(())
            }
            TableChange::DropConstraint { name, if_exists } => {
                let table = self.table();
                let before = table.checks.len() + table.references.len();
                table.checks.retain(|check| check.name != *name);
                table.references.retain(|reference| reference.name != *name);
                if table.checks.len() + table.references.len() < before {
                    return Ok(());
                }
                let is_it = |(index, i): &(String, TableIndex)| i.unique.is_some() && index == name;
                if let Some(position) = self.indexes.iter().position(is_it) {
                    self.indexes.remove(position);
                    return Ok(());
                }
                if *name == format!("{}_pkey", self.table.name) {
                    return Err(SqlError::unsupported("dropping a primary key"));
                }
                if *if_exists {
                    return Ok(());
                }
                Err(self.no_constraint(name))
            }
            TableChange::RenameConstraint { name, to } => self.rename_constraint(name, to),
            TableChange::Rename { to } => {
                self.check_new_name(to)?;
                let old = std::mem::replace(&mut self.table().name, to.clone());
                for reference in &mut self.table().references {
                    if reference.table == old {
                        reference.table.clone_from(to);
                    }
                }
                for check in &mut self.table().checks {
                    check.sql = renamed_condition(&check.sql, None, Some(to))?;
                }
                Ok(())
            }
        }
    }

    fn no_constraint(&self, name: &str) -> SqlError {
        let table = &self.table.name;
        let message = format!("constraint \"{name}\" of relation \"{table}\" does not exist");
        SqlError::new(code::NO_SETTING, message)
    }

    /// Checks the new name of a table or an index.
    fn check_new_name(&self, name: &str) -> Result<(), SqlError> {
        if self.catalog.has(name) || (self.is_new)(name) {
            let message = format!("relation \"{name}\" already exists");
            return Err(SqlError::new(code::DUPLICATE_TABLE, message));
        }
        Ok(())
    }

    fn add_column(&mut self, new: NewColumn) -> Result<(), SqlError> {
        let NewColumn {
            mut column,
            is_key,
            is_unique,
            checks,
            references,
        } = new;
        self.check_free(&column.name)?;
        if self.table.columns.len() >= MAX_COLUMNS {
            let message = format!("a table can have at most {MAX_COLUMNS} columns");
            let hint = "Those that were dropped count too.";
            return Err(SqlError::new(code::TOO_MANY_COLUMNS, message).hint(hint));
        }
        if is_key {
            let table = &self.table.name;
            let message = format!("multiple primary keys for table \"{table}\" are not allowed");
            return Err(SqlError::new(code::BAD_TABLE, message));
        }
        if !is_unique.is_empty() {
            return Err(SqlError::unsupported("ADD COLUMN with UNIQUE"));
        }
        let missing = self.value_for_old_rows(&column)?;
        if missing.is_null() && column.not_null {
            return Err(
                SqlError::unsupported("a new column with NOT NULL and without a default")
                    .hint("The rows that are there need a value, so give it a DEFAULT."),
            );
        }
        if !missing.is_null() && !references.is_empty() {
            return Err(
                SqlError::unsupported("a new column with REFERENCES and a default")
                    .hint("Leave out the default, and set it afterwards for new rows."),
            );
        }
        let index = self.table.columns.len();
        let name = column.name.clone();
        column.missing = Some(missing.clone());
        self.table().columns.push(column);
        let old: Vec<_> = self.table.checks.iter().map(|c| c.name.clone()).collect();
        let checks = plan_checks(&self.table, &checks)?;
        for check in checks.iter().filter(|check| !old.contains(&check.name)) {
            if check.reads.iter().any(|read| *read != index) {
                let what = "a new column with a CHECK that is also about others";
                return Err(SqlError::unsupported(what));
            }
            if check.condition.eval(&|_| missing.clone())? == Value::Bool(false) {
                let message = format!(
                    "check constraint \"{}\" of relation \"{}\" is violated by the default of \"{name}\"",
                    check.name, self.table.name
                );
                return Err(SqlError::new(code::CHECK, message));
            }
        }
        self.table().checks = checks;
        for reference in plan_references(&self.table, &references)? {
            let other = match reference.table == self.table.name {
                true => &self.table,
                false => match self.catalog.table(&reference.table) {
                    Some(other) => other,
                    None => return Err(SqlError::no_table(&reference.table)),
                },
            };
            let reference = reference.resolve(&self.table, other)?;
            self.table().references.push(reference);
        }
        Ok(())
    }

    /// The value that a new column has in the rows that are there.
    fn value_for_old_rows(&self, column: &Column) -> Result<Value, SqlError> {
        if matches!(column.default, Some(Default::UuidV7 | Default::UuidV4)) {
            return Err(SqlError::unsupported("a new column with a random default").hint(
                "Add it without the default, fill it with UPDATE, and set the default afterwards.",
            ));
        }
        let mut value = default_value(column);
        value.fill(&[], self.now);
        column.check(value.eval(&|_| unreachable!("a default has no columns"))?)
    }

    fn drop_column(&mut self, name: &str) -> Result<(), SqlError> {
        let index = self.column(name)?;
        if self.table.key.contains(&index) {
            let what = "dropping a column of the primary key";
            return Err(SqlError::unsupported(what));
        }
        self.indexes.retain(|(_, i)| !i.columns.contains(&index));
        let table = self.table();
        table.references.retain(|r| !r.columns.contains(&index));
        table.checks.retain(|check| !check.reads.contains(&index));
        table.columns[index].drop();
        Ok(())
    }

    fn rename_constraint(&mut self, name: &str, to: &str) -> Result<(), SqlError> {
        let of_index = |name: &str| {
            let mut indexes = self.indexes.iter();
            indexes.any(|(index, i)| i.unique.is_some() && index == name)
        };
        let has = |name: &str| {
            self.table.checks.iter().any(|check| check.name == name)
                || self.table.references.iter().any(|r| r.name == name)
                || of_index(name)
        };
        if !has(name) {
            if name == format!("{}_pkey", self.table.name) {
                return Err(SqlError::unsupported("renaming a primary key"));
            }
            let table = &self.table.name;
            let message = format!("constraint \"{name}\" for table \"{table}\" does not exist");
            return Err(SqlError::new(code::NO_SETTING, message));
        }
        if of_index(name) {
            return self.rename_index(name, to);
        }
        if has(to) {
            let table = &self.table.name;
            let message = format!("constraint \"{to}\" for relation \"{table}\" already exists");
            return Err(SqlError::new(code::DUPLICATE_OBJECT, message));
        }
        let table = self.table();
        let checks = table.checks.iter_mut().map(|check| &mut check.name);
        let references = table.references.iter_mut().map(|r| &mut r.name);
        let mut names = checks.chain(references);
        let found = names.find(|found| *found == name).expect("it is there");
        *found = to.into();
        table.checks.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(())
    }

    fn rename_index(&mut self, name: &str, to: &str) -> Result<(), SqlError> {
        self.check_new_name(to)?;
        let mut indexes = self.indexes.iter_mut();
        let found = indexes.find(|(index, _)| index == name);
        found.expect("it is there").0 = to.into();
        Ok(())
    }

    /// Compares it with the table as it was.
    fn finish(self, old: &Arc<Table>) -> Result<Pending, SqlError> {
        let mut pending = Pending::default();
        let table = &self.table;
        let is_renamed = table.name != old.name;
        // An index has its number for ever, so this is what it was called.
        for (name, index) in self.catalog.indexes_of(old) {
            let new = self.indexes.iter().find(|(_, i)| i.number == index.number);
            let Some((new_name, _)) = new else {
                pending.dropped.insert(index.number);
                continue;
            };
            if is_renamed || *new_name != name {
                let definition = NewIndex {
                    table: table.name.clone(),
                    columns: index.columns.clone(),
                    is_unique: index.unique.is_some(),
                };
                let new = (new_name.as_str().into(), definition.encode());
                pending.redefined.insert(index.number, new);
            }
        }
        if is_renamed {
            for (other, _) in self.catalog.referrers(&old.name) {
                if other.number != old.number {
                    let mut other = Table::clone(other);
                    for reference in &mut other.references {
                        if reference.table == old.name {
                            reference.table.clone_from(&table.name);
                        }
                    }
                    let new = (other.name.as_str().into(), other.encode());
                    pending.redefined.insert(other.number, new);
                }
            }
        }
        // Also if only a unique constraint is gone, or else others would still write its entries.
        let has_lost_index = !pending.dropped.is_empty();
        let definition = table.encode();
        if definition != old.encode() || is_renamed || has_lost_index {
            // The conditions of its CHECKs have to mean something with the new names and types.
            if Table::decode(table.number, &table.name, &definition).is_none() {
                let message = "a CHECK of the table doesn't fit the change";
                return Err(SqlError::unsupported(message));
            }
            let new = (table.name.as_str().into(), definition);
            pending.redefined.insert(table.number, new);
        }
        Ok(pending)
    }
}

/// Whether a type has all values of another one, stored in the same way.
fn is_wider(old: (Type, Limit), new: (Type, Limit)) -> bool {
    let size = |ty| match ty {
        Type::Int2 => Some(2),
        Type::Int4 => Some(4),
        Type::Int8 => Some(8),
        _ => None,
    };
    if let (Some(old), Some(new)) = (size(old.0), size(new.0)) {
        return new >= old;
    }
    old.0 == new.0
        && match (old.1, new.1) {
            (_, Limit::None) => true,
            (Limit::Length(old), Limit::Length(new)) => new >= old,
            // All numbers have the same number of decimal places.
            (Limit::Digits(old, scale), Limit::Digits(new, other)) => new >= old && scale == other,
            _ => false,
        }
}
