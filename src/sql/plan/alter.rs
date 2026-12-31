//! `ALTER TABLE` and `ALTER INDEX`.
//!
//! None of these changes a stored row. So they take the same time for any table, and rows of the old form, which
//! transactions can still write for a moment, stay right:
//!
//! - A new column has a value for the rows that lack it, see [`Column::missing`].
//! - A dropped column stays where it is, and nobody can see it any more.
//! - A column can only get a type that has all values of the old one, stored in the same way.
//!
//! A new constraint is first only for new rows, or `NOT VALID`. Once nobody writes rows any more without knowing it,
//! the session looks for old rows that break it, see [`Unchecked`]. Then it becomes valid, or goes away again.
//! For `UNIQUE`, this means to fill in the entries of the old rows, see `src/sql/session/unique.rs`.

use std::sync::Arc;

use sqlparser::ast::{
    self, AlterColumnOperation, AlterIndexOperation, AlterTableOperation as Operation, ColumnDef,
    DropBehavior, Expr as Ast, GeneratedAs, Ident, ObjectName, RenameTableNameKind,
    SequenceOptions, TableConstraint,
};

use super::check::{constraint_name, plan_checks, renamed_condition};
use super::create_table::{
    MAX_COLUMNS, NewColumn, check_key_type, check_name, numbered, plan_column, plan_default,
    plan_key, plan_numbers, plan_unique, sequence_name, unsupported_constraint,
};
use super::generated::resolve_generated;
use super::parse::{IN_SCHEMA, ONLY_SEQUENCE, ONLY_TYPE, ONLY_VIEW};
use super::reference::plan_references;
use super::user::RoleName;
use super::write::default_value;
use super::{IndexKey, IndexPlan, NewUnique, Plan, relation_named, type_named};
use crate::numbers::TableNumber;
use crate::sql::about::Part;
use crate::sql::bind::{name_of, split_name, stored_type};
use crate::sql::catalog::{
    Catalog, Check, Column, Default, Limit, NewIndex, Numbered, Pending, Reference, Table,
    TableIndex, Unique, UniqueKind,
};
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;
use crate::sql::sequence::{NewSequence, Sequence};
use crate::sql::system::{CatalogFunction, Known};
use crate::sql::value::{Type, Value};
use crate::sql::view::View;

/// How to change a table or an index. What that means for it is only worked out when the statement runs.
#[derive(Clone, Debug)]
pub(crate) enum AlterPlan {
    Table {
        name: Name,
        /// `ALTER VIEW` and the like only change that. `ALTER TABLE` can rename a view too, or give it another owner.
        only: Option<Only>,
        if_exists: bool,
        /// Made one after another, in this order.
        changes: Vec<TableChange>,
    },
    RenameIndex {
        name: Name,
        to: String,
    },
}

/// What a statement can only be about.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Only {
    View,
    Sequence,
    Type,
}

impl Only {
    pub fn title(self) -> &'static str {
        match self {
            Self::View => "view",
            Self::Sequence => "sequence",
            Self::Type => "type",
        }
    }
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
        cascade: bool,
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
    AddConstraint {
        constraint: Box<TableConstraint>,
        /// `NOT VALID`, so nobody has to look at the old rows.
        is_unchecked: bool,
    },
    /// `CREATE UNIQUE INDEX`
    AddIndex(IndexPlan),
    ValidateConstraint {
        name: String,
    },
    DropNotNull {
        column: String,
    },
    /// `ADD GENERATED … AS IDENTITY`
    AddNumbers {
        column: String,
        kind: Numbered,
        options: Vec<SequenceOptions>,
    },
    SetType {
        column: String,
        ty: Type,
        limit: Limit,
    },
    DropConstraint {
        name: String,
        if_exists: bool,
        cascade: bool,
    },
    RenameConstraint {
        name: String,
        to: String,
    },
    Rename {
        to: String,
    },
    SetOwner(RoleName),
    SetSchema(String),
}

/// The new name of a table or an index, which stays in its schema.
fn name_beside(name: &ObjectName) -> Result<String, SqlError> {
    let (None, name) = split_name(name)? else {
        let message = "the new name can't have a schema";
        return Err(SqlError::new(code::SYNTAX, message));
    };
    check_name(&name)?;
    Ok(name)
}

/// Whether every value stays as it is, except that it gets the new type anyway.
fn is_the_column(using: &ast::Expr, column: &str, to: &ast::DataType) -> bool {
    match using {
        ast::Expr::Identifier(name) => name_of(name) == column,
        ast::Expr::Nested(e) => is_the_column(e, column, to),
        ast::Expr::Cast {
            kind: ast::CastKind::Cast | ast::CastKind::DoubleColon,
            expr,
            data_type,
            format: None,
            ..
        } => data_type == to && is_the_column(expr, column, to),
        _ => false,
    }
}

pub(super) fn plan_alter_table(
    alter: &ast::AlterTable,
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    let ast::AlterTable {
        name,
        if_exists,
        only: _, // No table inherits from another one.
        operations,
        location: None,
        on_cluster: None,
        table_type: table_type @ (None | Some(ast::AlterTableType::Iceberg)),
        end_token: _,
    } = alter
    else {
        return Err(super::unsupported_clause(alter));
    };
    let is_view = table_type.is_some();
    let mut name = name.clone();
    let first = name.0.first().and_then(|part| part.as_ident());
    let only = match first.map(|first| first.value.as_str()) {
        Some(ONLY_SEQUENCE) => Some(Only::Sequence),
        Some(ONLY_VIEW) => Some(Only::View),
        Some(ONLY_TYPE) => Some(Only::Type),
        _ => None,
    };
    if only.is_some() {
        name.0.remove(0);
    }
    if is_view && !matches!(operations[..], [Operation::RenameTable { .. }]) {
        return Err(SqlError::unsupported(
            "ALTER VIEW with anything but RENAME TO",
        ));
    }
    let changes = operations.iter().map(|o| plan_change(o, catalog));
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
        TableChange::SetDefault { .. } | TableChange::AddConstraint { .. } => 4,
        _ => 5,
    });
    Ok(Plan::Alter(AlterPlan::Table {
        name: match only {
            Some(Only::Type) => type_named(&name, catalog)?,
            _ => relation_named(&name, catalog)?,
        },
        only: if is_view { Some(Only::View) } else { only },
        if_exists: *if_exists,
        changes,
    }))
}

pub(super) fn plan_alter_index(
    name: &ObjectName,
    operation: &AlterIndexOperation,
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    let AlterIndexOperation::RenameIndex { index_name } = operation;
    Ok(Plan::Alter(AlterPlan::RenameIndex {
        name: relation_named(name, catalog)?,
        to: name_beside(index_name)?,
    }))
}

fn plan_change(operation: &Operation, catalog: &Catalog) -> Result<TableChange, SqlError> {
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
            plan_column(column_def, catalog)?;
            TableChange::AddColumn {
                column: Box::new(column_def.clone()),
                if_not_exists: *if_not_exists,
            }
        }
        // Constraints are dropped in any case, as in Postgres. A view has to be dropped before, also with CASCADE.
        Operation::DropColumn {
            has_column_keyword: _,
            column_names,
            if_exists,
            drop_behavior,
        } => match &column_names[..] {
            [name] => TableChange::DropColumn {
                name: name_of(name),
                if_exists: *if_exists,
                cascade: *drop_behavior == Some(DropBehavior::Cascade),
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
        } => match split_name(name) {
            Ok((Some(mark), schema)) if mark == IN_SCHEMA => TableChange::SetSchema(schema),
            _ => TableChange::Rename {
                to: name_beside(name)?,
            },
        },
        Operation::OwnerTo { new_owner } => TableChange::SetOwner(match new_owner {
            ast::Owner::Ident(name) => RoleName::Named(name_of(name)),
            ast::Owner::CurrentRole | ast::Owner::CurrentUser => RoleName::Current,
            ast::Owner::SessionUser => RoleName::Session,
        }),
        Operation::RenameConstraint { old_name, new_name } => {
            let to = name_of(new_name);
            check_name(&to)?;
            TableChange::RenameConstraint {
                name: name_of(old_name),
                to,
            }
        }
        Operation::AddConstraint {
            constraint,
            not_valid,
        } => TableChange::AddConstraint {
            constraint: Box::new(constraint.clone()),
            is_unchecked: *not_valid,
        },
        Operation::ValidateConstraint { name } => TableChange::ValidateConstraint {
            name: name_of(name),
        },
        Operation::DropConstraint {
            if_exists,
            name,
            drop_behavior,
        } => TableChange::DropConstraint {
            name: name_of(name),
            if_exists: *if_exists,
            cascade: *drop_behavior == Some(DropBehavior::Cascade),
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
                AlterColumnOperation::AddGenerated {
                    generated_as: Some(how @ (GeneratedAs::Always | GeneratedAs::ByDefault)),
                    sequence_options,
                } => TableChange::AddNumbers {
                    column,
                    kind: numbered(how),
                    options: sequence_options.clone().unwrap_or_default(),
                },
                AlterColumnOperation::DropDefault => TableChange::SetDefault {
                    column,
                    value: None,
                },
                AlterColumnOperation::SetDataType {
                    data_type,
                    using,
                    had_set: _,
                } if using
                    .as_ref()
                    .is_none_or(|e| is_the_column(e, &column, data_type)) =>
                {
                    let (ty, limit) = stored_type(data_type, &catalog.types)?;
                    TableChange::SetType { column, ty, limit }
                }
                _ => return Err(other()),
            }
        }
        _ => return Err(other()),
    })
}

/// Says what a function in a default needs to know about whoever runs the statement.
type Know<'a> = &'a dyn Fn(CatalogFunction) -> Known;

/// A table on its way to a new definition.
pub(super) struct Draft<'a> {
    pub(super) catalog: &'a Catalog,
    /// What its columns and constraints are now. The indexes are below.
    pub(super) table: Arc<Table>,
    /// Its indexes, with their names.
    pub(super) indexes: Vec<(Name, TableIndex)>,
    /// The time of the statement.
    now: &'a Value,
    know: Know<'a>,
    /// How many columns the table had before.
    old_columns: usize,
    /// The new indexes that keep values apart, with their names.
    pub(super) uniques: Vec<(Name, NewIndex)>,
    /// Those of columns that didn't number their rows before, with their names.
    sequences: Vec<(Name, NewSequence)>,
    /// The constraints that the old rows have to be checked for, and whether they are new.
    unchecked: Vec<(Constraint, bool)>,
    /// Tables that a new foreign key refers to.
    referred: Vec<Arc<Table>>,
}

/// Constraints that new rows of a table have to meet already. Whether the others do is yet to be found out.
#[derive(Clone, Debug)]
pub(crate) struct Unchecked {
    pub table: TableNumber,
    /// The name of the table after the statement.
    pub name: Name,
    /// Those that the same statement has added have a `true`.
    pub constraints: Vec<(Constraint, bool)>,
}

#[derive(Clone, Debug)]
pub(crate) enum Constraint {
    /// The name of a `CHECK`.
    Check(String),
    /// The name of a foreign key.
    Reference(String),
    /// The position of a column.
    NotNull(usize),
    /// A `UNIQUE` constraint. Old rows get their entries, instead of being checked.
    Unique {
        name: String,
        /// Its index, or `None` as long as that is still to be made. Others can rename it, and give the name to another.
        index: Option<TableNumber>,
    },
}

/// What an `ALTER TABLE` comes to.
pub(crate) struct Altered {
    pub change: Pending,
    /// The indexes to make, with their names.
    pub indexes: Vec<(Name, NewIndex)>,
    /// The same for sequences.
    pub sequences: Vec<(Name, NewSequence)>,
    /// What is left to do after the commit.
    pub unchecked: Unchecked,
}

impl Unchecked {
    /// The tables that its foreign keys refer to, unless they are valid by now.
    pub fn referred(&self, table: &Table, catalog: &Catalog) -> Vec<Arc<Table>> {
        let references = self
            .constraints
            .iter()
            .filter_map(|(c, _)| c.reference(table));
        let unchecked = references.filter(|r| !r.is_valid);
        let tables = unchecked.filter_map(|r| catalog.table(&r.table).cloned());
        tables.collect()
    }

    /// The same with the indexes that new `UNIQUE` constraints have got.
    pub fn with_indexes(mut self, table: &Table) -> Self {
        let constraints = self.constraints.into_iter();
        let found = constraints.map(|(constraint, is_new)| (constraint.with_index(table), is_new));
        self.constraints = found.collect();
        self
    }

    /// The same constraints of an empty table that has taken the place of this one, see
    /// [`TruncatePlan`](super::TruncatePlan). `None` if it doesn't have all of them.
    pub fn moved_to(&self, table: &Table) -> Option<Self> {
        let mut new = self.clone();
        new.table = table.number;
        for (constraint, is_new) in &mut new.constraints {
            // It could also be a table that somebody else has made with the same names, so nobody may take them away.
            *is_new = false;
            if let Constraint::Unique { index, .. } = constraint {
                *index = None;
            }
        }
        let new = new.with_indexes(table);
        let mut constraints = new.constraints.iter();
        constraints
            .all(|(constraint, _)| constraint.is_valid(table).is_some())
            .then_some(new)
    }
}

impl Constraint {
    /// The foreign key, if it is one and is still there.
    pub fn reference<'a>(&self, table: &'a Table) -> Option<&'a Reference> {
        let Self::Reference(name) = self else {
            return None;
        };
        table.references.iter().find(|r| r.name == *name)
    }

    /// The same with the index that a new `UNIQUE` constraint has got.
    fn with_index(self, table: &Table) -> Self {
        let made = self.unique(table).map(|(index, _)| index.number);
        match self {
            Self::Unique { name, index: None } => Self::Unique { name, index: made },
            other => other,
        }
    }

    /// The `UNIQUE` constraint with its index, if it is one and is still there.
    pub fn unique<'a>(&self, table: &'a Table) -> Option<(&'a TableIndex, &'a Unique)> {
        let Self::Unique { name, index } = self else {
            return None;
        };
        table.uniques().find(|(found, unique)| match index {
            Some(number) => found.number == *number,
            None => unique.name.plain() == name,
        })
    }

    /// Whether all rows of the table are known to meet it. `None` if it isn't there any more.
    pub fn is_valid(&self, table: &Table) -> Option<bool> {
        match self {
            Self::Check(name) => {
                let check = table.checks.iter().find(|check| check.name == *name);
                check.map(|check| check.is_valid)
            }
            Self::Reference(_) => self.reference(table).map(|r| r.is_valid),
            Self::NotNull(index) => {
                let column = table.columns.get(*index)?;
                column.not_null.then_some(!column.may_have_nulls)
            }
            Self::Unique { .. } => self.unique(table).map(|(_, unique)| unique.is_filled),
        }
    }

    /// Makes it valid, or takes it away. A valid one stays. What this means for an index goes to `change`.
    pub fn settle(&self, table: &mut Table, is_met: bool, change: &mut Pending) {
        if self.is_valid(table) != Some(false) {
            return;
        }
        match self {
            Self::Check(name) => {
                table.checks.retain(|check| is_met || check.name != *name);
                let mut checks = table.checks.iter_mut();
                if let Some(check) = checks.find(|check| check.name == *name) {
                    check.is_valid = true;
                }
            }
            Self::Reference(name) => {
                table.references.retain(|r| is_met || r.name != *name);
                let mut references = table.references.iter_mut();
                if let Some(reference) = references.find(|r| r.name == *name) {
                    reference.is_valid = true;
                }
            }
            Self::NotNull(index) => {
                let column = &mut table.columns[*index];
                column.not_null = is_met;
                column.may_have_nulls = false;
            }
            Self::Unique { .. } => {
                let (index, unique) = self.unique(table).expect("it isn't valid yet");
                if is_met {
                    let filled = NewIndex {
                        is_filled: true,
                        ..NewIndex::of(table, index)
                    };
                    let new = ((&unique.name).into(), filled.encode());
                    change.redefined.insert(index.number, new);
                } else {
                    change.dropped.insert(index.number);
                    let others = table.indexes.iter().filter(|i| i.number != index.number);
                    let used = others.flat_map(|i| i.columns.iter().copied().chain(i.only));
                    let used: Vec<usize> = used.collect();
                    table.keep_computed(|index| used.contains(&index));
                }
            }
        }
    }

    /// A query that finds a row if one breaks the constraint. `None` if it isn't there any more, or is `UNIQUE`.
    pub fn search(&self, table: &Table, catalog: &Catalog) -> Option<String> {
        let quoted = |name: &str| Ident::with_quote('"', name).to_string();
        let name = table.name.sql();
        Some(match self {
            Self::Unique { .. } => return None,
            Self::Check(check) => {
                let check = table.checks.iter().find(|c| c.name == *check)?;
                format!("SELECT 1 FROM {name} WHERE NOT ({}) LIMIT 1", check.sql)
            }
            Self::NotNull(index) => {
                let column = quoted(&table.columns[*index].name);
                format!("SELECT 1 FROM {name} WHERE {column} IS NULL LIMIT 1")
            }
            Self::Reference(_) => {
                let reference = self.reference(table)?;
                let other = catalog.table(&reference.table)?;
                let pairs = reference
                    .columns
                    .iter()
                    .zip(reference.referred_columns(other));
                let pairs = pairs.map(|(column, of_key)| {
                    let column = quoted(&table.columns[*column].name);
                    (column, quoted(&other.columns[*of_key].name))
                });
                let pairs: Vec<_> = pairs.collect();
                let same = pairs.iter().map(|(a, b)| format!("x.{a} = y.{b}"));
                let set = pairs.iter().map(|(a, _)| format!("x.{a} IS NOT NULL"));
                format!(
                    "SELECT 1 FROM {name} AS x LEFT JOIN {} AS y ON {} WHERE {} AND y.{} IS NULL LIMIT 1",
                    other.name.sql(),
                    same.collect::<Vec<_>>().join(" AND "),
                    set.collect::<Vec<_>>().join(" AND "),
                    pairs[0].1
                )
            }
        })
    }

    /// The error if a row breaks it.
    pub fn broken(&self, table: &Table) -> SqlError {
        let of = &table.name;
        let (code, message) = match self {
            Self::Check(name) => (
                code::CHECK,
                format!("check constraint \"{name}\" of relation \"{of}\" is violated by some row"),
            ),
            Self::Reference(name) => (
                code::REFERENCE,
                format!(
                    "insert or update on table \"{of}\" violates foreign key constraint \"{name}\""
                ),
            ),
            Self::NotNull(index) => (
                code::NOT_NULL,
                format!(
                    "column \"{}\" of relation \"{of}\" contains null values",
                    table.columns[*index].name
                ),
            ),
            Self::Unique { name, .. } => (
                code::UNIQUE,
                format!(
                    "could not create unique index \"{name}\", because rows have the same values"
                ),
            ),
        };
        SqlError::new(code, message)
    }
}

impl TableChange {
    /// The tables that it lets the table refer to, with the columns there that it names.
    pub fn referred(
        &self,
        catalog: &Catalog,
        table: &Name,
    ) -> Result<Vec<(Name, Vec<String>)>, SqlError> {
        let mut found = Vec::new();
        let mut add = |key: &ast::ForeignKeyConstraint| {
            let columns = key.referred_columns.iter().map(name_of).collect();
            let (schema, name) = split_name(&key.foreign_table)?;
            let name = catalog.resolve_beside(schema.as_deref(), &name, table);
            found.push((name, columns));
            Ok::<_, SqlError>(())
        };
        match self {
            Self::AddConstraint { constraint, .. } => {
                if let TableConstraint::ForeignKey(key) = &**constraint {
                    add(key)?;
                }
            }
            Self::AddColumn { column, .. } => {
                for option in &column.options {
                    if let ast::ColumnOption::ForeignKey(key) = &option.option {
                        add(key)?;
                    }
                }
            }
            _ => {}
        }
        Ok(found)
    }
}

impl AlterPlan {
    /// The columns whose default it sets. A new column can't have the numbers of a sequence as its default.
    pub fn given_defaults(&self) -> Vec<String> {
        let Self::Table { changes, .. } = self else {
            return Vec::new();
        };
        let given = changes.iter().filter_map(|change| match change {
            TableChange::SetDefault {
                column,
                value: Some(_),
            } => Some(column.clone()),
            _ => None,
        });
        given.collect()
    }

    /// Each thing that it drops as a plan of its own, in this order, and whether that is with `CASCADE`. Defaults count too,
    /// because they can need a sequence that goes with its column.
    pub fn drops(&self) -> Vec<(Self, bool)> {
        let Self::Table {
            name,
            only,
            if_exists,
            changes,
        } = self
        else {
            return Vec::new();
        };
        let drops = changes.iter().filter_map(|change| {
            let cascade = match change {
                TableChange::DropColumn { cascade, .. }
                | TableChange::DropConstraint { cascade, .. } => *cascade,
                TableChange::SetDefault { value: None, .. } => false,
                _ => return None,
            };
            let plan = Self::Table {
                name: name.clone(),
                only: *only,
                if_exists: *if_exists,
                changes: vec![change.clone()],
            };
            Some((plan, cascade))
        });
        drops.collect()
    }

    /// Works out the new definitions, and what is left to do after that. `None` if there is no such table.
    pub fn resolve(
        &self,
        catalog: &Catalog,
        now: &Value,
        know: Know,
    ) -> Result<Option<Altered>, SqlError> {
        let (table, changes) = match self {
            Self::Table {
                name,
                only: Some(Only::View),
                ..
            } if catalog.has(name) && catalog.view(name).is_none() => {
                let message = format!("\"{name}\" is not a view");
                return Err(SqlError::new(code::WRONG_OBJECT, message));
            }
            Self::Table {
                name,
                only: Some(Only::Sequence),
                ..
            } if catalog.has(name) && !catalog.has_sequence(name) => {
                let message = format!("\"{name}\" is not a sequence");
                return Err(SqlError::new(code::WRONG_OBJECT, message));
            }
            Self::Table {
                name,
                only: _,
                if_exists,
                changes,
            } => match catalog.table(name) {
                Some(table) => (table, changes),
                None if let (Some(view), [TableChange::Rename { to }]) =
                    (catalog.view(name), &changes[..]) =>
                {
                    return rename_view(view, &name.beside(to), catalog).map(Some);
                }
                None if let (Some(sequence), [TableChange::Rename { to }]) =
                    (catalog.sequence_named(name), &changes[..]) =>
                {
                    return rename_sequence(sequence, &name.beside(to), catalog).map(Some);
                }
                None if catalog.has(name) => {
                    let message = format!("\"{name}\" is not a table");
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                }
                None if *if_exists => return Ok(None),
                None => return Err(catalog.no_table(name)),
            },
            Self::RenameIndex { name, to } => {
                let Some((table, _)) = catalog.index(name) else {
                    if catalog.has(name) {
                        let message = format!("\"{name}\" is not an index");
                        return Err(SqlError::new(code::WRONG_OBJECT, message));
                    }
                    return Err(catalog.no_table(name));
                };
                let mut draft = Draft::new(catalog, table, now, know);
                draft.rename_index(name.plain(), to)?;
                return draft.finish(table).map(Some);
            }
        };
        if table.placed_by.is_none() {
            let what = "altering a table from before rows had an order";
            return Err(SqlError::unsupported(what).hint("Copy the rows into a new table."));
        }
        let mut draft = Draft::new(catalog, table, now, know);
        for change in changes {
            draft.change(change)?;
        }
        let is_constraint = |change: &TableChange| {
            use TableChange::{AddConstraint, AddIndex, SetNotNull, ValidateConstraint};
            matches!(
                change,
                AddIndex(_) | AddConstraint { .. } | SetNotNull { .. } | ValidateConstraint { .. }
            )
        };
        if !table.is_new && !draft.unchecked.is_empty() && !changes.iter().all(is_constraint) {
            // If a row breaks it, the others would have to be undone.
            let what = "a constraint for old rows together with other changes";
            return Err(SqlError::unsupported(what).hint("Use an ALTER TABLE for each."));
        }
        draft.finish(table).map(Some)
    }
}

fn rename_view(view: &View, to: &Name, catalog: &Catalog) -> Result<Altered, SqlError> {
    if catalog.has(to) {
        let message = format!("relation \"{to}\" already exists");
        return Err(SqlError::new(code::DUPLICATE_TABLE, message));
    }
    let mut change = Pending::default();
    let new = (to.into(), view.new.encode()?);
    change.redefined.insert(view.number, new);
    rename_in_views((&view.name, to), catalog, &mut change)?;
    Ok(Altered {
        change,
        indexes: Vec::new(),
        sequences: Vec::new(),
        unchecked: Unchecked {
            table: view.number,
            name: to.clone(),
            constraints: Vec::new(),
        },
    })
}

fn rename_sequence(sequence: &Sequence, to: &Name, catalog: &Catalog) -> Result<Altered, SqlError> {
    if catalog.has(to) {
        let message = format!("relation \"{to}\" already exists");
        return Err(SqlError::new(code::DUPLICATE_TABLE, message));
    }
    let mut change = Pending::default();
    let new = (to.into(), NewSequence::of(sequence).encode());
    change.redefined.insert(sequence.number, new);
    let is_it = |column: &Column| matches!(&column.default, Some(Default::Sequence(name, _)) if *name == sequence.name);
    for table in catalog.all_tables() {
        if table.columns.iter().any(is_it) {
            let mut table = Table::clone(table);
            for column in table.columns.iter_mut().filter(|column| is_it(column)) {
                column.default = Some(Default::Sequence(to.clone(), None));
            }
            let new = ((&table.name).into(), table.encode());
            change.redefined.insert(table.number, new);
        }
    }
    Ok(Altered {
        change,
        indexes: Vec::new(),
        sequences: Vec::new(),
        unchecked: Unchecked {
            table: sequence.number,
            name: to.clone(),
            constraints: Vec::new(),
        },
    })
}

/// Tells all views that something has got a new name.
fn rename_in_views(
    (old, new): (&Name, &Name),
    catalog: &Catalog,
    change: &mut Pending,
) -> Result<(), SqlError> {
    for view in catalog.all_views() {
        if let Some(renamed) = view.new.renamed(old, new) {
            let new = ((&view.name).into(), renamed.encode()?);
            change.redefined.insert(view.number, new);
        }
    }
    Ok(())
}

impl<'a> Draft<'a> {
    fn new(catalog: &'a Catalog, table: &Arc<Table>, now: &'a Value, know: Know<'a>) -> Self {
        Self {
            catalog,
            old_columns: table.columns.len(),
            table: table.clone(),
            indexes: catalog.indexes_of(table),
            now,
            know,
            uniques: Vec::new(),
            sequences: Vec::new(),
            unchecked: Vec::new(),
            referred: Vec::new(),
        }
    }

    pub(super) fn table(&mut self) -> &mut Table {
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
                self.add_column(plan_column(column, self.catalog)?)
            }
            TableChange::DropColumn {
                name,
                if_exists,
                cascade,
            } => {
                if *if_exists && self.table.column(name).is_none() {
                    return Ok(());
                }
                self.drop_column(name, *cascade)
            }
            TableChange::RenameColumn { name, to } => {
                let index = self.column(name)?;
                self.check_free(to)?;
                for check in &mut self.table().checks {
                    check.sql = renamed_condition(&check.sql, Some((name, to)), None)?;
                }
                self.rename_in_generated(Some((name, to)), None)?;
                self.table().columns[index].name.clone_from(to);
                Ok(())
            }
            TableChange::SetDefault { column, value } => {
                let index = self.column(column)?;
                if self.table.columns[index].identity().is_some() {
                    return Err(self.is_identity(column));
                }
                if self.table.columns[index].generated().is_some() {
                    let table = &self.table.name;
                    let message = format!(
                        "column \"{column}\" of relation \"{table}\" is a generated column"
                    );
                    return Err(SqlError::new(code::SYNTAX, message));
                }
                let value = value.as_deref();
                let value =
                    value.map(|e| plan_default(e, &self.table.columns[index], self.catalog));
                self.table().columns[index].default = value.transpose()?.flatten();
                Ok(())
            }
            TableChange::SetNotNull { column } => {
                let index = self.column(column)?;
                self.set_not_null(index);
                Ok(())
            }
            TableChange::AddConstraint {
                constraint,
                is_unchecked,
            } => self.add_constraint(constraint, *is_unchecked),
            TableChange::AddIndex(plan) => self.add_index(plan),
            TableChange::ValidateConstraint { name } => {
                let of_reference = Constraint::Reference(name.clone());
                let of_check = Constraint::Check(name.clone());
                let of_unique = Constraint::Unique {
                    name: name.clone(),
                    index: None,
                };
                for constraint in [of_check, of_reference] {
                    match constraint.is_valid(&self.table) {
                        None => continue,
                        Some(true) => {}
                        Some(false) => self.unchecked.push((constraint, false)),
                    }
                    return Ok(());
                }
                // An index with the name of one of these is another thing.
                if of_unique.is_valid(&self.table) == Some(false) {
                    let of_unique = of_unique.with_index(&self.table);
                    self.unchecked.push((of_unique, false));
                    return Ok(());
                }
                if self.has_constraint(name) {
                    let message = format!(
                        "constraint \"{name}\" of relation \"{}\" is not a foreign key or check constraint",
                        self.table.name
                    );
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                }
                Err(self.no_constraint(name))
            }
            TableChange::DropNotNull { column } => {
                let index = self.column(column)?;
                let later = |(_, index): &(Name, TableIndex)| {
                    let unique = index.unique.as_ref();
                    unique.is_some_and(|unique| unique.kind == UniqueKind::PrimaryKey)
                };
                let later = self.indexes.iter().find(|index| later(index));
                let key = later.map_or(&self.table.key, |(_, key)| &key.columns);
                if key.contains(&index) {
                    let message = format!("column \"{column}\" is in a primary key");
                    return Err(SqlError::new(code::BAD_TABLE, message));
                }
                if self.table.columns[index].identity().is_some() {
                    return Err(self.is_identity(column));
                }
                let column = &mut self.table().columns[index];
                (column.not_null, column.may_have_nulls) = (false, false);
                Ok(())
            }
            TableChange::AddNumbers {
                column,
                kind,
                options,
            } => self.add_numbers(column, *kind, options),
            TableChange::SetType { column, ty, limit } => {
                let index = self.column(column)?;
                if let Some((other, _)) = self.table.generated_from(index).next() {
                    if self.table.columns[other].is_dropped() {
                        let what =
                            "another type for a column in an expression or in WHERE of an index";
                        return Err(SqlError::unsupported(what)
                            .hint("Drop the index, and make it again afterwards."));
                    }
                    let message = "cannot alter type of a column used by a generated column";
                    return Err(SqlError::new(code::UNSUPPORTED, message));
                }
                if self.table.columns[index].generated().is_some() {
                    let what = "another type for a generated column";
                    return Err(SqlError::unsupported(what).hint("Drop it, and add it again."));
                }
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
            TableChange::DropConstraint {
                name, if_exists, ..
            } => {
                let table = self.table();
                let before = table.checks.len() + table.references.len();
                table.checks.retain(|check| check.name != *name);
                table.references.retain(|reference| reference.name != *name);
                if table.checks.len() + table.references.len() < before {
                    return Ok(());
                }
                let is_it =
                    |(index, i): &(Name, TableIndex)| i.is_constraint() && index.plain() == name;
                if let Some(position) = self.indexes.iter().position(is_it) {
                    self.indexes.remove(position);
                    return Ok(());
                }
                if self.is_key(name) {
                    return Err(SqlError::unsupported("dropping a primary key"));
                }
                if *if_exists {
                    return Ok(());
                }
                Err(self.no_constraint(name))
            }
            // Alone, they have been done somewhere else.
            TableChange::SetSchema(_) => Err(SqlError::unsupported(
                "SET SCHEMA together with other changes",
            )),
            TableChange::SetOwner(_) => Err(SqlError::unsupported(
                "OWNER TO together with other changes",
            )),
            TableChange::RenameConstraint { name, to } => self.rename_constraint(name, to),
            TableChange::Rename { to } => {
                self.check_new_name(to)?;
                let old_key = self.table.key_name();
                let new = self.table.name.beside(to);
                let old = std::mem::replace(&mut self.table().name, new.clone());
                if let (Some(old), Some(new)) = (old_key, self.table.key_name()) {
                    self.rename_comments(old.plain(), new.plain());
                }
                for reference in &mut self.table().references {
                    if reference.table == old {
                        reference.table.clone_from(&new);
                    }
                }
                for check in &mut self.table().checks {
                    check.sql = renamed_condition(&check.sql, None, Some(&new))?;
                }
                self.rename_in_generated(None, Some(&new))?;
                Ok(())
            }
        }
    }

    fn is_identity(&self, column: &str) -> SqlError {
        let table = &self.table.name;
        let message = format!("column \"{column}\" of relation \"{table}\" is an identity column");
        SqlError::new(code::SYNTAX, message)
    }

    fn add_numbers(
        &mut self,
        name: &str,
        kind: Numbered,
        options: &[SequenceOptions],
    ) -> Result<(), SqlError> {
        let index = self.column(name)?;
        let column = &self.table.columns[index];
        // The rows of an older table may still have nulls, which can take the NOT NULL away again.
        let is_known = column.never_null() || self.table.is_new && column.not_null;
        let problem = if !is_known {
            "must be declared NOT NULL before identity can be added"
        } else if column.identity().is_some() {
            "is already an identity column"
        } else if column.default.is_some() {
            "already has a default value"
        } else {
            let sequence = match sequence_name(options) {
                Some(name) => {
                    self.check_new_name(&name)?;
                    name
                }
                None => constraint_name(self.table.name.plain(), Some(name), "seq", |name| {
                    self.is_taken(name)
                }),
            };
            let options = plan_numbers(options, column.ty, None)?;
            let new = NewSequence::of_column(self.table.name.clone(), index, options);
            self.sequences
                .push((self.table.name.beside(&sequence), new));
            self.table().columns[index].default = Some(Default::Number(kind));
            return Ok(());
        };
        let table = &self.table.name;
        let message = format!("column \"{name}\" of relation \"{table}\" {problem}");
        Err(SqlError::new(code::NOT_POSSIBLE_NOW, message))
    }

    fn no_constraint(&self, name: &str) -> SqlError {
        let table = &self.table.name;
        let message = format!("constraint \"{name}\" of relation \"{table}\" does not exist");
        SqlError::new(code::NO_SETTING, message)
    }

    fn is_taken(&self, name: &str) -> bool {
        let uniques = self.uniques.iter().map(|(new, ..)| new);
        let mut new = uniques.chain(self.sequences.iter().map(|(new, _)| new));
        let name = self.table.name.beside(name);
        self.catalog.has(&name) || new.any(|new| *new == name)
    }

    /// Checks the new name of a table or an index.
    fn check_new_name(&self, name: &str) -> Result<(), SqlError> {
        if self.is_taken(name) {
            let message = format!("relation \"{name}\" already exists");
            return Err(SqlError::new(code::DUPLICATE_TABLE, message));
        }
        Ok(())
    }

    /// Fails if the table can't have another column.
    pub(super) fn check_room(&self) -> Result<(), SqlError> {
        let hidden = usize::from(self.table.has_hidden_key());
        if self.table.columns.len() - hidden >= MAX_COLUMNS {
            let message = format!("a table can have at most {MAX_COLUMNS} columns");
            let hint = "Those that were dropped count too.";
            return Err(SqlError::new(code::TOO_MANY_COLUMNS, message).hint(hint));
        }
        Ok(())
    }

    fn add_column(&mut self, new: NewColumn) -> Result<(), SqlError> {
        let NewColumn {
            mut column,
            is_key,
            key_name,
            is_unique,
            checks,
            references,
            numbers,
        } = new;
        if numbers.is_some() {
            let what = "a new column that numbers its rows";
            return Err(SqlError::unsupported(what).hint(
                "Add it without that, fill it with UPDATE, and use ALTER COLUMN … SET NOT NULL and then ADD \
                 GENERATED BY DEFAULT AS IDENTITY.",
            ));
        }
        self.check_free(&column.name)?;
        let of_checks = checks.iter().filter_map(|(name, _)| *name);
        for name in of_checks.chain(references.iter().filter_map(|(name, ..)| *name)) {
            self.check_new_constraint(&name_of(name))?;
        }
        // The hidden key of a table without one doesn't count.
        self.check_room()?;
        if is_key {
            self.check_no_key()?;
            column.not_null = true;
        }
        let missing = self.value_for_old_rows(&column)?;
        let index = self.table.columns.len();
        let is_generated = column.generated().is_some();
        if is_generated {
            let what = if !is_unique.is_empty() || is_key || !references.is_empty() {
                Some("a new generated column with a key")
            } else if !checks.is_empty() {
                Some("a new generated column with a CHECK")
            } else {
                None
            };
            if let Some(what) = what {
                return Err(SqlError::unsupported(what)
                    .hint("Make it together with the table, or leave that out."));
            }
        }
        if is_generated && column.not_null {
            let what = "a new generated column with NOT NULL";
            return Err(SqlError::unsupported(what)
                .hint("Add it without that, and use ALTER COLUMN … SET NOT NULL afterwards."));
        }
        if is_generated {
            // The session looks whether the old rows have a value there.
        } else if missing.is_null() && column.not_null && self.table.is_new {
            // The transaction knows whether there are rows.
            column.may_have_nulls = true;
            self.unchecked.push((Constraint::NotNull(index), true));
        } else if missing.is_null() && column.not_null {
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
        let name = column.name.clone();
        column.missing = Some(missing.clone());
        self.table().columns.push(column);
        if is_generated {
            // Whether it can be read again is only known after all changes, see `resolve`.
            resolve_generated(&mut self.table, &self.catalog.types)?;
        }
        let old: Vec<_> = self.table.checks.iter().map(|c| c.name.clone()).collect();
        let checks = plan_checks(&self.table, &checks, &self.catalog.types)?;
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
        for reference in
            plan_references(&self.table, &self.index_names(), &references, self.catalog)?
        {
            let other = self.referred(&reference.table)?;
            let reference = reference.resolve(&self.table, &other, &[])?;
            self.table().references.push(reference);
        }
        if is_key {
            self.add_key(NewUnique {
                name: key_name,
                columns: vec![index],
                only: None,
                kind: Some(UniqueKind::PrimaryKey),
            })?;
        }
        let columns = vec![index];
        // More of them would say the same.
        let name = is_unique.iter().flatten().next().cloned();
        match is_unique.is_empty() {
            true => Ok(()),
            false => self.add_unique(NewUnique {
                name,
                columns,
                only: None,
                kind: Some(UniqueKind::Constraint),
            }),
        }
    }

    /// Fails if there is a primary key.
    fn check_no_key(&self) -> Result<(), SqlError> {
        let is_key = |kind: Option<UniqueKind>| kind == Some(UniqueKind::PrimaryKey);
        let kind_of = |index: &TableIndex| index.unique.as_ref().map(|unique| unique.kind);
        if self.table.has_hidden_key()
            && !self.indexes.iter().any(|(_, index)| is_key(kind_of(index)))
            && !self.uniques.iter().any(|(_, index)| is_key(index.unique))
        {
            return Ok(());
        }
        let table = &self.table.name;
        let message = format!("multiple primary keys for table \"{table}\" are not allowed");
        Err(SqlError::new(code::BAD_TABLE, message))
    }

    /// Adds a primary key to a table that was made without one.
    fn add_key(&mut self, new: NewUnique) -> Result<(), SqlError> {
        self.check_no_key()?;
        new.check()?;
        for index in &new.columns {
            check_key_type(self.table.columns[*index].ty)?;
        }
        for index in &new.columns {
            self.set_not_null(*index);
        }
        let name = match new.name {
            Some(name) => {
                self.check_new_constraint(&name)?;
                self.check_new_name(&name)?;
                name
            }
            None => constraint_name(self.table.name.plain(), None, "pkey", |name| {
                self.is_taken(name) || self.has_constraint(name)
            }),
        };
        self.add_unique_index(name, new.columns, None, UniqueKind::PrimaryKey);
        Ok(())
    }

    /// `CREATE INDEX`
    fn add_index(&mut self, plan: &IndexPlan) -> Result<(), SqlError> {
        let name = plan.name(&self.table, |name| self.is_taken(name.plain()));
        let name = name.plain();
        if self.is_taken(name) {
            return match plan.if_not_exists {
                true => Ok(()),
                false => self.check_new_name(name),
            };
        }
        let mut columns = Vec::new();
        for (place, key) in plan.keys.iter().enumerate() {
            columns.push(match key {
                IndexKey::Column(column) => plan.column(&self.table, place, column)?,
                IndexKey::Expression(e) => {
                    let index = self.computed_column(e, false)?;
                    plan.check_type(place, self.table.columns[index].ty)?;
                    index
                }
            });
        }
        let only = plan.only.as_ref();
        let only = only.map(|e| self.computed_column(e, true)).transpose()?;
        match plan.is_unique {
            true => self.add_unique_index(name.into(), columns, only, UniqueKind::Index),
            false => {
                let index = NewIndex {
                    table: self.table.name.clone(),
                    columns,
                    only,
                    unique: None,
                    is_filled: true,
                };
                self.uniques.push((self.table.name.beside(name), index));
            }
        }
        Ok(())
    }

    fn set_not_null(&mut self, index: usize) {
        if self.table.columns[index].never_null() {
            return;
        }
        let column = &mut self.table().columns[index];
        (column.not_null, column.may_have_nulls) = (true, true);
        self.unchecked.push((Constraint::NotNull(index), true));
    }

    fn add_unique(&mut self, new: NewUnique) -> Result<(), SqlError> {
        new.check()?;
        for index in &new.columns {
            check_key_type(self.table.columns[*index].ty)?;
        }
        let has_name = new.name.is_some();
        let name = new.name(&self.table, |name| {
            let name = name.plain();
            self.is_taken(name) || (!has_name && self.has_constraint(name))
        })?;
        self.check_new_constraint(name.plain())?;
        self.add_unique_index(
            name.plain().into(),
            new.columns,
            None,
            UniqueKind::Constraint,
        );
        Ok(())
    }

    /// Adds an index that keeps the values of these columns apart. Its name must be free.
    fn add_unique_index(
        &mut self,
        name: String,
        columns: Vec<usize>,
        only: Option<usize>,
        kind: UniqueKind,
    ) {
        // Rows without a value have no entry.
        let has_none = |index: &usize| {
            let is_new = *index >= self.old_columns;
            let column = &self.table.columns[*index];
            is_new && column.missing == Some(Value::Null) && column.generated().is_none()
        };
        let is_filled = columns.iter().any(has_none);
        if !is_filled {
            let constraint = Constraint::Unique {
                name: name.clone(),
                index: None,
            };
            self.unchecked.push((constraint, true));
        }
        let index = NewIndex {
            table: self.table.name.clone(),
            columns,
            only,
            unique: Some(kind),
            is_filled,
        };
        self.uniques.push((self.table.name.beside(&name), index));
    }

    /// The table that a new foreign key refers to.
    fn referred(&self, name: &Name) -> Result<Arc<Table>, SqlError> {
        if *name == self.table.name {
            return Ok(self.table.clone());
        }
        let other = self.catalog.table(name);
        other.cloned().ok_or_else(|| self.catalog.no_table(name))
    }

    fn has_constraint(&self, name: &str) -> bool {
        self.table.checks.iter().any(|check| check.name == name)
            || self.table.references.iter().any(|r| r.name == name)
            || self.index_names().iter().any(|index| index == name)
    }

    /// Whether the primary key is called this.
    fn is_key(&self, name: &str) -> bool {
        self.table.key_name().is_some_and(|key| key.plain() == name)
    }

    /// The names of the constraints that have an index.
    fn index_names(&self) -> Vec<String> {
        let indexes = self.indexes.iter().filter(|(_, i)| i.is_constraint());
        let new = self.uniques.iter();
        let new = new.filter(|(_, i)| i.unique != Some(UniqueKind::Index));
        let names = indexes
            .map(|(name, _)| name)
            .chain(new.map(|(name, _)| name));
        let names = names.cloned().chain(self.table.key_name());
        names.map(|name| name.plain().into()).collect()
    }

    fn check_new_constraint(&self, name: &str) -> Result<(), SqlError> {
        if !self.has_constraint(name) {
            return Ok(());
        }
        let table = &self.table.name;
        let message = format!("constraint \"{name}\" for relation \"{table}\" already exists");
        Err(SqlError::new(code::DUPLICATE_OBJECT, message))
    }

    fn add_constraint(
        &mut self,
        constraint: &TableConstraint,
        is_unchecked: bool,
    ) -> Result<(), SqlError> {
        let name = match constraint {
            TableConstraint::Check(check) => check.name.as_ref(),
            TableConstraint::ForeignKey(key) => key.name.as_ref(),
            TableConstraint::PrimaryKey(key) => {
                self.check_no_key()?;
                let new = plan_key(constraint, key, &self.table)?;
                if is_unchecked {
                    let message = "PRIMARY KEY constraints cannot be marked NOT VALID";
                    return Err(SqlError::new(code::UNSUPPORTED, message));
                }
                return self.add_key(new);
            }
            TableConstraint::Unique(unique) => {
                let new = plan_unique(constraint, unique, &self.table)?;
                if is_unchecked {
                    let message = "UNIQUE constraints cannot be marked NOT VALID";
                    return Err(SqlError::new(code::UNSUPPORTED, message));
                }
                return self.add_unique(new);
            }
            _ => return Err(unsupported_constraint(constraint)),
        };
        if let Some(name) = name {
            self.check_new_constraint(&name_of(name))?;
        }
        let added = match constraint {
            TableConstraint::Check(check) => {
                let mut checks = plan_checks(&self.table, &[(name, check)], &self.catalog.types)?;
                let old = &self.table.checks;
                let is_new = |check: &&mut Check| old.iter().all(|c| c.name != check.name);
                let new = checks.iter_mut().find(is_new).expect("just added");
                new.is_valid = false;
                let added = Constraint::Check(new.name.clone());
                self.table().checks = checks;
                added
            }
            TableConstraint::ForeignKey(key) => {
                let references = [(name, key.columns.clone(), key)];
                let mut references =
                    plan_references(&self.table, &self.index_names(), &references, self.catalog)?;
                let new = references.pop().expect("there is one");
                let other = self.referred(&new.table)?;
                let mut new = new.resolve(&self.table, &other, &[])?;
                new.is_valid = false;
                let added = Constraint::Reference(new.name.clone());
                self.table().references.push(new);
                if other.number != self.table.number {
                    self.referred.push(other);
                }
                added
            }
            _ => unreachable!("refused above"),
        };
        if !is_unchecked {
            self.unchecked.push((added, true));
        }
        Ok(())
    }

    /// The value that a new column has in the rows that are there.
    fn value_for_old_rows(&self, column: &Column) -> Result<Value, SqlError> {
        let is_random = match &column.default {
            Some(Default::UuidV7 | Default::UuidV4 | Default::Sequence(..)) => true,
            Some(Default::Computed(_, value)) => value.has(|e| e.is_random()),
            _ => false,
        };
        if is_random {
            return Err(SqlError::unsupported("a new column with a random default").hint(
                "Add it without the default, fill it with UPDATE, and set the default afterwards.",
            ));
        }
        let table = Table {
            columns: vec![column.clone()],
            ..Table::clone(&self.table)
        };
        let mut value = default_value(&table, 0);
        value.fill_with(&[], self.now, Some(self.know));
        column.check(value.eval(&|_| unreachable!("a default has no columns"))?)
    }

    /// Tells the columns that are worked out from others that these or the table have other names now.
    fn rename_in_generated(
        &mut self,
        column: Option<(&str, &str)>,
        table: Option<&Name>,
    ) -> Result<(), SqlError> {
        for of in &mut self.table().columns {
            if let Some(Default::Generated(generated)) = &mut of.default {
                generated.sql = renamed_condition(&generated.sql, column, table)?;
            }
        }
        Ok(())
    }

    fn drop_column(&mut self, name: &str, cascade: bool) -> Result<(), SqlError> {
        let index = self.column(name)?;
        // An index is dropped with any of the columns that it needs.
        let computed = self.table.generated_from(index).map(|(other, _)| other);
        let is_hidden = |other: &usize| self.table.columns[*other].is_dropped();
        let gone: Vec<usize> = computed.filter(is_hidden).chain([index]).collect();
        self.indexes
            .retain(|(_, i)| !gone.iter().any(|column| i.needs(*column)));
        let from_it = self.table.generated_from(index);
        let from_it = from_it.filter(|(other, _)| !self.table.columns[*other].is_dropped());
        let from_it: Vec<_> = from_it
            .map(|(other, _)| self.table.columns[other].name.clone())
            .collect();
        for other in &from_it {
            if !cascade {
                let table = &self.table.name;
                let message = format!(
                    "cannot drop column {name} of table {table} because other objects depend on it"
                );
                return Err(SqlError::new(code::NEEDED, message).hint(format!(
                    "Column {other} is worked out from it. Use DROP ... CASCADE to drop the dependent objects too."
                )));
            }
            self.drop_column(other, cascade)?;
        }
        if self.table.key.contains(&index) {
            let what = "dropping a column of the primary key";
            return Err(SqlError::unsupported(what));
        }
        self.forget_computed();
        let table = self.table();
        table.references.retain(|r| !r.columns.contains(&index));
        table.sequences.retain(|sequence| {
            let owner = sequence.owner.as_ref();
            owner.is_none_or(|owner| owner.column != index)
        });
        table.checks.retain(|check| !check.reads.contains(&index));
        table.columns[index].drop();
        Ok(())
    }

    fn rename_constraint(&mut self, name: &str, to: &str) -> Result<(), SqlError> {
        let of_index = |name: &str| {
            let mut indexes = self.indexes.iter();
            indexes.any(|(index, i)| i.is_constraint() && index.plain() == name)
        };
        let has = |name: &str| {
            self.table.checks.iter().any(|check| check.name == name)
                || self.table.references.iter().any(|r| r.name == name)
                || of_index(name)
        };
        if !has(name) {
            if self.is_key(name) {
                return Err(SqlError::unsupported("renaming a primary key"));
            }
            let table = &self.table.name;
            let message = format!("constraint \"{name}\" for table \"{table}\" does not exist");
            return Err(SqlError::new(code::NO_SETTING, message));
        }
        if of_index(name) {
            return self.rename_index(name, to);
        }
        self.check_new_constraint(to)?;
        let table = self.table();
        let checks = table.checks.iter_mut().map(|check| &mut check.name);
        let references = table.references.iter_mut().map(|r| &mut r.name);
        let mut names = checks.chain(references);
        let found = names.find(|found| *found == name).expect("it is there");
        *found = to.into();
        table.checks.sort_by(|a, b| a.name.cmp(&b.name));
        self.rename_comments(name, to);
        Ok(())
    }

    fn rename_index(&mut self, name: &str, to: &str) -> Result<(), SqlError> {
        self.check_new_name(to)?;
        let mut indexes = self.indexes.iter();
        if indexes.any(|(index, i)| i.is_constraint() && index.plain() == name) {
            self.check_new_constraint(to)?;
        }
        let mut indexes = self.indexes.iter_mut();
        let found = indexes.find(|(index, _)| index.plain() == name);
        let found = &mut found.expect("it is there").0;
        *found = found.beside(to);
        self.rename_comments(name, to);
        Ok(())
    }

    /// Takes away the comments on what is gone, and the rights.
    fn forget_comments(&mut self) {
        let is_gone = |(part, name): &(Part, String)| match part {
            Part::Constraint => !self.has_constraint(name),
            Part::Index => {
                self.indexes.iter().all(|(index, _)| index.plain() != name) && !self.is_key(name)
            }
        };
        let of_parts = self.table.about.parts.keys();
        let parts: Vec<_> = of_parts.filter(|key| is_gone(key)).cloned().collect();
        let of_columns = self.table.about.columns.keys().copied();
        let is_dropped = |index: &usize| self.table.columns[*index].is_dropped();
        let columns: Vec<_> = of_columns.filter(is_dropped).collect();
        let mut with_rights = self.table.about.access.columns.keys();
        if with_rights.any(is_dropped) {
            let table = Arc::clone(&self.table);
            let access = &mut Arc::make_mut(&mut self.table().about).access;
            (access.columns).retain(|index, _| !table.columns[*index].is_dropped());
        }
        if parts.is_empty() && columns.is_empty() {
            return;
        }
        let comments = Arc::make_mut(&mut self.table().about);
        comments.parts.retain(|key, _| !parts.contains(key));
        comments.columns.retain(|key, _| !columns.contains(key));
    }

    fn rename_comments(&mut self, name: &str, to: &str) {
        if self.table.about.has(name) {
            Arc::make_mut(&mut self.table().about).rename(name, to);
        }
    }

    /// Compares it with the table as it was.
    fn finish(mut self, old: &Arc<Table>) -> Result<Altered, SqlError> {
        self.forget_computed();
        self.forget_comments();
        if self
            .table
            .columns
            .iter()
            .any(|c| c.ty.enumeration().is_some())
        {
            self.catalog
                .types
                .renew(&mut Arc::make_mut(&mut self.table).columns)?;
        }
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
                let definition = NewIndex::of(table, &index);
                let new = ((new_name).into(), definition.encode());
                pending.redefined.insert(index.number, new);
            }
        }
        for sequence in &old.sequences {
            if !table.sequences.contains(sequence) {
                pending.dropped.insert(sequence.number);
            } else if is_renamed {
                let mut definition = NewSequence::of(sequence);
                definition.rename_table(&table.name);
                let new = ((&sequence.name).into(), definition.encode());
                pending.redefined.insert(sequence.number, new);
            }
        }
        if is_renamed {
            rename_in_views((&old.name, &table.name), self.catalog, &mut pending)?;
            for (other, _) in self.catalog.referrers(&old.name) {
                if other.number != old.number {
                    let mut other = Table::clone(other);
                    for reference in &mut other.references {
                        if reference.table == old.name {
                            reference.table.clone_from(&table.name);
                        }
                    }
                    let new = ((&other.name).into(), other.encode());
                    pending.redefined.insert(other.number, new);
                }
            }
        }
        // Also if only a unique constraint is gone or new, or else others would still write its entries, or not yet.
        let has_other_indexes = !pending.dropped.is_empty() || !self.uniques.is_empty();
        let definition = table.encode();
        if definition != old.encode() || is_renamed || has_other_indexes {
            // The conditions of its CHECKs have to mean something with the new names and types.
            if Table::decode(table.number, table.name.key(), &definition).is_none() {
                let message =
                    "a CHECK, a generated column or an index of the table doesn't fit the change";
                return Err(SqlError::unsupported(message));
            }
            let new = ((&table.name).into(), definition);
            pending.redefined.insert(table.number, new);
        }
        // Whoever deletes rows there has to know of the new foreign key, so nobody may use the table as it was.
        for other in self.referred {
            let new = ((&other.name).into(), other.encode());
            pending.redefined.insert(other.number, new);
        }
        let unchecked = Unchecked {
            table: old.number,
            name: table.name.clone(),
            constraints: self.unchecked,
        };
        let indexes = self.uniques.into_iter().map(|(name, mut index)| {
            index.table.clone_from(&table.name);
            (name, index)
        });
        let sequences = self.sequences.into_iter().map(|(name, mut new)| {
            new.rename_table(&table.name);
            (name, new)
        });
        Ok(Altered {
            sequences: sequences.collect(),
            indexes: indexes.collect(),
            change: pending,
            unchecked,
        })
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
    if let (Some(old_item), Some(new_item)) = (old.0.element(), new.0.element()) {
        return is_wider((old_item, old.1), (new_item, new.1));
    }
    if let (Some(old), Some(new)) = (size(old.0), size(new.0)) {
        return new >= old;
    }
    // Without the spaces at the end, they are the same.
    let is_from_char =
        matches!(old.0, Type::Char(_) | Type::Letter) && new.0.is_text() && new.0 != Type::Letter;
    (old.0 == new.0 || is_from_char)
        && match (old.1, new.1) {
            (_, Limit::None) => true,
            (Limit::None, Limit::Seconds(6)) => true,
            (Limit::Seconds(old), Limit::Seconds(new)) => new >= old,
            (Limit::Length(old) | Limit::Char(old), Limit::Length(new) | Limit::Char(new)) => {
                new >= old
            }
            // All numbers have the same number of decimal places.
            (Limit::Digits(old, scale), Limit::Digits(new, other)) => new >= old && scale == other,
            _ => false,
        }
}
