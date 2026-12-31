//! CREATE INDEX.

use sqlparser::ast::{self, Expr as Ast, IndexType};

use super::alter::{AlterPlan, TableChange};
use super::check::constraint_name;
use super::create_table::check_name;
use super::{NewUnique, Plan, relation_named};
use crate::sql::bind::{name_of, split_name};
use crate::sql::catalog::{Catalog, NewIndex, Table, UniqueKind};
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;
use crate::sql::sequence::NewSequence;
use crate::sql::value::Type;

/// The most columns of an index, as in Postgres.
pub(super) const MAX_INDEX_COLUMNS: usize = 32;

pub(super) fn plan_create_index(
    create: &ast::CreateIndex,
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    let no = |what: &str| Err(SqlError::unsupported(what));
    // Every field is here, so that none can be ignored.
    let ast::CreateIndex {
        name,
        table_name,
        using,
        columns,
        unique,
        concurrently,
        r#async,
        if_not_exists,
        include,
        nulls_distinct,
        with,
        predicate,
        index_options,
        alter_options,
    } = create;
    if !matches!(using, None | Some(IndexType::BTree)) {
        return no("an index that is not a btree");
    }
    if predicate.is_some() {
        return no("an index with WHERE");
    }
    let has_more = *r#async
        || !include.is_empty()
        || nulls_distinct.is_some()
        || !with.is_empty()
        || !index_options.is_empty()
        || !alter_options.is_empty();
    if has_more {
        return Err(super::unsupported_clause(create));
    }
    let name = match name {
        Some(name) => {
            let (schema, name) = split_name(name)?;
            // Postgres doesn't allow it at all, because it is always that of the table.
            if schema.is_some() {
                return Err(super::unsupported_clause(create));
            }
            check_name(&name)?;
            Some(name)
        }
        None if *if_not_exists => {
            let message = "IF NOT EXISTS needs a name for the index";
            return Err(SqlError::new(code::SYNTAX, message));
        }
        None => None,
    };
    let table = relation_named(table_name, catalog)?;
    let mut names = Vec::new();
    let mut texts = Vec::new();
    for column in columns {
        let Ast::Identifier(name) = &column.column.expr else {
            return no("an index on an expression");
        };
        let ast::OrderByOptions { sort, nulls_first } = &column.column.options;
        // This is the order that it has.
        let is_plain =
            matches!(sort, None | Some(ast::OrderBySort::Asc)) && *nulls_first != Some(true);
        if !is_plain {
            return Err(
                SqlError::unsupported("the order of a column in an index").hint(
                    "Leave it out. An index can be read in both directions, so it also helps with ORDER BY … DESC.",
                ),
            );
        }
        if column.column.with_fill.is_some() {
            return Err(super::unsupported_clause(create));
        }
        // An index has the order of the bytes anyway, so these are the same as none.
        if let Some(class) = &column.operator_class {
            match split_name(class)? {
                (None, class) if ["text_pattern_ops", "varchar_pattern_ops"].contains(&&*class) => {
                    texts.push((name_of(name), class));
                }
                _ => return Err(super::unsupported_clause(create)),
            }
        }
        names.push(name_of(name));
    }
    if names.len() > MAX_INDEX_COLUMNS {
        let message = format!("cannot use more than {MAX_INDEX_COLUMNS} columns in an index");
        return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
    }
    Ok(Plan::CreateIndex(IndexPlan {
        name,
        table,
        columns: names,
        texts,
        if_not_exists: *if_not_exists,
        is_unique: *unique,
        is_concurrent: *concurrently,
    }))
}

impl NewUnique {
    /// Its name, which is also that of its index. Without one, it gets the same as in Postgres.
    pub fn name(&self, table: &Table, is_taken: impl Fn(&Name) -> bool) -> Result<Name, SqlError> {
        let is_taken = |name: &str| is_taken(&table.name.beside(name));
        if let Some(name) = &self.name {
            return match is_taken(name) {
                false => Ok(table.name.beside(name)),
                true => {
                    let message = format!("relation \"{name}\" already exists");
                    Err(SqlError::new(code::DUPLICATE_TABLE, message))
                }
            };
        }
        let columns: Vec<_> = self
            .columns
            .iter()
            .map(|index| &*table.columns[*index].name)
            .collect();
        let columns = columns.join("_");
        let table = &table.name;
        let what = match self.kind {
            None | Some(UniqueKind::Index) => "idx",
            Some(UniqueKind::Constraint | UniqueKind::PrimaryKey) => "key",
        };
        let name = constraint_name(table.plain(), Some(&columns), what, is_taken);
        Ok(table.beside(&name))
    }
}

impl NewSequence {
    /// The name that Postgres gives to the sequence of a column.
    pub fn name(&self, table: &Table, is_taken: impl Fn(&Name) -> bool) -> Name {
        let column = self.owner.as_ref().map(|owner| owner.column);
        let column = column.map(|column| &*table.columns[column].name);
        let table = &table.name;
        let is_taken = |name: &str| is_taken(&table.beside(name));
        table.beside(&constraint_name(table.plain(), column, "seq", is_taken))
    }
}

/// An index whose table isn't known yet, because it can be one that the same transaction makes.
#[derive(Clone, Debug)]
pub(crate) struct IndexPlan {
    pub name: Option<String>,
    pub table: Name,
    pub columns: Vec<String>,
    /// Those that have to be texts, each with the operator class that says so.
    texts: Vec<(String, String)>,
    pub if_not_exists: bool,
    pub is_unique: bool,
    /// `CONCURRENTLY`. No index keeps anybody from writing, so this only means that it can't be in a transaction.
    pub is_concurrent: bool,
}

impl IndexPlan {
    /// The same as a change of the table.
    pub fn as_change(&self) -> AlterPlan {
        AlterPlan::Table {
            name: self.table.clone(),
            only: None,
            if_exists: false,
            changes: vec![TableChange::AddUniqueIndex(self.clone())],
        }
    }

    /// The index and its name. Without a name, it gets the same as in Postgres.
    pub fn resolve(
        &self,
        table: &Table,
        is_taken: impl Fn(&Name) -> bool,
    ) -> Result<(Name, NewIndex), SqlError> {
        let columns = self.columns.iter().map(|name| {
            table.column(name).ok_or_else(|| {
                let message = format!("column \"{name}\" does not exist");
                SqlError::new(code::NO_COLUMN, message)
            })
        });
        let columns = columns.collect::<Result<Vec<_>, _>>()?;
        for (name, class) in &self.texts {
            let ty = table.column(name).map(|index| table.columns[index].ty);
            if let Some(ty) = ty.filter(|ty| *ty != Type::Text) {
                let message = format!(
                    "operator class \"{class}\" does not accept data type {}",
                    ty.name()
                );
                return Err(SqlError::new(code::TYPE_MISMATCH, message));
            }
        }
        for index in &columns {
            super::create_table::check_key_type(table.columns[*index].ty)?;
            table.check_can_have_index(*index)?;
        }
        let index = NewIndex {
            table: table.name.clone(),
            columns,
            unique: self.is_unique.then_some(UniqueKind::Index),
            is_filled: true,
        };
        let name = match &self.name {
            Some(name) => name.clone(),
            None => {
                let columns = self.columns.join("_");
                let is_taken = |name: &str| is_taken(&table.name.beside(name));
                constraint_name(table.name.plain(), Some(&columns), "idx", is_taken)
            }
        };
        Ok((table.name.beside(&name), index))
    }
}
