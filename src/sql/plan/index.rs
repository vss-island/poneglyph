//! CREATE INDEX.

use sqlparser::ast::{self, Expr as Ast, IndexType};

use super::alter::{AlterPlan, TableChange};
use super::check::constraint_name;
use super::create_table::check_name;
use super::parse::parse_expression;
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
    let has_more = *r#async
        || !include.is_empty()
        || nulls_distinct.is_some()
        || !index_options.is_empty()
        || !alter_options.is_empty();
    if has_more {
        return Err(super::unsupported_clause(create));
    }
    for option in with {
        let ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Eq,
            right,
        } = option
        else {
            return Err(super::unsupported_clause(create));
        };
        super::create_table::check_storage_option(&left.to_string(), right)?;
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
    let mut keys = Vec::new();
    let mut texts = Vec::new();
    for column in columns {
        let key = IndexKey::of(&column.column.expr);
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
                    texts.push((keys.len(), class));
                }
                _ => return Err(super::unsupported_clause(create)),
            }
        }
        keys.push(key);
    }
    if keys.len() > MAX_INDEX_COLUMNS {
        let message = format!("cannot use more than {MAX_INDEX_COLUMNS} columns in an index");
        return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
    }
    Ok(Plan::CreateIndex(IndexPlan {
        name,
        table,
        keys,
        only: predicate.clone().map(Box::new),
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
        let columns = key_names(table, &self.columns).join("_");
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

/// What the rows are found by.
#[derive(Clone, Debug)]
pub(crate) enum IndexKey {
    Column(String),
    Expression(Box<Ast>),
}

impl IndexKey {
    pub fn of(e: &Ast) -> Self {
        match without_parentheses(e) {
            Ast::Identifier(name) => Self::Column(name_of(name)),
            e => Self::Expression(Box::new(e.clone())),
        }
    }
}

/// Whether an expression is written as a call, which needs no parentheses.
pub(crate) fn is_call(sql: &str) -> bool {
    parse_expression(sql).is_ok_and(|e| matches!(e, Ast::Function(_)))
}

fn without_parentheses(e: &Ast) -> &Ast {
    match e {
        Ast::Nested(e) => without_parentheses(e),
        e => e,
    }
}

/// An index whose table isn't known yet, because it can be one that the same transaction makes.
#[derive(Clone, Debug)]
pub(crate) struct IndexPlan {
    pub name: Option<String>,
    pub table: Name,
    pub keys: Vec<IndexKey>,
    /// The condition of `WHERE`.
    pub only: Option<Box<Ast>>,
    /// The places of the keys that have to be texts, each with the operator class that says so.
    texts: Vec<(usize, String)>,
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
            changes: vec![TableChange::AddIndex(self.clone())],
        }
    }

    /// Whether the table has to change for it, or its rows have to be compared.
    pub fn changes_table(&self) -> bool {
        let is_column = |key: &IndexKey| matches!(key, IndexKey::Column(_));
        self.is_unique || self.only.is_some() || !self.keys.iter().all(is_column)
    }

    /// Its name. Without one, it gets the same as in Postgres.
    pub fn name(&self, table: &Table, is_taken: impl Fn(&Name) -> bool) -> Name {
        if let Some(name) = &self.name {
            return table.name.beside(name);
        }
        let names = self.keys.iter().map(|key| match key {
            IndexKey::Column(name) => name.clone(),
            IndexKey::Expression(e) => name_of_expression(e),
        });
        let columns = different_names(names).join("_");
        let is_taken = |name: &str| is_taken(&table.name.beside(name));
        let name = constraint_name(table.name.plain(), Some(&columns), "idx", is_taken);
        table.name.beside(&name)
    }

    /// Fails if the key at this place can't have this type.
    pub fn check_type(&self, place: usize, ty: Type) -> Result<(), SqlError> {
        let class = self.texts.iter().find(|(of, _)| *of == place);
        if let Some((_, class)) = class.filter(|_| ty != Type::Text) {
            let message = format!(
                "operator class \"{class}\" does not accept data type {}",
                ty.name()
            );
            return Err(SqlError::new(code::TYPE_MISMATCH, message));
        }
        super::create_table::check_key_type(ty)
    }

    /// The place in the table of the column that is the key at `place`.
    pub fn column(&self, table: &Table, place: usize, name: &str) -> Result<usize, SqlError> {
        let index = table.column(name).ok_or_else(|| {
            let message = format!("column \"{name}\" does not exist");
            SqlError::new(code::NO_COLUMN, message)
        })?;
        self.check_type(place, table.columns[index].ty)?;
        Ok(index)
    }

    /// The index and its name, if it doesn't [change the table](Self::changes_table).
    pub fn resolve(
        &self,
        table: &Table,
        is_taken: impl Fn(&Name) -> bool,
    ) -> Result<(Name, NewIndex), SqlError> {
        let columns = (0..).zip(&self.keys).map(|(place, key)| match key {
            IndexKey::Column(name) => self.column(table, place, name),
            IndexKey::Expression(_) => unreachable!("it changes the table"),
        });
        let index = NewIndex {
            table: table.name.clone(),
            columns: columns.collect::<Result<_, _>>()?,
            only: None,
            unique: None,
            is_filled: true,
        };
        Ok((self.name(table, is_taken), index))
    }
}

/// The names that the columns of an index have themselves.
pub(crate) fn key_names(table: &Table, columns: &[usize]) -> Vec<String> {
    different_names(columns.iter().map(|index| {
        let column = &table.columns[*index];
        match column.generated().filter(|_| column.is_dropped()) {
            None => column.name.clone(),
            Some(generated) => {
                let e = parse_expression(&generated.sql);
                e.map_or("expr".into(), |e| name_of_expression(&e))
            }
        }
    }))
}

/// Puts numbers behind names that are there already.
fn different_names(names: impl Iterator<Item = String>) -> Vec<String> {
    let mut different: Vec<String> = Vec::new();
    for name in names {
        let mut numbered = (1..).map(|n| format!("{name}{n}"));
        let is_there = |name: &String| different.contains(name);
        let name = match is_there(&name) {
            true => numbered.find(|name| !is_there(name)).expect("endless"),
            false => name,
        };
        different.push(name);
    }
    different
}

/// What the name of an index says about an expression.
fn name_of_expression(e: &Ast) -> String {
    match e {
        Ast::Nested(e) => name_of_expression(e),
        Ast::Function(function) => {
            let name = function.name.0.last().and_then(|part| part.as_ident());
            name.map_or("expr".into(), name_of)
        }
        Ast::Cast { expr, .. } => match without_parentheses(expr) {
            Ast::Identifier(name) => name_of(name),
            e => name_of_expression(e),
        },
        _ => "expr".into(),
    }
}
