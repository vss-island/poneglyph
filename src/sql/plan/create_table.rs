//! CREATE TABLE.

use std::collections::HashMap;
use std::sync::Arc;

use sqlparser::ast::{
    self, ColumnOption, DataType, Expr as Ast, GeneratedAs, Ident, SequenceOptions,
    Statement as Sql, TableConstraint,
};

use super::check::plan_checks;
use super::generated::{plan_generated, resolve_new_generated};
use super::index::MAX_INDEX_COLUMNS;
use super::like::Like;
use super::parse::{NAMED, parse, parse_expression};
use super::reference::plan_references;
use super::schema::with_schemas_of_types;
use super::{NewUnique, Plan, new_name_of, unsupported_clause};
use crate::numbers::TableNumber;
use crate::sql::about::About;
use crate::sql::bind::{Binder, Scope, name_of, stored_type};
use crate::sql::catalog::{Catalog, Column, Default, Limit, Numbered, Table, UniqueKind};
use crate::sql::enums::Types;
use crate::sql::error::{SqlError, code};
use crate::sql::expr::{Expr, Function};
use crate::sql::name::Name;
use crate::sql::sequence::{NewSequence, Options};
use crate::sql::system::{CatalogFunction, split_names};
use crate::sql::value::{Type, Value};

/// The most columns of a table, as in Postgres.
pub(super) const MAX_COLUMNS: usize = 1_600;

/// What happens to a temporary table when a transaction ends.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum OnCommit {
    /// `DELETE ROWS`
    Empty,
    Drop,
}

/// Options for how Postgres places the rows in its files. They change nothing here, so only their names and numbers are checked.
pub(super) fn check_storage_option(name: &str, value: &ast::Expr) -> Result<(), SqlError> {
    let name = name.to_lowercase();
    let text = value.to_string();
    let bad = |message: String| Err(SqlError::new(code::INVALID_PARAMETER, message));
    match &*name {
        "fillfactor" => match text.trim_matches('\'').parse::<i64>() {
            Ok(10..=100) => Ok(()),
            Ok(_) => bad(format!("value {text} out of bounds for option \"{name}\"")),
            Err(_) => bad(format!(
                "invalid value for integer option \"{name}\": {text}"
            )),
        },
        _ if name.starts_with("autovacuum_") || name.starts_with("toast.autovacuum_") => Ok(()),
        "toast_tuple_target" | "parallel_workers" | "deduplicate_items" => Ok(()),
        _ => bad(format!("unrecognized parameter \"{name}\"")),
    }
}

pub(super) fn plan_create_table(
    create: &ast::CreateTable,
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    let mut understood = match parse("CREATE TABLE t (a int)").map(|mut s| s.pop()) {
        Ok(Some(Sql::CreateTable(create))) => create,
        other => unreachable!("{other:?}"),
    };
    understood.name.clone_from(&create.name);
    understood.columns.clone_from(&create.columns);
    understood.constraints.clone_from(&create.constraints);
    understood.partition_by.clone_from(&create.partition_by);
    understood.if_not_exists = create.if_not_exists;
    if create.temporary {
        understood.temporary = true;
        // `GLOBAL` and `LOCAL` mean nothing in Postgres either.
        understood.global = create.global;
    }
    understood.on_commit.clone_from(&create.on_commit);
    if let ast::CreateTableOptions::With(options) = &create.table_options {
        for option in options {
            let ast::SqlOption::KeyValue { key, value } = option else {
                return Err(unsupported_clause(create));
            };
            check_storage_option(&key.to_string(), value)?;
        }
        understood.table_options.clone_from(&create.table_options);
    }
    if understood != *create {
        return Err(unsupported_clause(create));
    }
    let types = &catalog.types;
    let name = new_name_of(&create.name, create.temporary, catalog)?;
    if create.on_commit.is_some() && !name.is_temporary() {
        let message = "ON COMMIT can only be used on temporary tables";
        return Err(SqlError::new(code::BAD_TABLE, message));
    }
    let on_commit = match create.on_commit {
        Some(ast::OnCommit::DeleteRows) => Some(OnCommit::Empty),
        Some(ast::OnCommit::Drop) => Some(OnCommit::Drop),
        Some(ast::OnCommit::PreserveRows) | None => None,
    };
    let bad = |message: String| SqlError::new(code::BAD_TABLE, message);

    check_column_count(create.columns.len())?;
    let likes = create
        .columns
        .iter()
        .map(|def| Like::of(def, &name, catalog));
    let likes = likes.collect::<Result<Vec<_>, _>>()?;
    let mut columns: Vec<Column> = Vec::new();
    let mut keys: Vec<Vec<usize>> = Vec::new();
    let mut checks: Vec<(Option<&Ident>, &ast::CheckConstraint)> = Vec::new();
    let mut references = Vec::new();
    let mut uniques: Vec<NewUnique> = Vec::new();
    let mut sequences = Vec::new();
    let mut about = About::default();
    let check_new = |columns: &[Column], name: &str| {
        if columns.iter().any(|c| c.name == name) {
            let message = format!("column \"{name}\" specified more than once");
            return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
        }
        // Each LIKE can bring many, and the comparison above is with all of them.
        check_column_count(columns.len() + 1)
    };
    for (def, like) in create.columns.iter().zip(&likes) {
        if let Some(like) = like {
            let mut places = HashMap::new();
            for (index, column, numbers) in like.columns() {
                if !column.is_dropped() {
                    check_new(&columns, &column.name)?;
                }
                let place = columns.len();
                places.insert(index, place);
                sequences.extend(
                    numbers.map(|options| NewSequence::of_column(name.clone(), place, options)),
                );
                columns.push(column);
            }
            let new = |old: &[usize]| old.iter().map(|index| places[index]).collect::<Vec<_>>();
            keys.extend(like.key().map(new));
            uniques.extend(like.indexes().map(|index| NewUnique {
                columns: new(&index.columns),
                only: index.only.map(|only| places[&only]),
                ..index
            }));
            checks.extend(like.checks.iter().map(|(name, check)| (Some(name), check)));
            like.comment(&mut about, |index| places.get(&index).copied());
            continue;
        }
        check_new(&columns, &name_of(&def.name))?;
        let NewColumn {
            column,
            is_key,
            key_name: _,
            is_unique,
            checks: of_column,
            references: referring,
            numbers,
        } = plan_column(def, catalog)?;
        sequences.extend(
            numbers.map(|options| NewSequence::of_column(name.clone(), columns.len(), options)),
        );
        keys.extend(is_key.then(|| vec![columns.len()]));
        uniques.extend(is_unique.into_iter().map(|name| NewUnique {
            name,
            columns: vec![columns.len()],
            only: None,
            kind: Some(UniqueKind::Constraint),
        }));
        checks.extend(of_column);
        references.extend(referring);
        columns.push(column);
    }
    for constraint in &create.constraints {
        let of_key = match constraint {
            TableConstraint::PrimaryKey(key) => {
                check_key(key)?;
                &key.columns
            }
            TableConstraint::Unique(unique) => {
                check_unique(unique)?;
                &unique.columns
            }
            TableConstraint::Check(check) => {
                checks.push((check.name.as_ref(), check));
                continue;
            }
            TableConstraint::ForeignKey(key) => {
                references.push((key.name.as_ref(), key.columns.clone(), key));
                continue;
            }
            _ => return Err(unsupported_constraint(constraint)),
        };
        let what = match constraint {
            TableConstraint::Unique(_) => "unique",
            _ => "primary key",
        };
        let indexes = key_columns(constraint, of_key, &columns, what)?;
        match constraint {
            TableConstraint::Unique(unique) => uniques.push(NewUnique {
                name: unique.name.as_ref().map(name_of),
                columns: indexes,
                only: None,
                kind: Some(UniqueKind::Constraint),
            }),
            _ => keys.push(indexes),
        }
    }
    check_column_count(columns.len())?;
    let key = match keys.as_slice() {
        [key] => key.clone(),
        [] if create.partition_by.is_none() => {
            columns.push(Column::row_id());
            vec![columns.len() - 1]
        }
        [] => {
            return Err(bad(format!("table \"{name}\" needs a primary key"))
                .hint("For example: id uuid PRIMARY KEY DEFAULT uuidv7()"));
        }
        _ => {
            return Err(bad(format!(
                "multiple primary keys for table \"{name}\" are not allowed"
            )));
        }
    };
    // As in Postgres, a second constraint that says the same is left out, but the first gets its name if it has none.
    let mut different: Vec<NewUnique> = Vec::new();
    for unique in uniques {
        unique.check()?;
        if unique.kind != Some(UniqueKind::Constraint) {
            different.push(unique);
            continue;
        }
        let mut earlier = different.iter_mut();
        if let Some(earlier) =
            earlier.find(|earlier| earlier.kind == unique.kind && earlier.columns == unique.columns)
        {
            earlier.name = earlier.name.take().or(unique.name);
        } else if unique.columns != key {
            different.push(unique);
        }
    }
    let of_uniques = different.iter().flat_map(|unique| &unique.columns);
    for index in key.iter().chain(of_uniques) {
        check_key_type(columns[*index].ty)?;
    }
    for index in &key {
        columns[*index].not_null = true;
    }
    let placed_by = match &create.partition_by {
        Some(e) => plan_partition(e, &columns, &key)?,
        // So the rows with the same first column are together.
        None => vec![key[0]],
    };
    let table = Table {
        is_new: false,
        newer: None,
        shows_time: false,
        version: 0,
        number: TableNumber::new(0), // The number is known once the table has been made.
        name,
        columns,
        key,
        placed_by: Some(placed_by),
        checks: Vec::new(),
        references: Vec::new(),
        indexes: Vec::new(),
        sequences: Vec::new(),
        about: about.into(),
    };
    let mut table = Arc::new(table);
    resolve_new_generated(&mut table, types)?;
    if !checks.is_empty() {
        let checks = plan_checks(&table, &checks, types)?;
        Arc::make_mut(&mut table).checks = checks;
    }
    let mut others: Vec<String> = different.iter().filter_map(|u| u.name.clone()).collect();
    let is_check = |name: &&String| table.checks.iter().any(|check| check.name == **name);
    if let Some(name) = others.iter().find(is_check) {
        let table = &table.name;
        let message = format!("constraint \"{name}\" for relation \"{table}\" already exists");
        return Err(SqlError::new(code::DUPLICATE_OBJECT, message));
    }
    others.extend(table.key_name().map(|key| key.plain().into()));
    let references = plan_references(&table, &others, &references, catalog)?;
    Ok(Plan::CreateTable {
        table,
        sequences,
        references,
        uniques: different,
        if_not_exists: create.if_not_exists,
        on_commit,
    })
}

/// Refuses JSON and arrays in a key or an index.
pub(super) fn check_key_type(ty: Type) -> Result<(), SqlError> {
    match ty {
        Type::Json => {
            let message =
                "data type json has no default operator class for access method \"btree\"";
            Err(SqlError::new("42704", message))
        }
        Type::Jsonb => Err(SqlError::unsupported("a key or an index with a jsonb")
            .hint("Put what you look for in a column of its own.")),
        Type::Array(_) => Err(SqlError::unsupported("a key or an index with an array")
            .hint("Put the items in the rows of another table.")),
        _ => Ok(()),
    }
}

/// The columns of a primary key or a `UNIQUE` constraint, which is `what`.
fn key_columns(
    constraint: &TableConstraint,
    named: &[ast::IndexColumn],
    columns: &[Column],
    what: &str,
) -> Result<Vec<usize>, SqlError> {
    let mut indexes = Vec::new();
    for column in named {
        let Ast::Identifier(name) = &column.column.expr else {
            return Err(unsupported_constraint(constraint));
        };
        let plain = column.operator_class.is_none()
            && column.column.options == ast::OrderByOptions::default()
            && column.column.with_fill.is_none();
        if !plain {
            return Err(unsupported_constraint(constraint));
        }
        let name = name_of(name);
        let is_it = |c: &Column| !c.is_dropped() && c.name == name;
        let index = columns.iter().position(is_it).ok_or_else(|| {
            let message = format!("column \"{name}\" named in key does not exist");
            SqlError::new(code::NO_COLUMN, message)
        })?;
        if indexes.contains(&index) {
            let message = format!("column \"{name}\" appears twice in {what} constraint");
            return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
        }
        indexes.push(index);
    }
    Ok(indexes)
}

/// A `UNIQUE` constraint for a table that is there.
pub(super) fn plan_unique(
    constraint: &TableConstraint,
    unique: &ast::UniqueConstraint,
    table: &Table,
) -> Result<NewUnique, SqlError> {
    check_unique(unique)?;
    Ok(NewUnique {
        name: unique.name.as_ref().map(name_of),
        columns: key_columns(constraint, &unique.columns, &table.columns, "unique")?,
        only: None,
        kind: Some(UniqueKind::Constraint),
    })
}

/// A primary key for a table that is there.
pub(super) fn plan_key(
    constraint: &TableConstraint,
    key: &ast::PrimaryKeyConstraint,
    table: &Table,
) -> Result<NewUnique, SqlError> {
    check_key(key)?;
    Ok(NewUnique {
        name: key.name.as_ref().map(name_of),
        columns: key_columns(constraint, &key.columns, &table.columns, "primary key")?,
        only: None,
        kind: Some(UniqueKind::PrimaryKey),
    })
}

impl NewUnique {
    pub(super) fn check(&self) -> Result<(), SqlError> {
        self.name.as_deref().map_or(Ok(()), check_name)?;
        if self.columns.len() > MAX_INDEX_COLUMNS {
            let message = format!("cannot have more than {MAX_INDEX_COLUMNS} keys in an index");
            return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
        }
        Ok(())
    }
}

/// The name of a constraint and what it is.
pub(super) type Named<'a, T> = (Option<&'a Ident>, &'a T);

/// The name of a foreign key, its columns, and the rest.
pub(super) type NamedKey<'a> = (Option<&'a Ident>, Vec<Ident>, &'a ast::ForeignKeyConstraint);

/// A column with its constraints.
pub(super) struct NewColumn<'a> {
    pub column: Column,
    /// Whether it is the whole primary key.
    pub is_key: bool,
    /// The name that it has as a constraint.
    pub key_name: Option<String>,
    /// The names of its `UNIQUE` constraints, if they have some.
    pub is_unique: Vec<Option<String>>,
    pub checks: Vec<Named<'a, ast::CheckConstraint>>,
    pub references: Vec<NamedKey<'a>>,
    /// If it gets numbers from a sequence, how that counts.
    pub numbers: Option<Options>,
}

pub(super) fn plan_column<'a>(
    def: &'a ast::ColumnDef,
    catalog: &Catalog,
) -> Result<NewColumn<'a>, SqlError> {
    let name = name_of(&def.name);
    check_name(&name)?;
    let serial = serial_type(&def.data_type);
    let (ty, limit) = match serial {
        Some(ty) => (ty, Limit::None),
        None => stored_type(&def.data_type, &catalog.types)?,
    };
    let mut new = NewColumn {
        column: Column {
            name,
            ty,
            limit,
            not_null: serial.is_some(),
            may_have_nulls: false,
            default: serial.map(|_| Default::Number(Numbered::Serial)),
            missing: None,
        },
        is_key: false,
        key_name: None,
        is_unique: Vec::new(),
        checks: Vec::new(),
        references: Vec::new(),
        numbers: serial.map(|_| Options::default()),
    };
    let has = |wanted: fn(&ColumnOption) -> bool| {
        def.options.iter().filter(|o| wanted(&o.option)).count()
    };
    let nulls = has(|o| matches!(o, ColumnOption::Null));
    let not_nulls = has(|o| {
        use ColumnOption::{Generated, NotNull, PrimaryKey};
        matches!(o, NotNull | PrimaryKey(_))
            || matches!(o, Generated { generated_as, .. } if *generated_as != GeneratedAs::ExpStored)
    });
    let name = &new.column.name;
    if nulls > 0 && (not_nulls > 0 || serial.is_some()) {
        let message = format!("conflicting NULL/NOT NULL for column \"{name}\"");
        return Err(SqlError::new(code::SYNTAX, message));
    }
    let is_worked_out = |o: &ColumnOption| matches!(o, ColumnOption::Generated { generated_as, .. } if *generated_as == GeneratedAs::ExpStored);
    let worked_out = has(is_worked_out);
    let identities = has(|o| matches!(o, ColumnOption::Generated { .. })) - worked_out;
    if identities > 1 {
        let message = format!("multiple identity specifications for column \"{name}\"");
        return Err(SqlError::new(code::SYNTAX, message));
    }
    let defaults = has(|o| matches!(o, ColumnOption::Default(_))) + usize::from(serial.is_some());
    if identities > 0 && defaults > 0 {
        let message = format!("both default and identity specified for column \"{name}\"");
        return Err(SqlError::new(code::SYNTAX, message));
    }
    let generated = match worked_out {
        0 => None,
        1 if defaults > 0 => Some(format!(
            "both default and generation expression specified for column \"{name}\""
        )),
        1 if identities > 0 => Some(format!(
            "both identity and generation expression specified for column \"{name}\""
        )),
        1 => None,
        _ => Some(format!(
            "multiple generation clauses specified for column \"{name}\""
        )),
    };
    if let Some(message) = generated {
        return Err(SqlError::new(code::SYNTAX, message));
    }
    if defaults > 1 {
        let message = format!("multiple default values for column \"{name}\"");
        return Err(SqlError::new(code::SYNTAX, message));
    }
    if has(|o| matches!(o, ColumnOption::PrimaryKey(_))) > 1 {
        let message = "multiple primary keys for a table are not allowed";
        return Err(SqlError::new(code::BAD_TABLE, message));
    }
    for option in &def.options {
        match &option.option {
            ColumnOption::Null => {}
            ColumnOption::NotNull => new.column.not_null = true,
            ColumnOption::Default(e) => new.column.default = plan_default(e, &new.column, catalog)?,
            ColumnOption::PrimaryKey(key) => {
                check_key(key)?;
                new.is_key = true;
                let name = option.name.as_ref().or(key.name.as_ref());
                new.key_name = name.map(name_of);
            }
            ColumnOption::Check(check) => {
                let name = option.name.as_ref().or(check.name.as_ref());
                new.checks.push((name, check));
            }
            ColumnOption::ForeignKey(key) => {
                let name = option.name.as_ref().or(key.name.as_ref());
                new.references.push((name, vec![def.name.clone()], key));
            }
            ColumnOption::Unique(unique) => {
                check_unique(unique)?;
                let name = option.name.as_ref().or(unique.name.as_ref());
                new.is_unique.push(name.map(name_of));
            }
            ColumnOption::Generated {
                generated_as: generated_as @ (GeneratedAs::Always | GeneratedAs::ByDefault),
                sequence_options,
                generation_expr: None,
                generation_expr_mode: None,
                generated_keyword: true,
            } => {
                let options = sequence_options.as_deref().unwrap_or_default();
                if sequence_name(options).is_some() {
                    return Err(SqlError::unsupported("SEQUENCE NAME for a new column"));
                }
                new.numbers = Some(plan_numbers(options, new.column.ty, None)?);
                new.column.default = Some(Default::Number(numbered(generated_as)));
                new.column.not_null = true;
            }
            ColumnOption::Generated {
                generated_as: GeneratedAs::ExpStored,
                sequence_options: None,
                generation_expr: Some(e),
                generation_expr_mode: Some(ast::GeneratedExpressionMode::Stored),
                generated_keyword: true,
            } => new.column.default = Some(plan_generated(e, &catalog.types)),
            option => return Err(unsupported_constraint(option)),
        }
    }
    Ok(new)
}

pub(super) fn numbered(how: &GeneratedAs) -> Numbered {
    match how {
        GeneratedAs::Always => Numbered::Always,
        _ => Numbered::ByDefault,
    }
}

/// The type of the numbers of a `serial` column.
fn serial_type(ty: &DataType) -> Option<Type> {
    let DataType::Custom(name, modifiers) = ty else {
        return None;
    };
    let [ast::ObjectNamePart::Identifier(name)] = &name.0[..] else {
        return None;
    };
    if !modifiers.is_empty() {
        return None;
    }
    match &*name_of(name) {
        "smallserial" | "serial2" => Some(Type::Int2),
        "serial" | "serial4" => Some(Type::Int4),
        "bigserial" | "serial8" => Some(Type::Int8),
        _ => None,
    }
}

/// How the sequence of an identity column counts.
///
/// `old` is how it did before.
pub(super) fn plan_numbers(
    options: &[SequenceOptions],
    ty: Type,
    old: Option<Options>,
) -> Result<Options, SqlError> {
    let invalid = |message: String| SqlError::new(code::INVALID_PARAMETER, message);
    if !matches!(ty, Type::Int2 | Type::Int4 | Type::Int8) {
        let message = "identity column type must be smallint, integer, or bigint";
        return Err(invalid(message.into()));
    }
    let number = |e: &Ast| {
        let mut params = Vec::new();
        let mut around = Vec::new();
        let mut binder = Binder::new(&mut params, &mut around, Scope::default(), None);
        let bound = binder.bind(e)?;
        match binder.convert(bound, Type::Int8, false)?.constant() {
            Some(Ok(Value::Int(n))) => Ok(n),
            Some(Err(e)) => Err(e),
            _ => Err(SqlError::new(
                code::SYNTAX,
                format!("{e} in the options of a sequence is no number"),
            )),
        }
    };
    let mut start = None;
    let mut new = old.unwrap_or_default();
    let mut seen = Vec::new();
    for option in options {
        let kind = std::mem::discriminant(option);
        if seen.contains(&kind) {
            return Err(SqlError::new(
                code::SYNTAX,
                "conflicting or redundant options",
            ));
        }
        seen.push(kind);
        match option {
            SequenceOptions::IncrementBy(e, _) => new.increment = number(e)?,
            SequenceOptions::MinValue(e) => new.min = e.as_ref().map(number).transpose()?,
            SequenceOptions::MaxValue(e) => new.max = e.as_ref().map(number).transpose()?,
            SequenceOptions::StartWith(e, _) => start = Some(number(e)?),
            // The parser notes whether there is a NO.
            SequenceOptions::Cycle(is_not) => new.cycles = !is_not,
            // Every node keeps some numbers ready anyway.
            SequenceOptions::Cache(e) => {
                let size = match named_cache(e) {
                    Some((size, _)) => number(&size)?,
                    None => number(e)?,
                };
                if size < 1 {
                    return Err(invalid(format!("CACHE ({size}) must be greater than zero")));
                }
            }
            SequenceOptions::DataType(_) | SequenceOptions::OwnedBy(_) => {
                return Err(SqlError::unsupported(format!(
                    "{} of an identity column",
                    option.to_string().trim()
                )));
            }
        }
    }
    if new.increment == 0 {
        return Err(invalid("INCREMENT must not be zero".into()));
    }
    // If it now counts the other way, it still ends where it did, unless the statement says something else.
    if let Some(old) = old.filter(|old| (old.increment > 0) != (new.increment > 0)) {
        let (min, max) = old.bounds(ty);
        let is_given = |is_it: fn(&SequenceOptions) -> bool| options.iter().any(is_it);
        if !is_given(|option| matches!(option, SequenceOptions::MinValue(_))) {
            new.min = Some(min);
        }
        if !is_given(|option| matches!(option, SequenceOptions::MaxValue(_))) {
            new.max = Some(max);
        }
    }
    let of_type = |increment| {
        let options = Options {
            increment,
            ..Options::default()
        };
        options.bounds(ty)
    };
    let (lowest, highest) = (of_type(-1).0, of_type(1).1);
    let (min, max) = new.bounds(ty);
    for (what, n) in [("MAXVALUE", max), ("MINVALUE", min)] {
        if !(lowest..=highest).contains(&n) {
            let message = format!("{what} ({n}) is out of range for sequence data type {ty}");
            return Err(invalid(message));
        }
    }
    if min >= max {
        let message = format!("MINVALUE ({min}) must be less than MAXVALUE ({max})");
        return Err(invalid(message));
    }
    let first = if new.increment > 0 { min } else { max };
    new.start = start.or(old.map(|old| old.start)).unwrap_or(first);
    if new.start < min {
        let message = format!(
            "START value ({}) cannot be less than MINVALUE ({min})",
            new.start
        );
        return Err(invalid(message));
    }
    if new.start > max {
        let message = format!(
            "START value ({}) cannot be greater than MAXVALUE ({max})",
            new.start
        );
        return Err(invalid(message));
    }
    Ok(new)
}

/// The number after `CACHE` and the name of the sequence, if it has one. See [`NAMED`].
fn named_cache(e: &Ast) -> Option<(Ast, String)> {
    let Ast::Value(value) = e else {
        return None;
    };
    let ast::Value::Number(text, _) = &value.value else {
        return None;
    };
    let (size, name) = text.split_once(NAMED)?;
    let size = ast::Value::Number(size.into(), false);
    Some((Ast::value(size), name.into()))
}

/// The name that `SEQUENCE NAME` gives to the sequence of an identity column.
pub(super) fn sequence_name(options: &[SequenceOptions]) -> Option<String> {
    options.iter().find_map(|option| match option {
        SequenceOptions::Cache(e) => named_cache(e).map(|(_, name)| name),
        _ => None,
    })
}

/// The columns of `PARTITION BY HASH (…)`.
fn plan_partition(e: &Ast, columns: &[Column], key: &[usize]) -> Result<Vec<usize>, SqlError> {
    let other = || {
        SqlError::unsupported(format!("PARTITION BY {e}"))
            .hint("Use PARTITION BY HASH with columns of the primary key.")
    };
    let Ast::Function(f) = e else {
        return Err(other());
    };
    let ast::FunctionArguments::List(list) = &f.args else {
        return Err(other());
    };
    if !f.name.to_string().eq_ignore_ascii_case("hash") || list.args.is_empty() {
        return Err(other());
    }
    let mut found = Vec::new();
    for arg in &list.args {
        let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(Ast::Identifier(name))) = arg
        else {
            return Err(other());
        };
        let name = name_of(name);
        let index = columns.iter().position(|c| c.name == name).ok_or_else(|| {
            let message = format!("column \"{name}\" named in partition key does not exist");
            SqlError::new(code::NO_COLUMN, message)
        })?;
        if !key.contains(&index) {
            let message = "the primary key must include all columns of PARTITION BY";
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        if !found.contains(&index) {
            found.push(index);
        }
    }
    let mut plain = f.clone();
    plain.args = ast::FunctionArguments::List(ast::FunctionArgumentList {
        duplicate_treatment: None,
        args: list.args.clone(),
        clauses: Vec::new(),
    });
    (plain.over, plain.filter, plain.null_treatment) = (None, None, None);
    plain.within_group.clear();
    if plain != *f {
        return Err(other());
    }
    Ok(found)
}

pub(super) fn check_column_count(count: usize) -> Result<(), SqlError> {
    if count > MAX_COLUMNS {
        let message = format!("a table can have at most {MAX_COLUMNS} columns");
        return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
    }
    Ok(())
}

pub(super) fn check_name(name: &str) -> Result<(), SqlError> {
    if name.is_empty() || name.len() > 63 || name.contains('\0') {
        let message = format!("the name \"{name}\" must have 1 to 63 bytes");
        return Err(SqlError::new("42622", message));
    }
    Ok(())
}

fn check_unique(unique: &ast::UniqueConstraint) -> Result<(), SqlError> {
    let is_plain = unique.index_name.is_none()
        && unique.index_type_display == ast::KeyOrIndexDisplay::None
        && unique.index_type.is_none()
        && unique.include.is_empty()
        && unique.index_options.is_empty()
        && unique.characteristics.is_none()
        && unique.nulls_distinct != ast::NullsDistinctOption::NotDistinct;
    if is_plain {
        Ok(())
    } else {
        Err(unsupported_constraint(unique))
    }
}

fn check_key(key: &ast::PrimaryKeyConstraint) -> Result<(), SqlError> {
    let plain = key.index_name.is_none()
        && key.index_type.is_none()
        && key.include.is_empty()
        && key.index_options.is_empty()
        && key.characteristics.is_none();
    if plain {
        Ok(())
    } else {
        Err(unsupported_constraint(key))
    }
}

pub(super) fn unsupported_constraint(constraint: &impl std::fmt::Display) -> SqlError {
    SqlError::unsupported(format!("the constraint {constraint}"))
        .hint("The constraints are PRIMARY KEY, UNIQUE, NOT NULL, CHECK, REFERENCES and DEFAULT.")
}

pub(super) fn plan_default(
    e: &Ast,
    column: &Column,
    catalog: &Catalog,
) -> Result<Option<Default>, SqlError> {
    default_of(e, column, &catalog.types, Some(catalog))
}

/// Only a new one can name a sequence, which is in the catalog.
fn default_of(
    e: &Ast,
    column: &Column,
    types: &Types,
    catalog: Option<&Catalog>,
) -> Result<Option<Default>, SqlError> {
    let mut params = Vec::new();
    let mut around = Vec::new();
    let mut binder = Binder::new(&mut params, &mut around, Scope::default(), None);
    binder.types = types;
    let bound = binder.bind(e).map_err(|error| match &*error.code {
        code::NO_COLUMN => SqlError::unsupported("a column in a DEFAULT"),
        _ => error,
    })?;
    if let Some(catalog) = catalog
        && let Some(name) = numbered_by(&bound.expr, catalog)
    {
        // This is only about the type.
        binder.convert(bound, column.ty, true)?;
        return Ok(Some(Default::Sequence(name?, None)));
    }
    let expr = binder.convert(bound, column.ty, true)?;
    Ok(Some(match expr {
        Expr::Call(Function::Now, _) => Default::Now,
        // For a date, this is the day of that time.
        Expr::Cast(e, _, to)
            if (to.is_moment() || to == Type::Time)
                && matches!(*e, Expr::Call(Function::Now, _)) =>
        {
            Default::Now
        }
        Expr::Call(Function::UuidV7, _) => Default::UuidV7,
        Expr::Call(Function::UuidV4, _) => Default::UuidV4,
        expr => match expr.constant() {
            Some(value) => match column.check(value?)? {
                // It is another one once the type has more labels.
                _ if binder.lists_labels => {
                    computed_default(&with_schemas_of_types(e, types), expr, column)?
                }
                Value::Null => return Ok(None),
                value => Default::Constant(value),
            },
            None => {
                use CatalogFunction::{
                    CurrentSchema, CurrentUser, SessionUser, SetSetting, Setting,
                };
                let looks_up = |e: &Expr| matches!(e, Expr::Catalog(f, ..) if !matches!(f, CurrentSchema | CurrentUser | SessionUser | Setting | SetSetting));
                if expr.has(looks_up)
                    || !around.is_empty()
                    || expr.has(|e| matches!(e, Expr::Param(_)))
                {
                    return Err(SqlError::unsupported(format!("the default {e}")));
                }
                computed_default(&with_schemas_of_types(e, types), expr, column)?
            }
        },
    }))
}

fn computed_default(e: &Ast, expr: Expr, column: &Column) -> Result<Default, SqlError> {
    // What is stored knows only the column's own type.
    let own = Types::of([column]);
    let mut params = Vec::new();
    let mut around = Vec::new();
    let mut binder = Binder::new(&mut params, &mut around, Scope::default(), None);
    binder.types = &own;
    let needs_others = |error: SqlError| match &*error.code {
        code::NO_SETTING => SqlError::unsupported(format!("the default {e}"))
            .hint("It can only name the type of its column."),
        _ => error,
    };
    binder.bind(e).map_err(needs_others)?;
    Ok(Default::Computed(e.to_string(), expr))
}

/// The name of the sequence, if this is only `nextval('name')`.
fn numbered_by(e: &Expr, catalog: &Catalog) -> Option<Result<Name, SqlError>> {
    let Expr::Catalog(CatalogFunction::NextNumber, args, _) = e else {
        return None;
    };
    let mut arg = args.first()?;
    while let Expr::Catalog(_, args, _) | Expr::Call(_, args) = arg {
        arg = args.first()?;
    }
    let Expr::Const(Value::Text(name)) = arg else {
        return None;
    };
    let parts = split_names(name)?;
    Some(match &parts[..] {
        [name] => Ok(catalog.resolve(None, name)),
        [schema, name] => Ok(catalog.resolve(Some(schema), name)),
        _ => Err(SqlError::unsupported(format!("the name {name}"))),
    })
}

/// Reads a [`Default::Computed`] that is stored.
pub(crate) fn stored_default(sql: &str, column: &Column) -> Result<Option<Default>, SqlError> {
    default_of(&parse_expression(sql)?, column, &Types::of([column]), None)
}
