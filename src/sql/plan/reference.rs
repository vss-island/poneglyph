//! `REFERENCES` and `FOREIGN KEY`.

use sqlparser::ast::{self, ReferentialAction};

use super::check::constraint_name;
use super::create_table::{NamedKey, check_name, unsupported_constraint};
use crate::sql::bind::{name_of, split_name};
use crate::sql::catalog::{Action, Catalog, Deferral, Reference, Table};
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;
use crate::sql::value::Type;

/// A foreign key of a new table. Whether it fits the other table is only known when the statement runs,
/// because that one can be new as well.
#[derive(Clone, Debug)]
pub(crate) struct NewReference {
    name: String,
    /// The columns of the new table.
    columns: Vec<usize>,
    /// The name of the other table.
    pub table: Name,
    /// The columns there. If there are none, they are those of the primary key.
    referred: Vec<String>,
    deferral: Deferral,
    on_delete: Action,
    on_update: Action,
}

fn action(action: Option<ReferentialAction>) -> Action {
    match action {
        None | Some(ReferentialAction::NoAction) => Action::Nothing,
        Some(ReferentialAction::Restrict) => Action::Restrict,
        Some(ReferentialAction::Cascade) => Action::Cascade,
        Some(ReferentialAction::SetNull) => Action::SetNull,
        Some(ReferentialAction::SetDefault) => Action::SetDefault,
    }
}

/// `None` if it is something else than `DEFERRABLE` and the like.
fn deferral(
    characteristics: Option<ast::ConstraintCharacteristics>,
) -> Result<Option<Deferral>, SqlError> {
    let Some(ast::ConstraintCharacteristics {
        deferrable,
        initially,
        enforced: None | Some(true),
    }) = characteristics
    else {
        return Ok(characteristics.is_none().then_some(Deferral::Never));
    };
    let is_deferred = matches!(initially, Some(ast::DeferrableInitial::Deferred));
    Ok(Some(match deferrable {
        Some(false) if is_deferred => {
            let message = "constraint declared INITIALLY DEFERRED must be DEFERRABLE";
            return Err(SqlError::new(code::SYNTAX, message));
        }
        _ if is_deferred => Deferral::Initially,
        Some(true) => Deferral::Possible,
        _ => Deferral::Never,
    }))
}

/// Resolves new foreign keys of a table as far as possible, and gives names to those without one. The constraints that the
/// table doesn't have yet have the names `others`.
pub(super) fn plan_references(
    table: &Table,
    others: &[String],
    constraints: &[NamedKey<'_>],
    catalog: &Catalog,
) -> Result<Vec<NewReference>, SqlError> {
    let mut references: Vec<NewReference> = Vec::new();
    for (name, columns, constraint) in constraints {
        let on_delete = action(constraint.on_delete);
        let on_update = action(constraint.on_update);
        let is_simple = constraint.index_name.is_none()
            && matches!(
                constraint.match_kind,
                None | Some(ast::ConstraintReferenceMatchKind::Simple)
            );
        let (schema, other) = split_name(&constraint.foreign_table)?;
        let deferral = deferral(constraint.characteristics)?
            .filter(|_| is_simple)
            .ok_or_else(|| unsupported_constraint(*constraint))?;
        let indexes = columns.iter().map(|column| {
            let column = name_of(column);
            table.column(&column).ok_or_else(|| {
                let message = format!(
                    "column \"{column}\" referenced in foreign key constraint does not exist"
                );
                SqlError::new(code::NO_COLUMN, message)
            })
        });
        let columns = indexes.collect::<Result<Vec<_>, _>>()?;
        if columns
            .iter()
            .any(|i| table.columns[*i].generated().is_some())
        {
            let bad = |action: &Action| matches!(action, Action::SetNull | Action::SetDefault);
            let what = match (
                bad(&on_delete),
                bad(&on_update) || on_update == Action::Cascade,
            ) {
                (_, true) => Some("UPDATE"),
                (true, _) => Some("DELETE"),
                _ => None,
            };
            if let Some(what) = what {
                let message = format!(
                    "invalid ON {what} action for foreign key constraint containing generated column"
                );
                return Err(SqlError::new(code::SYNTAX, message));
            }
        }
        let other = catalog.resolve_beside(schema.as_deref(), &other, &table.name);
        if table.name.is_temporary() != other.is_temporary() {
            let kind = match table.name.is_temporary() {
                true => "temporary",
                false => "permanent",
            };
            let message = format!("constraints on {kind} tables may reference only {kind} tables");
            return Err(SqlError::new(code::BAD_TABLE, message));
        }
        let is_taken = |name: &str| {
            table.checks.iter().any(|check| check.name == name)
                || table.references.iter().any(|r| r.name == name)
                || references.iter().any(|r| r.name == name)
                || others.iter().any(|other| other == name)
        };
        let name = match name {
            Some(name) => {
                let name = name_of(name);
                check_name(&name)?;
                if is_taken(&name) {
                    let message = format!(
                        "constraint \"{name}\" for relation \"{}\" already exists",
                        table.name
                    );
                    return Err(SqlError::new(code::DUPLICATE_OBJECT, message));
                }
                name
            }
            None => {
                let names: Vec<_> = columns.iter().map(|i| &*table.columns[*i].name).collect();
                constraint_name(table.name.plain(), Some(&names.join("_")), "fkey", is_taken)
            }
        };
        references.push(NewReference {
            name,
            columns,
            table: other,
            referred: constraint.referred_columns.iter().map(name_of).collect(),
            deferral,
            on_delete,
            on_update,
        });
    }
    Ok(references)
}

impl NewReference {
    /// The table that it refers to, with the columns there that it names.
    pub fn referred(&self) -> (&Name, &[String]) {
        (&self.table, &self.referred)
    }

    /// `table` is the new table, and `other` the one that this refers to. `new_uniques` are the columns of `UNIQUE`
    /// constraints that `other` will have, too.
    pub fn resolve(
        &self,
        table: &Table,
        other: &Table,
        new_uniques: &[Vec<usize>],
    ) -> Result<Reference, SqlError> {
        let bad = |message: String| SqlError::new(code::BAD_FOREIGN_KEY, message);
        let mut referred = Vec::new();
        for column in &self.referred {
            referred.push(other.column(column).ok_or_else(|| {
                let message = format!(
                    "column \"{column}\" referenced in foreign key constraint does not exist"
                );
                SqlError::new(code::NO_COLUMN, message)
            })?);
        }
        if self.referred.is_empty() {
            let Some(key) = other.visible_key() else {
                let message = format!(
                    "there is no primary key for referenced table \"{}\"",
                    other.name
                );
                return Err(SqlError::new(code::NO_SETTING, message));
            };
            referred.extend(key);
        }
        if referred.len() != self.columns.len() {
            let message =
                "number of referencing and referenced columns for foreign key disagree".into();
            return Err(bad(message));
        }
        if (1..referred.len()).any(|i| referred[..i].contains(&referred[i])) {
            let message = "foreign key referenced-columns list must not contain duplicates";
            return Err(bad(message.into()));
        }
        // An index can have a column twice.
        let fits = |columns: &[usize]| {
            columns.len() == referred.len() && referred.iter().all(|i| columns.contains(i))
        };
        let to = match fits(&other.key) {
            true => None,
            false => {
                let filled = other
                    .uniques()
                    .filter(|(index, unique)| unique.is_filled && index.only.is_none());
                let mut uniques = filled.map(|(index, _)| &index.columns).chain(new_uniques);
                let found = uniques.find(|columns| fits(columns)).ok_or_else(|| {
                    let message = format!(
                        "there is no unique constraint matching given keys for referenced table \"{}\"",
                        other.name
                    );
                    bad(message)
                });
                Some(found?.clone())
            }
        };
        let key = to.as_ref().unwrap_or(&other.key);
        let columns = key.iter().map(|of_key| {
            let position = referred.iter().position(|index| index == of_key);
            self.columns[position.expect("they are the same columns")]
        });
        let columns: Vec<_> = columns.collect();
        for (index, of_key) in columns.iter().zip(key) {
            let (column, of_key) = (&table.columns[*index], &other.columns[*of_key]);
            let is_whole = |ty| matches!(ty, Type::Int2 | Type::Int4 | Type::Int8);
            if column.ty != of_key.ty && !(is_whole(column.ty) && is_whole(of_key.ty)) {
                let message = format!(
                    "foreign key constraint \"{}\" cannot be implemented, because \"{}\" is {} and \"{}\" is {}",
                    self.name,
                    column.name,
                    column.ty.name(),
                    of_key.name,
                    of_key.ty.name()
                );
                return Err(SqlError::new(code::TYPE_MISMATCH, message));
            }
        }
        Ok(Reference {
            name: self.name.clone(),
            columns,
            table: other.name.clone(),
            to,
            is_valid: true,
            deferral: self.deferral,
            on_delete: self.on_delete,
            on_update: self.on_update,
        })
    }
}
