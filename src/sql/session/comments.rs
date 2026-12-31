//! Running `COMMENT ON`.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::schemas::own_schema;
use super::{Open, article};
use crate::sql::Database;
use crate::sql::about::{About, Part};
use crate::sql::catalog::{Catalog, Column, Pending, Table};
use crate::sql::enums::{self, Made, no_type};
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;
use crate::sql::plan::{CommentPlan, Commented};
use crate::sql::rights::not_owner;
use crate::sql::sequence::{NewSequence, Sequence};
use crate::sql::view::View;

impl Open {
    /// Returns `false` if nothing changes.
    pub(super) fn comment(&mut self, db: &Database, plan: &CommentPlan) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let text = &plan.text;
        let (number, new) = match &plan.on {
            Commented::Schema(name) => {
                let access = own_schema(&catalog, name)?;
                self.actor().check_owner(access, "schema", name)?;
                let comment = |about: &mut About| about.whole.clone_from(text);
                return self.change_schema(db, &catalog, name, comment);
            }
            Commented::Table(name) => {
                let Some(table) = catalog.table(name) else {
                    return Err(not_found(&catalog, name, "table"));
                };
                of_table(table, |comments| comments.whole.clone_from(text))
            }
            Commented::View(name) => {
                let Some(view) = catalog.view(name) else {
                    return Err(not_found(&catalog, name, "view"));
                };
                of_view(view, |comments| comments.whole.clone_from(text))?
            }
            Commented::Sequence(name) => {
                let Some(sequence) = catalog.sequence_named(name) else {
                    return Err(not_found(&catalog, name, "sequence"));
                };
                of_sequence(sequence, |comments| comments.whole.clone_from(text))
            }
            Commented::Type(name) => {
                let made = catalog.types.get(name).ok_or_else(|| no_type(name))?;
                of_type(made, |comments| comments.whole.clone_from(text))
            }
            Commented::Index(name) => {
                let of_key = |table: &&Arc<Table>| {
                    !table.has_hidden_key() && table.key_name().as_ref() == Some(name)
                };
                let table = match catalog.index(name) {
                    Some((table, _)) => Some(table),
                    None if catalog.has(name) => None,
                    None => catalog.all_tables().find(of_key),
                };
                let Some(table) = table else {
                    return Err(not_found(&catalog, name, "index"));
                };
                let key = (Part::Index, name.plain().into());
                of_table(table, |comments| put(&mut comments.parts, key, text))
            }
            Commented::Constraint { table: of, name } => {
                let Some(table) = catalog.table(of) else {
                    return Err(not_found(&catalog, of, "table"));
                };
                if !has_constraint(table, name) {
                    let message =
                        format!("constraint \"{name}\" for table \"{of}\" does not exist");
                    return Err(SqlError::new(code::NO_SETTING, message));
                }
                let key = (Part::Constraint, name.clone());
                of_table(table, |comments| put(&mut comments.parts, key, text))
            }
            Commented::Column { table: of, name } => {
                let position = |columns: &[Column]| {
                    let position = columns.iter().position(|column| column.name == *name);
                    position.ok_or_else(|| {
                        let message =
                            format!("column \"{name}\" of relation \"{of}\" does not exist");
                        SqlError::new(code::NO_COLUMN, message)
                    })
                };
                if let Some(table) = catalog.table(of) {
                    let index = position(&table.columns)?;
                    of_table(table, |comments| put(&mut comments.columns, index, text))
                } else if let Some(view) = catalog.view(of) {
                    let index = position(&view.new.columns)?;
                    of_view(view, |comments| put(&mut comments.columns, index, text))?
                } else if catalog.has(of) {
                    let message = format!("cannot set comment on relation \"{of}\"");
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                } else {
                    return Err(catalog.no_table(of));
                }
            }
        };
        self.check_may_comment(&catalog, &plan.on)?;
        let change = Pending {
            redefined: [(number, new)].into(),
            ..Pending::default()
        };
        self.change_tables(db, &catalog, change)
    }
}

impl Open {
    fn check_may_comment(&self, catalog: &Catalog, on: &Commented) -> Result<(), SqlError> {
        match on {
            Commented::Schema(_) => Ok(()),
            Commented::Type(name) => {
                let access = &catalog
                    .types
                    .get(name)
                    .ok_or_else(|| no_type(name))?
                    .about
                    .access;
                self.actor().check_owner(access, "type", name)
            }
            Commented::Column { table: name, .. } => {
                let owns = self.check_owns(catalog, name);
                owns.map_err(|_| not_owner("relation", name))
            }
            Commented::Table(name)
            | Commented::View(name)
            | Commented::Sequence(name)
            | Commented::Index(name)
            | Commented::Constraint { table: name, .. } => self.check_owns(catalog, name),
        }
    }
}

pub(super) use crate::sql::schema::Entry;

pub(super) fn of_table(table: &Arc<Table>, change: impl FnOnce(&mut About)) -> Entry {
    let mut new = Table::clone(table);
    change(Arc::make_mut(&mut new.about));
    (new.number, ((&new.name).into(), new.encode()))
}

pub(super) fn of_sequence(sequence: &Sequence, change: impl FnOnce(&mut About)) -> Entry {
    let mut new = NewSequence::of(sequence);
    change(Arc::make_mut(&mut new.about));
    let name = (&sequence.name).into();
    (sequence.number, (name, new.encode()))
}

pub(super) fn of_type(made: &Made, change: impl FnOnce(&mut About)) -> Entry {
    let mut about = About::clone(&made.about);
    change(&mut about);
    let ty = made.ty.definition();
    let new = about.encode(ty.encode());
    (made.entry.0, (enums::entry_name(&ty.name), new))
}

pub(super) fn of_view(view: &View, change: impl FnOnce(&mut About)) -> Result<Entry, SqlError> {
    let mut new = view.new.clone();
    change(Arc::make_mut(&mut new.about));
    Ok((view.number, ((&view.name).into(), new.encode()?)))
}

fn put<K: Ord>(about: &mut BTreeMap<K, String>, key: K, text: &Option<String>) {
    match text {
        Some(text) => about.insert(key, text.clone()),
        None => about.remove(&key),
    };
}

fn has_constraint(table: &Table, name: &str) -> bool {
    let mut uniques = table.uniques();
    table.checks.iter().any(|check| check.name == name)
        || table.references.iter().any(|r| r.name == name)
        || uniques.any(|(index, unique)| index.is_constraint() && unique.name.plain() == name)
        || table.key_name().is_some_and(|key| key.plain() == name)
}

fn not_found(catalog: &Catalog, name: &Name, what: &str) -> SqlError {
    if catalog.has(name) {
        let message = format!("\"{name}\" is not {}", article(what));
        return SqlError::new(code::WRONG_OBJECT, message);
    }
    catalog.no_table(name)
}
