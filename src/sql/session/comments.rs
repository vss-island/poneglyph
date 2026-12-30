//! Running `COMMENT ON`.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{Open, article};
use crate::numbers::TableNumber;
use crate::sql::Database;
use crate::sql::catalog::{Catalog, Column, Pending, Table};
use crate::sql::comments::{Comments, Part};
use crate::sql::enums::{self, no_type};
use crate::sql::error::{SqlError, code};
use crate::sql::plan::{CommentPlan, Commented};
use crate::sql::sequence::NewSequence;
use crate::sql::view::View;

impl Open {
    /// Returns `false` if nothing changes.
    pub(super) fn comment(&mut self, db: &Database, plan: &CommentPlan) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let text = &plan.text;
        let (number, new) = match &plan.on {
            Commented::Table(name) => {
                let Some(table) = catalog.table(name) else {
                    return Err(not_found(&catalog, name, "table"));
                };
                of_table(table, |comments| comments.whole.clone_from(text))
            }
            Commented::View(name) => {
                let Some(view) = catalog.view(Some("public"), name) else {
                    return Err(not_found(&catalog, name, "view"));
                };
                of_view(view, |comments| comments.whole.clone_from(text))?
            }
            Commented::Sequence(name) => {
                let Some(sequence) = catalog.sequence_named(name) else {
                    return Err(not_found(&catalog, name, "sequence"));
                };
                let mut new = NewSequence::of(sequence);
                new.comments = Arc::new(Comments::on_whole(text.clone()));
                (sequence.number, (name.as_str().into(), new.encode()))
            }
            Commented::Type(name) => {
                let made = catalog.types.get(name).ok_or_else(|| no_type(name))?;
                let comments = Comments::on_whole(text.clone());
                let new = comments.encode(made.ty.definition().encode());
                (made.entry.0, (enums::entry_name(name), new))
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
                let key = (Part::Index, name.clone());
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
                } else if let Some(view) = catalog.view(Some("public"), of) {
                    let index = position(&view.new.columns)?;
                    of_view(view, |comments| put(&mut comments.columns, index, text))?
                } else if catalog.has(of) {
                    let message = format!("cannot set comment on relation \"{of}\"");
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                } else {
                    return Err(SqlError::no_table(of));
                }
            }
        };
        let change = Pending {
            redefined: [(number, new)].into(),
            ..Pending::default()
        };
        self.change_tables(db, &catalog, change)
    }
}

/// The number of an entry in the list of tables, and its new name and definition.
type Entry = (TableNumber, (Arc<str>, Arc<[u8]>));

fn of_table(table: &Arc<Table>, change: impl FnOnce(&mut Comments)) -> Entry {
    let mut new = Table::clone(table);
    change(Arc::make_mut(&mut new.comments));
    (new.number, (new.name.as_str().into(), new.encode()))
}

fn of_view(view: &View, change: impl FnOnce(&mut Comments)) -> Result<Entry, SqlError> {
    let mut new = view.new.clone();
    change(Arc::make_mut(&mut new.comments));
    Ok((view.number, (view.name.as_str().into(), new.encode()?)))
}

fn put<K: Ord>(comments: &mut BTreeMap<K, String>, key: K, text: &Option<String>) {
    match text {
        Some(text) => comments.insert(key, text.clone()),
        None => comments.remove(&key),
    };
}

fn has_constraint(table: &Table, name: &str) -> bool {
    let mut uniques = table.uniques();
    table.checks.iter().any(|check| check.name == name)
        || table.references.iter().any(|r| r.name == name)
        || uniques.any(|(index, unique)| index.is_constraint() && unique.name == name)
        || table.key_name().is_some_and(|key| key == name)
}

fn not_found(catalog: &Catalog, name: &str, what: &str) -> SqlError {
    if catalog.has(name) {
        let message = format!("\"{name}\" is not {}", article(what));
        return SqlError::new(code::WRONG_OBJECT, message);
    }
    SqlError::no_table(name)
}
