//! Running `CREATE TYPE`, `ALTER TYPE` and `DROP TYPE`.
//!
//! Every table has the whole definition of the types of its columns, so a change of a type is one of all these tables.

use super::{KnownTable, Open, Session, Source};
use crate::sql::Database;
use crate::sql::catalog::{Catalog, Column, Pending, Table};
use crate::sql::enums::{self, Definition, Enum, Id, label_exists, no_type, type_exists};
use crate::sql::error::{SqlError, code};
use crate::sql::plan::{TypeChange, TypePlan, check_view};
use crate::sql::rights::Kind;
use crate::sql::system::type_named;
use crate::sql::view::NewView;

impl Session {
    pub(super) async fn change_types(&mut self, plan: &TypePlan) -> Result<(), SqlError> {
        self.change_tables(plan.tag(), |open, db| match plan {
            TypePlan::Create { name, labels } => open.make_type(db, name, labels),
            TypePlan::Alter { name, change } => open.alter_type(db, name, change),
            TypePlan::Drop { names, if_exists } => open.drop_types(db, names, *if_exists),
        })
        .await
    }
}

/// Fails if there is a type with this name, or a built-in one that would hide it.
fn check_free(catalog: &Catalog, name: &str) -> Result<(), SqlError> {
    // As in `_text`, which is another name for `text[]`.
    let items = name.strip_prefix('_').and_then(type_named);
    match catalog.types.get(name).is_some() || type_named(name).or(items).is_some() {
        true => Err(type_exists(name)),
        false => Ok(()),
    }
}

impl Open {
    fn make_type(
        &mut self,
        db: &Database,
        name: &str,
        labels: &[String],
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        check_free(&catalog, name)?;
        let is_free = |id: &Id| catalog.types.all().all(|made| made.ty.id() != *id);
        let mut ids = std::iter::repeat_with(Id::random);
        let id = ids.find(is_free).expect("it doesn't end");
        let new = Definition::new(id, name, labels)?;
        self.writes.must_be_new.insert(self.writes.len());
        self.check_may_make(&catalog)?;
        let about = self.first_about(&catalog, Kind::Type);
        let new = about.encode(new.encode());
        self.make(db, Source::Type(name.into()), new, Vec::new())?;
        Ok(true)
    }

    /// Returns `false` if nothing changes.
    fn alter_type(
        &mut self,
        db: &Database,
        name: &str,
        change: &TypeChange,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let made = catalog.types.get(name).ok_or_else(|| no_type(name))?;
        let access = &made.about.access;
        self.actor().check_owner(access, "type", name)?;
        let old = made.ty.definition();
        let new = match change {
            TypeChange::Name(new) => {
                check_free(&catalog, new)?;
                old.renamed(new)
            }
            TypeChange::AddLabel {
                label,
                beside,
                if_not_exists,
            } => {
                if old.label(label).is_some() {
                    return match if_not_exists {
                        true => Ok(false),
                        false => Err(label_exists(label)),
                    };
                }
                old.with(label, &TypeChange::place(beside.as_ref()))?
            }
            TypeChange::RenameLabel { from, to } => old.with_name(from, to)?,
        };
        let definition = made.about.encode(new.encode());
        let entry = (enums::entry_name(&new.name), definition);
        let new = new.share();
        let mut pending = Pending::default();
        pending.redefined.insert(made.entry.0, entry);
        for table in catalog.all_tables() {
            if !has(&table.columns, new) {
                continue;
            }
            let mut table = Table::clone(table);
            new.renew(&mut table.columns);
            let definition = table.encode();
            if Table::decode(table.number, &table.name, &definition).is_none() {
                let what = "changing a type while a CHECK or DEFAULT has the old name";
                return Err(SqlError::unsupported(what)
                    .hint(format!("It is one of the table \"{}\".", table.name)));
            }
            let new = (table.name.as_str().into(), definition);
            pending.redefined.insert(table.number, new);
        }
        for view in catalog.all_views() {
            if has(&view.new.columns, new) {
                let mut view_of_new = NewView::clone(&view.new);
                new.renew(&mut view_of_new.columns);
                let new = (view.name.as_str().into(), view_of_new.encode()?);
                pending.redefined.insert(view.number, new);
            }
        }
        self.check_all_views(&catalog, &pending, name)?;
        self.change_tables(db, &catalog, pending)
    }

    /// Returns `false` if there is nothing to drop.
    fn drop_types(
        &mut self,
        db: &Database,
        names: &[String],
        if_exists: bool,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let mut pending = Pending::default();
        for name in names {
            let Some(made) = catalog.types.get(name) else {
                match if_exists {
                    true => continue,
                    false => return Err(no_type(name)),
                }
            };
            let access = &made.about.access;
            self.actor().check_owner(access, "type", name)?;
            for table in catalog.all_tables() {
                let mut columns = table.columns.iter().filter(|column| !column.is_dropped());
                if let Some(column) = columns.find(|c| c.ty.enumeration() == Some(made.ty)) {
                    let what = format!("column {} of table {}", column.name, table.name);
                    return Err(type_needed(name, &what));
                }
            }
            pending.dropped.insert(made.entry.0);
        }
        if pending.dropped.is_empty() {
            return Ok(false);
        }
        self.check_all_views(&catalog, &pending, &names.join(", "))?;
        self.change_tables(db, &catalog, pending)
    }

    /// Fails if a view would not work any more. Which types its query names isn't known, so this looks at all of them.
    fn check_all_views(
        &self,
        before: &Catalog,
        change: &Pending,
        name: &str,
    ) -> Result<(), SqlError> {
        if before.all_views().next().is_none() {
            return Ok(());
        }
        let after = before.after(change, super::new_tables::next_view());
        let after = after.map_err(super::ledger_error)?;
        for view in after.all_views() {
            if check_view(view, &after, None).is_err() {
                return Err(type_needed(name, &format!("view {}", view.name)));
            }
        }
        Ok(())
    }

    /// What the commit has to find as it is now, so that the table or view with this name has the right types. Those that
    /// the transaction makes are its own.
    pub(super) fn needed_by_types(&mut self, catalog: &Catalog, name: &str) -> Vec<KnownTable> {
        let types: Vec<_> = match (catalog.table(name), catalog.view(Some("public"), name)) {
            (Some(table), _) => {
                let columns = table.columns.iter().filter(|c| !c.is_dropped());
                let types = columns.filter_map(|c| c.ty.enumeration());
                types.filter_map(|ty| catalog.types.newest(ty)).collect()
            }
            // Which types its query names isn't known.
            (None, Some(_)) => catalog.types.all().collect(),
            (None, None) => Vec::new(),
        };
        let mut needed = Vec::new();
        let pending = self.own.pending();
        for made in types {
            if let Some(place) = catalog.place_among_new(made.entry.0) {
                let write = self.write_that_makes(place);
                self.writes.must_be_new.insert(write);
            } else if !pending.redefined.contains_key(&made.entry.0)
                && !needed.contains(&made.entry)
            {
                // If the transaction changes it, the commit fails anyway if somebody else has changed any table.
                needed.push(made.entry);
            }
        }
        needed
    }
}

fn has(columns: &[Column], ty: Enum) -> bool {
    columns.iter().any(|c| c.ty.enumeration() == Some(ty))
}

fn type_needed(name: &str, by: &str) -> SqlError {
    let message = format!("cannot drop or change type {name} because {by} depends on it");
    SqlError::new(code::NEEDED, message)
}
