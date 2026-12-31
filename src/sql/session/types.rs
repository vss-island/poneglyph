//! Running `CREATE TYPE`, `ALTER TYPE` and `DROP TYPE`.
//!
//! Every table has the whole definition of the types of its columns, so a change of a type is one of all these tables.

use super::{KnownTable, Open, Session, Source};
use crate::sql::Database;
use crate::sql::catalog::{Catalog, Column, Default, Pending, Table};
use crate::sql::enums::{self, Definition, Enum, Id, label_exists, no_type, type_exists};
use crate::sql::error::{SqlError, code};
use crate::sql::moves::Moves;
use crate::sql::name::Name;
use crate::sql::plan::{
    AlterPlan, DropKind, DropPlan, TableChange, TypeChange, TypePlan, check_view, names_a_type,
};
use crate::sql::rights::Kind;
use crate::sql::system::type_named;
use crate::sql::view::NewView;

impl Session {
    pub(super) async fn change_types(&mut self, plan: &TypePlan) -> Result<(), SqlError> {
        self.change_tables(plan.tag(), |open, db| match plan {
            TypePlan::Create { name, labels } => open.make_type(db, name, labels),
            TypePlan::Alter { name, change } => open.alter_type(db, name, change),
            TypePlan::Drop {
                names,
                if_exists,
                cascade,
            } => open.drop_types(db, names, *if_exists, *cascade, false),
        })
        .await
    }
}

/// Fails if there is a type with this name, or a built-in one that would hide it.
fn check_free(catalog: &Catalog, name: &Name) -> Result<(), SqlError> {
    // As in `_text`, which is another name for `text[]`.
    let items = name.plain().strip_prefix('_').and_then(type_named);
    match catalog.types.get(name).is_some() || type_named(name.plain()).or(items).is_some() {
        true => Err(type_exists(name)),
        false => Ok(()),
    }
}

impl Open {
    fn make_type(
        &mut self,
        db: &Database,
        name: &Name,
        labels: &[String],
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        check_free(&catalog, name)?;
        let is_free = |id: &Id| catalog.types.all().all(|made| made.ty.id() != *id);
        let mut ids = std::iter::repeat_with(Id::random);
        let id = ids.find(is_free).expect("it doesn't end");
        let new = Definition::new(id, name, labels)?;
        self.writes.must_be_new.insert(self.writes.len());
        self.check_may_make(&catalog, name.schema())?;
        let about = self.first_about(&catalog, name.schema(), Kind::Type);
        let new = about.encode(new.encode());
        self.make(db, Source::Type(name.clone()), new, Vec::new())?;
        Ok(true)
    }

    /// Returns `false` if nothing changes.
    fn alter_type(
        &mut self,
        db: &Database,
        name: &Name,
        change: &TypeChange,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let made = catalog.types.get(name).ok_or_else(|| no_type(name))?;
        let access = &made.about.access;
        self.actor().check_owner(access, "type", name)?;
        let old = made.ty.definition();
        let new = match change {
            TypeChange::Name(new) => {
                let new = name.beside(new);
                check_free(&catalog, &new)?;
                let moves = Moves {
                    types: [(name.clone(), new)].into(),
                    ..Moves::default()
                };
                return self.change_tables(db, &catalog, moves.apply(&catalog)?);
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
            // It can have the name as a text, and no row is written again.
            let mut read = table.generated().flat_map(|(_, g)| &g.reads);
            if matches!(change, TypeChange::RenameLabel { .. })
                && read.any(|index| has(&table.columns[*index..=*index], new))
            {
                let what =
                    "renaming a value that a generated column or an index can have as a text";
                return Err(SqlError::unsupported(what)
                    .hint(format!("It is one of the table \"{}\".", table.name)));
            }
            let mut table = Table::clone(table);
            new.renew(&mut table.columns);
            let definition = table.encode();
            if Table::decode(table.number, table.name.key(), &definition).is_none() {
                let what = "changing a type while a CHECK or DEFAULT has the old name";
                return Err(SqlError::unsupported(what)
                    .hint(format!("It is one of the table \"{}\".", table.name)));
            }
            let new = ((&table.name).into(), definition);
            pending.redefined.insert(table.number, new);
        }
        for view in catalog.all_views() {
            if has(&view.new.columns, new) {
                let mut view_of_new = NewView::clone(&view.new);
                new.renew(&mut view_of_new.columns);
                let new = ((&view.name).into(), view_of_new.encode()?);
                pending.redefined.insert(view.number, new);
            }
        }
        self.check_all_views(&catalog, &pending, name.plain())?;
        self.change_tables(db, &catalog, pending)
    }

    /// Returns `false` if there is nothing to drop. With their schema, it doesn't matter to whom they belong, and views that name
    /// them go too.
    pub(super) fn drop_types(
        &mut self,
        db: &Database,
        names: &[Name],
        if_exists: bool,
        cascade: bool,
        with_schema: bool,
    ) -> Result<bool, SqlError> {
        if cascade {
            self.drop_users_of(db, names, !with_schema)?;
        }
        let catalog = self.own.catalog(db);
        let mut pending = Pending::default();
        for name in names {
            let Some(made) = catalog.types.get(name) else {
                match if_exists {
                    true => continue,
                    false => return Err(no_type(name)),
                }
            };
            if !with_schema {
                let access = &made.about.access;
                self.actor().check_owner(access, "type", name)?;
            }
            for table in catalog.all_tables() {
                let mut columns = table.columns.iter().filter(|column| !column.is_dropped());
                if let Some(column) = columns.find(|c| c.ty.enumeration() == Some(made.ty)) {
                    let what = format!("column {} of table {}", column.name, table.name.full());
                    return Err(type_needed(&name.full(), &what));
                }
            }
            pending.dropped.insert(made.entry.0);
        }
        if pending.dropped.is_empty() {
            return Ok(false);
        }
        let names: Vec<_> = names.iter().map(Name::plain).collect();
        self.check_all_views(&catalog, &pending, &names.join(", "))?;
        self.change_tables(db, &catalog, pending)
    }

    /// Drops the columns with these types, and the views that name one of them.
    fn drop_users_of(
        &mut self,
        db: &Database,
        names: &[Name],
        must_own: bool,
    ) -> Result<(), SqlError> {
        let catalog = self.own.catalog(db);
        let made = names.iter().filter_map(|name| catalog.types.get(name));
        let made: Vec<_> = made.collect();
        for made in made.iter().filter(|_| must_own) {
            let access = &made.about.access;
            let name = &made.ty.definition().name;
            self.actor().check_owner(access, "type", name)?;
        }
        for table in catalog.all_tables() {
            let is_used = |column: &Column| {
                let own = column.ty.enumeration();
                !column.is_dropped() && made.iter().any(|made| own == Some(made.ty))
            };
            // These can name a type that no column has.
            let mut changes = Vec::new();
            for check in &table.checks {
                if names_a_type(&check.sql, names)? {
                    changes.push(TableChange::DropConstraint {
                        name: check.name.clone(),
                        if_exists: false,
                        cascade: true,
                    });
                }
            }
            for column in table.columns.iter().filter(|column| !column.is_dropped()) {
                if let Some(Default::Computed(sql, _)) = &column.default
                    && names_a_type(sql, names)?
                    && !is_used(column)
                {
                    changes.push(TableChange::SetDefault {
                        column: column.name.clone(),
                        value: None,
                    });
                }
            }
            let mut columns = Vec::new();
            for column in &table.columns {
                let names_it = match column.generated().filter(|_| !column.is_dropped()) {
                    Some(generated) => names_a_type(&generated.sql, names)?,
                    None => false,
                };
                if names_it || is_used(column) {
                    columns.push(column);
                }
            }
            let drop = |column: &Column| TableChange::DropColumn {
                name: column.name.clone(),
                // It can be gone already, together with another one that it was worked out from.
                if_exists: true,
                cascade: true,
            };
            changes.extend(columns.into_iter().map(drop));
            if !changes.is_empty() {
                let alter = AlterPlan::Table {
                    name: table.name.clone(),
                    only: None,
                    if_exists: false,
                    changes,
                };
                // Whoever owns the type can do this to the tables of others too.
                let catalog = self.own.catalog(db);
                self.make_changes(db, &catalog, &alter)?;
            }
        }
        // One of them can read another one, which is then gone already.
        loop {
            let catalog = self.own.catalog(db);
            let made = names.iter().filter_map(|name| catalog.types.get(name));
            let pending = Pending {
                dropped: made.map(|made| made.entry.0).collect(),
                ..Pending::default()
            };
            let views = broken_views(&catalog, &pending)?;
            if views.is_empty() {
                return Ok(());
            }
            let drop = DropPlan {
                kind: DropKind::View,
                names: views,
                if_exists: true,
                cascade: true,
            };
            self.drop_tables(db, &drop, false)?;
        }
    }

    /// Fails if a view would not work any more. Which types its query names isn't known, so this looks at all of them.
    fn check_all_views(
        &self,
        before: &Catalog,
        change: &Pending,
        name: &str,
    ) -> Result<(), SqlError> {
        match broken_views(before, change)?.first() {
            Some(view) => Err(type_needed(name, &format!("view {}", view.full()))),
            None => Ok(()),
        }
    }

    /// What the commit has to find as it is now, so that the table or view with this name has the right types. Those that
    /// the transaction makes are its own.
    pub(super) fn needed_by_types(&mut self, catalog: &Catalog, name: &Name) -> Vec<KnownTable> {
        let types: Vec<_> = match (catalog.table(name), catalog.view(name)) {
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

/// The views that would not work any more after a change.
fn broken_views(before: &Catalog, change: &Pending) -> Result<Vec<Name>, SqlError> {
    if before.all_views().next().is_none() {
        return Ok(Vec::new());
    }
    let after = before.after(change, super::new_tables::next_view());
    let after = after.map_err(super::ledger_error)?;
    let broken = after.all_views();
    let broken = broken.filter(|view| check_view(view, &after, None).is_err());
    Ok(broken.map(|view| view.name.clone()).collect())
}
