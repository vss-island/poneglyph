//! Running `CREATE VIEW`, and what becomes of views when their tables change.

use super::new_tables::next_view;
use super::{KnownTable, Open, Source, ledger_error, table_exists};
use crate::numbers::TableNumber;
use crate::sql::Database;
use crate::sql::catalog::{Catalog, Pending, Table};
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;
use crate::sql::needs;
use crate::sql::plan::{ViewPlan, check_view};
use crate::sql::rights::Kind;
use crate::sql::view::{Forbidden, NewView, View, view_needed};

impl Open {
    /// Returns `false` if nothing changes.
    pub(super) fn create_view(&mut self, db: &Database, plan: &ViewPlan) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let name = &plan.name;
        if catalog.has(name) {
            if !plan.or_replace {
                return Err(table_exists(name));
            }
            let Some(old) = catalog.view(name) else {
                let message = format!("\"{name}\" is not a view");
                return Err(SqlError::new(code::WRONG_OBJECT, message));
            };
            let access = &old.new.about.access;
            self.actor().check_owner(access, "view", name)?;
            let mut new = self.new_view(plan, &catalog)?;
            new.about = old.new.about.clone();
            plan.check_replaces(old, &new, &catalog)?;
            if new == old.new {
                return Ok(false);
            }
            let new = (name.into(), new.encode()?);
            let pending = Pending {
                redefined: [(old.number, new)].into(),
                ..Pending::default()
            };
            let is_changed = self.change_tables(db, &catalog, pending)?;
            self.check_new_view(db, name)?;
            return Ok(is_changed);
        }
        self.check_may_make(&catalog, name.schema())?;
        let mut new = self.new_view(plan, &catalog)?;
        new.about = self.first_about(&catalog, name.schema(), Kind::Table);
        let definition = new.encode()?;
        let mut needs = Vec::new();
        for read in &new.reads {
            needs.extend(self.needed_by_view(&catalog, &read.table));
        }
        self.writes.must_be_new.insert(self.writes.len());
        self.make(db, Source::View(name.clone()), definition, needs)?;
        self.check_new_view(db, name)?;
        Ok(true)
    }

    /// Works out what the view is, for somebody who may look into all the schemas that its query names. Whether they may read the
    /// tables only matters to those who read the view.
    fn new_view(&self, plan: &ViewPlan, catalog: &Catalog) -> Result<NewView, SqlError> {
        let (new, needs) = needs::collect(|| plan.resolve(catalog));
        needs::check_not_of_others(&needs, catalog)?;
        needs::check_schemas(&needs, catalog, &self.actor())?;
        new
    }

    /// Fails if a view that was just made can't be read. It can have too many others within it.
    fn check_new_view(&self, db: &Database, name: &Name) -> Result<(), SqlError> {
        let catalog = self.own.catalog(db);
        let view = catalog.view(name);
        let view = view.ok_or_else(|| {
            let message = format!("the name \"{name}\" is taken by a table of the system");
            SqlError::new(code::RESERVED_NAME, message)
        })?;
        check_view(view, &catalog, None)
    }

    /// What the commit has to find as it is now, unless the transaction makes it.
    fn needed_by_view(&mut self, catalog: &Catalog, name: &Name) -> Option<KnownTable> {
        let known = known(catalog, name)?;
        if let Some(place) = catalog.place_among_new(known.0) {
            // See [`Self::table`].
            let write = self.write_that_makes(place);
            self.writes.must_be_new.insert(write);
            return None;
        }
        // If the transaction changes it, the commit fails anyway if somebody else has changed any table.
        let pending = self.own.pending();
        (!pending.redefined.contains_key(&known.0)).then_some(known)
    }
}

/// The number and the version of a table or view.
pub(super) fn known(catalog: &Catalog, name: &Name) -> Option<KnownTable> {
    let table = catalog.table(name).map(|t| (t.number, t.version));
    let view = || catalog.view(name).map(|v| (v.number, v.version));
    table.or_else(view)
}

/// Gives new versions to the tables of views that change. Otherwise another node, which hasn't heard of the change, could
/// go on with the old query for ever, because only what it says about tables is checked.
pub(super) fn renew_tables_of_views(before: &Catalog, change: &mut Pending) {
    let is_changed =
        |number| change.dropped.contains(&number) || change.redefined.contains_key(&number);
    // No other node knows those that the transaction makes.
    let is_lasting = |number| before.place_among_new(number).is_none();
    let views = before
        .all_views()
        .filter(|view| is_changed(view.number) && is_lasting(view.number));
    let tables = views.flat_map(|view| before.tables_of_view(view));
    let tables = tables.filter(|t| !t.is_new && !is_changed(t.number));
    let new = tables.map(|t| (t.number, ((&t.name).into(), t.encode())));
    let new: Vec<_> = new.collect();
    change.redefined.extend(new);
}

/// Fails if a view would not work any more, or not mean the same, after some tables or views have changed.
pub(super) fn check_views(
    before: &Catalog,
    after: &Catalog,
    changed: &Pending,
) -> Result<(), SqlError> {
    if after.all_views().next().is_none() {
        return Ok(());
    }
    for number in changed.redefined.keys() {
        let new = after.table_with(*number);
        let name = new.map(|table| &table.name);
        let view = || after.all_views().find(|view| view.number == *number);
        let Some(name) = name.or_else(|| view().map(|view| &view.name)) else {
            continue; // Something that no view reads.
        };
        let views = after.views_of(&[name]);
        if views.is_empty() {
            continue;
        }
        let old = before.table_with(*number);
        let (dropped, converted) = match (old, new) {
            (Some(old), Some(new)) => different_columns(old, new),
            _ => Default::default(),
        };
        for view in views {
            let forbidden = Forbidden {
                table: *number,
                columns: converted.clone(),
            };
            let result = check_view(view, after, None);
            if let (Err(_), Some(column)) = (&result, dropped.first()) {
                return Err(view_needed(
                    &format!("column {column} of table {name}"),
                    view,
                ));
            }
            if !converted.is_empty() && check_view(view, after, Some(&forbidden)).is_err() {
                let message = "cannot alter type of a column used by a view or rule";
                return Err(SqlError::new(code::UNSUPPORTED, message)
                    .hint(format!("The view {} depends on it.", view.name.full())));
            }
            if let Err(e) = result {
                let message = format!("the view {} doesn't fit the change: {e}", view.name);
                return Err(SqlError::new(code::UNSUPPORTED, message));
            }
        }
    }
    Ok(())
}

/// The views that would not work any more because a change drops columns, and those that read them.
pub(super) fn views_without_columns(
    before: &Catalog,
    change: &Pending,
) -> Result<Vec<TableNumber>, SqlError> {
    if before.all_views().next().is_none() {
        return Ok(Vec::new());
    }
    let after = before.after(change, next_view()).map_err(ledger_error)?;
    let mut lost = Vec::new();
    for number in change.redefined.keys() {
        let (Some(old), Some(new)) = (before.table_with(*number), after.table_with(*number)) else {
            continue;
        };
        let (dropped, converted) = different_columns(old, new);
        if dropped.is_empty() {
            continue;
        }
        // Whether a view fits a column's new type isn't the question here.
        let only_dropped = match converted.is_empty() {
            true => None,
            false => {
                let mut table = Table::clone(new);
                for index in converted {
                    table.columns[index] = old.columns[index].clone();
                }
                // They may only fit the new types, and no view depends on one.
                table.checks.clear();
                let mut pending = Pending::default();
                let definition = ((&table.name).into(), table.encode());
                pending.redefined.insert(*number, definition);
                Some(after.after(&pending, next_view()).map_err(ledger_error)?)
            }
        };
        let after = only_dropped.as_ref().unwrap_or(&after);
        let views = after.views_of(&[&new.name]).into_iter();
        let views = views.filter(|view| check_view(view, after, None).is_err());
        lost.extend(views.map(|view| view.name.clone()));
    }
    let names: Vec<_> = lost.iter().collect();
    let readers = before.views_of(&names).into_iter();
    let all = lost.iter().filter_map(|name| before.view(name));
    Ok(all.chain(readers).map(|view| view.number).collect())
}

/// The names of the columns that are gone, and the places of those that have another type.
fn different_columns(old: &Table, new: &Table) -> (Vec<String>, Vec<usize>) {
    let (mut dropped, mut converted) = (Vec::new(), Vec::new());
    for (index, (old, new)) in old.columns.iter().zip(&new.columns).enumerate() {
        if new.is_dropped() && !old.is_dropped() {
            dropped.push(old.name.clone());
        } else if (old.ty, old.limit) != (new.ty, new.limit) {
            converted.push(index);
        }
    }
    (dropped, converted)
}

/// Fails if a view that is not dropped itself reads one of these. With `cascade`, returns the numbers of all such views.
pub(super) fn views_to_drop<'a>(
    catalog: &'a Catalog,
    names: &[&Name],
    is_view: bool,
    cascade: bool,
) -> Result<Vec<&'a View>, SqlError> {
    let views = catalog.views_of(names).into_iter();
    let views = views.filter(|view| !names.contains(&&view.name));
    let views: Vec<_> = views.map(|view| &**view).collect();
    match views.first() {
        Some(view) if !cascade => {
            let read = names.iter().find(|name| view.new.reads(name));
            let what = if is_view { "view" } else { "table" };
            Err(view_needed(
                &format!("{what} {}", read.unwrap_or(&names[0]).full()),
                view,
            ))
        }
        _ => Ok(views),
    }
}
