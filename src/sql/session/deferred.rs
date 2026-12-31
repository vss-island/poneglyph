//! Foreign keys that don't have to hold before the commit, and `SET CONSTRAINTS`.

use super::*;
use crate::sql::catalog::Deferral;

/// What a transaction has left for later.
#[derive(Default)]
pub(super) struct Deferred {
    /// Whether all deferrable constraints wait, after `SET CONSTRAINTS ALL`.
    all: Option<bool>,
    /// The same for single ones, by their names. These were named after that.
    named: BTreeMap<Name, bool>,
    /// Rows that it has deleted, with the values of their keys. Nobody has looked yet whether deferred foreign keys refer
    /// to them.
    deleted: Undo<BTreeMap<RowKey, Vec<Value>>>,
    /// What foreign keys do about those, by their table.
    events: BTreeMap<TableNumber, Events>,
}

/// How [`Deferred`] was at a savepoint.
pub(super) struct DeferredMark {
    all: Option<bool>,
    named: BTreeMap<Name, bool>,
    deleted: usize,
    events: BTreeMap<TableNumber, Events>,
}

impl Deferred {
    /// Foreign keys with these names are in another schema from now on.
    pub fn move_named(&mut self, from: &str, to: &str, mut is_moved: impl FnMut(&str) -> bool) {
        let named = self.named.iter();
        let named = named.filter(|(name, _)| name.schema() == from && is_moved(name.plain()));
        let moved = named.map(|(name, said)| (Name::new(to, name.plain()), *said));
        let moved: Vec<_> = moved.collect();
        self.named.extend(moved);
    }

    /// Whether nobody has to look at this foreign key now.
    pub fn waits(&self, table: &Table, reference: &Reference) -> bool {
        // They have the schema of their table.
        let name = (!self.named.is_empty()).then(|| table.name.beside(&reference.name));
        let said = name.and_then(|name| self.named.get(&name).copied());
        let said = said.or(self.all);
        match reference.deferral {
            Deferral::Never => false,
            Deferral::Possible => said.unwrap_or(false),
            Deferral::Initially => said.unwrap_or(true),
        }
    }

    /// Remembers how everything is now, for [`Self::go_back`].
    pub fn mark(&mut self) -> DeferredMark {
        DeferredMark {
            all: self.all,
            named: self.named.clone(),
            deleted: self.deleted.mark(),
            events: self.events.clone(),
        }
    }

    pub fn go_back(&mut self, mark: &DeferredMark) {
        self.all = mark.all;
        self.named = mark.named.clone();
        self.deleted.go_back(mark.deleted);
        self.events = mark.events.clone();
    }

    /// Forgets all marks.
    pub fn forget_marks(&mut self) {
        self.deleted.forget();
    }

    /// How many changes it keeps because of the marks.
    pub fn noted(&self) -> usize {
        self.deleted.noted()
    }

    #[cfg(test)]
    pub fn state(&self) -> String {
        let Self { all, named, .. } = self;
        format!("{all:?} {named:?} {:?} {:?}", *self.deleted, self.events)
    }

    pub fn has_deleted(&self) -> bool {
        !self.deleted.is_empty()
    }

    pub fn note_deleted(
        &mut self,
        table: TableNumber,
        rows: Vec<(RowKey, Vec<Value>)>,
        events: Events,
    ) {
        for (key, values) in rows {
            self.deleted.insert(key, values);
        }
        let all = self.events.entry(table).or_default();
        *all = all.and(events);
    }
}

impl Open {
    /// Looks at everything that has waited for the commit. Rows that refer to others are left to
    /// [`Open::need_referred_rows`].
    pub(super) fn check_deferred(&mut self, db: &Database) -> Result<(), SqlError> {
        if self.deferred.deleted.is_empty() {
            return Ok(());
        }
        self.deferred.named.clear();
        self.deferred.all = Some(false);
        self.check_noted(db)
    }

    fn check_noted(&mut self, db: &Database) -> Result<(), SqlError> {
        let mut deleted = self.deferred.deleted.take();
        for (number, events) in std::mem::take(&mut self.deferred.events) {
            let mut rows = Vec::new();
            while let Some(first) = deleted.first_entry()
                && first.key().table == number
            {
                rows.push(first.remove_entry());
            }
            let catalog = self.own.catalog(db);
            match catalog
                .target_with(number)
                .and_then(|t| Target::of(&catalog, t))
            {
                Some(target) => self.check_deleted(db, &target, rows, events)?,
                None if self.own.pending().dropped.contains(&number) => {}
                None => return Err(tables_changed()),
            }
        }
        Ok(())
    }

    /// `SET CONSTRAINTS`. Without names, it is about all.
    pub(super) fn set_constraints(
        &mut self,
        db: &Database,
        names: &[(Option<String>, String)],
        is_deferred: bool,
    ) -> Result<(), SqlError> {
        let catalog = self.own.catalog(db);
        let mut named = Vec::new();
        for (schema, name) in names {
            let schemas: Vec<_> = match schema {
                Some(schema) => {
                    catalog.schema(schema)?;
                    vec![schema.as_str()]
                }
                None => catalog.path.iter().collect(),
            };
            let has_it = |table: &Arc<Table>| {
                let mut references = table.references.iter();
                references.any(|r| r.name == *name) || has_other_constraint(table, name)
            };
            // Those in the first schema that has some.
            let mut schemas = schemas.into_iter().map(|schema| {
                let tables = catalog.all_tables();
                let tables = tables.filter(|t| t.name.schema() == schema && has_it(t));
                tables.collect::<Vec<_>>()
            });
            let tables = schemas
                .find(|tables| !tables.is_empty())
                .unwrap_or_default();
            let of_name = |r: &&Reference| r.name == *name;
            let references = tables.iter().flat_map(|table| &table.references);
            let mut deferrals = references.filter(of_name).map(|r| r.deferral).peekable();
            let has_other = tables.iter().any(|table| has_other_constraint(table, name));
            if deferrals.peek().is_none() && !has_other {
                let message = format!("constraint \"{name}\" does not exist");
                return Err(SqlError::new(code::NO_SETTING, message));
            }
            if is_deferred && (has_other || deferrals.any(|d| d == Deferral::Never)) {
                let message = format!("constraint \"{name}\" is not deferrable");
                return Err(SqlError::new(code::WRONG_OBJECT, message));
            }
            named.extend(tables.first().map(|t| (t.name.beside(name), is_deferred)));
        }
        if names.is_empty() {
            self.deferred.all = Some(is_deferred);
            self.deferred.named.clear();
        }
        self.deferred.named.extend(named);
        if is_deferred {
            return Ok(());
        }
        self.check_noted(db)?;
        // By table and by the definition that the rows were written with, which can be an older one if the table is new.
        let mut written = BTreeMap::new();
        for (write, source) in self.writes.writes.iter().zip(self.sources.iter()) {
            if let (Source::Row(table, _), Some(row)) = (source, new_row(write))
                && !self.own.has_dropped(table)
            {
                let rows = written.entry((table.number, Arc::as_ptr(table)));
                let (table, rows) = rows.or_insert_with(|| {
                    let newest = catalog.table_with(table.number).filter(|t| t.is_new);
                    let newest = newest.map(|newest| new_tables::for_rows_of(table, newest));
                    (newest.unwrap_or_else(|| table.clone()), Vec::new())
                });
                let row = table.decode_row(row).expect("it was just encoded");
                rows.push((None, row));
            }
        }
        for (table, rows) in written.values() {
            self.check_references_now(db, table, rows, |r| r.deferral != Deferral::Never)?;
        }
        Ok(())
    }
}

/// Whether a table has a constraint with this name that can't wait.
fn has_other_constraint(table: &Table, name: &str) -> bool {
    let mut uniques = table.uniques();
    table.checks.iter().any(|check| check.name == name)
        || uniques.any(|(index, unique)| index.is_constraint() && unique.name.plain() == name)
        || table.key_name().is_some_and(|key| key.plain() == name)
}
