//! Foreign keys that don't have to hold before the commit, and `SET CONSTRAINTS`.

use super::*;
use crate::sql::catalog::Deferral;

/// What a transaction has left for later.
#[derive(Clone, Default)]
pub(super) struct Deferred {
    /// Whether all deferrable constraints wait, after `SET CONSTRAINTS ALL`.
    all: Option<bool>,
    /// The same for single ones, by their names. These were named after that.
    named: BTreeMap<String, bool>,
    /// Rows that it has deleted, with the values of their keys. Nobody has looked yet whether deferred foreign keys refer
    /// to them.
    deleted: BTreeMap<TableNumber, BTreeMap<RowKey, Vec<Value>>>,
}

impl Deferred {
    /// Whether nobody has to look at this foreign key now.
    pub fn waits(&self, reference: &Reference) -> bool {
        let said = self.named.get(&reference.name).copied().or(self.all);
        match reference.deferral {
            Deferral::Never => false,
            Deferral::Possible => said.unwrap_or(false),
            Deferral::Initially => said.unwrap_or(true),
        }
    }

    pub fn len(&self) -> usize {
        self.deleted.values().map(BTreeMap::len).sum()
    }

    pub fn note_deleted(&mut self, table: TableNumber, rows: Vec<(RowKey, Vec<Value>)>) {
        self.deleted.entry(table).or_default().extend(rows);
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
        for (number, rows) in std::mem::take(&mut self.deferred.deleted) {
            let catalog = self.own.catalog(db);
            match catalog.table_with(number) {
                Some(table) => self.check_deleted(db, table, rows.into_iter().collect())?,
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
        names: &[String],
        is_deferred: bool,
    ) -> Result<(), SqlError> {
        let catalog = self.own.catalog(db);
        for name in names {
            let references = catalog.all_tables().flat_map(|table| &table.references);
            let mut found = references.filter(|r| r.name == *name).peekable();
            let is_other = |table: &Arc<Table>| {
                table.checks.iter().any(|check| check.name == *name)
                    || table.uniques().any(|(_, unique)| unique.name == *name)
                    || *name == format!("{}_pkey", table.name)
            };
            if found.peek().is_none() && !catalog.all_tables().any(is_other) {
                let message = format!("constraint \"{name}\" does not exist");
                return Err(SqlError::new(code::NO_SETTING, message));
            }
            if is_deferred && found.all(|r| r.deferral == Deferral::Never) {
                let message = format!("constraint \"{name}\" is not deferrable");
                return Err(SqlError::new(code::WRONG_OBJECT, message));
            }
        }
        if names.is_empty() {
            self.deferred.all = Some(is_deferred);
            self.deferred.named.clear();
        }
        let named = names.iter().map(|name| (name.clone(), is_deferred));
        self.deferred.named.extend(named);
        if is_deferred {
            return Ok(());
        }
        self.check_noted(db)?;
        let mut written = BTreeMap::new();
        for (write, source) in self.writes.writes.iter().zip(&self.sources) {
            if let (Source::Row(table, _), Some(row)) = (source, new_row(write))
                && !self.own.has_dropped(table)
            {
                let row = table.decode_row(row).expect("it was just encoded");
                let rows = written.entry(table.number).or_insert((table, Vec::new()));
                rows.0 = table;
                rows.1.push((None, row));
            }
        }
        for (table, rows) in written.into_values() {
            let table = catalog.table_with(table.number).unwrap_or(table);
            self.check_references_now(db, table, &rows, |r| r.deferral != Deferral::Never)?;
        }
        Ok(())
    }
}
