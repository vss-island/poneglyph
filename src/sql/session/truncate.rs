//! Running `TRUNCATE`: each table is replaced by an empty one with the same name and definition.
//!
//! So it takes as long for many rows as for few, and the old rows are cleared away later, like those of a dropped table.

use std::collections::VecDeque;
use std::sync::Arc;

use super::{KnownTable, Open, Source};
use crate::sql::Database;
use crate::sql::catalog::{NewIndex, Pending, Relation, Table};
use crate::sql::error::{SqlError, code};
use crate::sql::plan::TruncatePlan;
use crate::sql::rights::{Kind, Rights};
use crate::sql::sequence::NewSequence;

impl Open {
    /// Adds the writes that replace the tables. Always returns `true`, because there is something to do.
    pub(super) fn truncate_tables(
        &mut self,
        db: &Database,
        plan: &TruncatePlan,
    ) -> Result<bool, SqlError> {
        // Somebody else can change the shared one meanwhile. The commit has to notice, and not make an old definition new.
        let catalog = self.own.catalog(db);
        self.own.change_tables(self.own.pending(), catalog);
        let old = self.tables_to_truncate(db, plan)?;
        let actor = self.actor();
        for table in &old {
            for sequence in table.sequences.iter().filter(|_| plan.restarts) {
                actor.check_owner(&sequence.about.access, "sequence", &sequence.name)?;
            }
        }
        let mut change = Pending::default();
        // The new ones come first. Otherwise there would be a moment in which something refers to a table that is gone.
        for table in &old {
            let mut needs = Vec::new();
            for reference in &table.references {
                if !old.iter().any(|other| other.name == reference.table) {
                    let (_, known) = self.table(db, &reference.table)?;
                    needs.extend(known);
                }
            }
            change.dropped.insert(table.number);
            self.make_new(db, Source::Table(table.name.clone()), table.encode(), needs)?;
        }
        let catalog = self.own.catalog(db);
        for (table, indexes) in old.iter().map(|table| (table, catalog.indexes_of(table))) {
            for (name, index) in indexes {
                change.dropped.insert(index.number);
                let new = NewIndex {
                    is_filled: true,
                    ..NewIndex::of(table, &index)
                };
                self.make_new(db, Source::Index(name), new.encode(), Vec::new())?;
            }
            // Otherwise the new table gets the sequences of the old one, because they only know its name.
            for sequence in table.sequences.iter().filter(|_| plan.restarts) {
                change.dropped.insert(sequence.number);
                let source = Source::Sequence(sequence.name.clone());
                let new = NewSequence::of(sequence);
                self.make_new(db, source, new.encode(), Vec::new())?;
            }
        }
        let catalog = self.own.catalog(db);
        self.change_tables(db, &catalog, change)
    }

    /// Makes something whose name is still taken by what it replaces.
    fn make_new(
        &mut self,
        db: &Database,
        source: Source,
        definition: Arc<[u8]>,
        needs: Vec<KnownTable>,
    ) -> Result<(), SqlError> {
        self.writes.must_be_new.insert(self.writes.len());
        self.make(db, source, definition, needs)
    }

    fn tables_to_truncate(
        &self,
        db: &Database,
        plan: &TruncatePlan,
    ) -> Result<Vec<Arc<Table>>, SqlError> {
        let catalog = self.own.catalog(db);
        let actor = self.actor();
        let check = |table: &Table| {
            let access = &table.about.access;
            actor.check(access, Kind::Table, Rights::TRUNCATE, "table", &table.name)
        };
        let mut tables: Vec<Arc<Table>> = Vec::new();
        for (schema, name) in &plan.names {
            let table = match catalog.find(schema.as_deref(), name) {
                Ok(Relation::Table(table)) => table,
                Ok(_) => {
                    let message = format!("\"{name}\" is a system table");
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                }
                Err(_) if catalog.has(name) && schema.as_deref().is_none_or(|s| s == "public") => {
                    let message = format!("\"{name}\" is not a table");
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                }
                Err(e) => return Err(e),
            };
            check(&table)?;
            if !tables.iter().any(|other| other.number == table.number) {
                tables.push(table);
            }
        }
        let mut unseen: VecDeque<_> = tables.clone().into();
        while let Some(table) = unseen.pop_front() {
            for (other, _) in catalog.referrers(&table.name) {
                if tables.iter().any(|table| table.number == other.number) {
                    continue;
                }
                if !plan.cascade {
                    let message = "cannot truncate a table referenced in a foreign key constraint";
                    return Err(SqlError::new(code::UNSUPPORTED, message).hint(format!(
                        "Table \"{other}\" references \"{}\". Truncate table \"{other}\" at the same time, or use \
                         TRUNCATE ... CASCADE.",
                        table.name,
                        other = other.name,
                    )));
                }
                check(other)?;
                tables.push(other.clone());
                unseen.push_back(other.clone());
            }
        }
        Ok(tables)
    }
}
