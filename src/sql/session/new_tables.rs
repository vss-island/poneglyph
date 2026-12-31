//! Tables and indexes that a transaction makes, and that it can use and alter before the commit.
//!
//! The transaction has a catalog of its own with these, see [`Table::is_new`]. Their numbers are the next ones after those
//! of the tables that were there. All their rows are the transaction's own, so nothing asks the shards for any.
//!
//! Only rows need the number of a table before the commit. If there are some, shard 0 refuses the transaction if
//! somebody else has made a table meanwhile. Otherwise it gives the table whatever number is next.

use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::sql::catalog::Reference;
use crate::sql::rights::Common;
use crate::sql::schema;
use crate::sql::system::number_of;
use crate::types::RowRange;

/// A number for a catalog that only this transaction has.
pub(in crate::sql) fn next_view() -> u64 {
    static VIEWS: AtomicU64 = AtomicU64::new(1);
    VIEWS.fetch_add(1, Ordering::Relaxed)
}

/// The newest definition of a table for rows that were written with an `old` one. A foreign key that was added after that
/// with `NOT VALID` isn't about them.
pub(super) fn for_rows_of(old: &Table, newest: &Arc<Table>) -> Arc<Table> {
    // The names can have changed since.
    let is_known = |columns: &[usize]| old.references.iter().any(|r| r.columns == columns);
    let mut references = newest.references.iter();
    if references.all(|r| r.is_valid || is_known(&r.columns)) {
        return newest.clone();
    }
    let mut table = Table::clone(newest);
    let is_about_them = |r: &Reference| r.is_valid || is_known(&r.columns);
    table.references.retain(is_about_them);
    Arc::new(table)
}

impl Open {
    /// Adds a new table or index, whose name is in `source`.
    pub(super) fn make(
        &mut self,
        db: &Database,
        source: Source,
        definition: Arc<[u8]>,
        mut needs: Vec<KnownTable>,
    ) -> Result<(), SqlError> {
        let name: Arc<str> = match &source {
            Source::Table(name)
            | Source::Index(name)
            | Source::Sequence(name)
            | Source::View(name) => name.into(),
            Source::User(name) => user::entry_name(name),
            Source::Common => Common::ENTRY.into(),
            Source::Type(name) => enums::entry_name(name),
            Source::Schema(name) => schema::entry_name(name),
            _ => unreachable!("nothing else is made"),
        };
        let catalog = self.own.catalog(db);
        let catalog = catalog.with(name.clone(), definition.clone(), next_view());
        let catalog = catalog.map_err(|e| match e {
            Error::Rejected(Reject::TablesChanged(_)) => tables_changed(),
            e => ledger_error(e),
        });
        let catalog = Arc::new(catalog?);
        needs.extend(self.needed_by_types(&catalog, &name.clone().into()));
        if let Some(schema) = source.schema() {
            needs.extend(self.needed_schema(&catalog, &schema));
        }
        if let (Source::Sequence(_), Some(numbers)) = (&source, &self.own.numbers) {
            let sequences = catalog.all_sequences();
            let made = sequences.map(|sequence| sequence.number).max();
            made.into_iter()
                .for_each(|number| numbers.starts_new(number));
        }
        self.own.change_tables(self.own.pending(), catalog);
        self.writes.writes.push(Write::CreateTable {
            number: None,
            name,
            definition,
            needs,
        });
        self.sources.push(source);
        Ok(())
    }

    /// The index of the write that makes a new table, see [`Catalog::place_among_new`].
    pub(super) fn write_that_makes(&self, place: usize) -> usize {
        let writes = self.writes.writes.iter().enumerate();
        let mut new = writes.filter(|(_, write)| matches!(write, Write::CreateTable { .. }));
        let (index, _) = new.nth(place).expect("each new table has a write");
        index
    }

    /// Makes a new table or index with another name and definition than before. An empty definition means that it is
    /// dropped again. `catalog` already has the change, and `pending` what the transaction does to old tables.
    pub(super) fn make_differently(
        &mut self,
        place: usize,
        name: Arc<str>,
        definition: Arc<[u8]>,
        catalog: &Catalog,
        pending: &Pending,
    ) {
        let index = self.write_that_makes(place);
        // With IF NOT EXISTS, it could turn out that somebody else has made one with this name.
        self.writes.must_be_new.insert(index);
        let source = match &self.sources[index] {
            _ if definition.is_empty() => Source::Tables,
            Source::Table(_) => Source::Table(name.clone().into()),
            Source::Sequence(_) => Source::Sequence(name.clone().into()),
            Source::View(_) => Source::View(name.clone().into()),
            Source::User(_) => Source::User(user::name_in(&name).into()),
            Source::Common => Source::Common,
            Source::Type(_) => Source::Type(enums::name_in(&name).into()),
            Source::Schema(_) => Source::Schema(schema::name_in(&name).into()),
            _ => Source::Index(name.clone().into()),
        };
        let mut needed = match source.schema() {
            Some(schema) => self.needed_schema(catalog, &schema),
            None => Vec::new(),
        };
        self.sources.set(index, source);
        let key = Name::from(name.clone());
        if let Some(table) = catalog.table(&key) {
            let others = table.references.iter();
            let others = others.filter_map(|reference| catalog.table(&reference.table));
            // If the transaction changes one, the commit fails anyway if somebody else has changed any table.
            let others = others.filter(|t| !t.is_new && !pending.redefined.contains_key(&t.number));
            needed.extend(others.map(|other| (other.number, other.version)));
            if let Ok(sequences) = needed_sequences(catalog, table) {
                let is_old = |(number, _): &KnownTable| !pending.redefined.contains_key(number);
                needed.extend(sequences.into_iter().filter(is_old));
            }
        }
        needed.extend(self.needed_by_types(catalog, &key));
        if let Some(view) = catalog.view(&key) {
            let others = view.new.reads.iter();
            for other in others.filter_map(|read| views::known(catalog, &read.table)) {
                if let Some(place) = catalog.place_among_new(other.0) {
                    let write = self.write_that_makes(place);
                    self.writes.must_be_new.insert(write);
                } else if !pending.redefined.contains_key(&other.0) {
                    needed.push(other);
                }
            }
        }
        let Some(Write::CreateTable {
            name: old_name,
            definition: old_definition,
            needs,
            ..
        }) = self.writes.writes.get_mut(index)
        else {
            unreachable!("it makes a table");
        };
        *old_name = name;
        *old_definition = definition;
        needed.retain(|new| !needs.contains(new));
        needs.extend(needed);
    }

    /// Notes the values that the transaction's own rows have for a new `UNIQUE` constraint. The commit makes their
    /// entries.
    pub(super) fn enter_own_rows(&mut self, db: &Database, name: &Name) -> Result<(), SqlError> {
        let catalog = self.own.catalog(db);
        let (table, index) = catalog.index(name).expect("it was just made");
        let everything = RowRange::default();
        for (key, row) in self.own.of(table, None, &everything) {
            let Some(value) = &row.value else { continue };
            let row = table.decode_row(value).ok_or_else(tables_changed)?;
            let Some((entry, _)) = index.unique_entry(table, &row) else {
                continue;
            };
            self.holders.add(entry.clone(), key.clone());
            if self.holders.len_of(&entry) > 1 {
                let constraint = Constraint::Unique {
                    name: name.plain().into(),
                    index: None,
                };
                return Err(constraint.broken(table));
            }
        }
        Ok(())
    }

    /// Forgets the rows of new tables that were dropped again, and gives the others the newest definition of their
    /// table, without the foreign keys that are only for rows written later. Must be called before the commit works out
    /// what these rows need.
    pub(super) fn finish_new_tables(&mut self, db: &Database) {
        let catalog = self.own.catalog(db);
        if catalog.new_number(0).is_none() {
            return;
        }
        let tables = catalog.all_tables().filter(|table| table.is_new);
        let tables: HashMap<_, _> = tables.map(|table| (table.number, table)).collect();
        let mut is_gone = vec![false; self.writes.len()];
        // Many rows have the same definition.
        let mut last: Option<(Arc<Table>, Arc<Table>)> = None;
        for (source, is_gone) in self.sources.for_good().iter_mut().zip(&mut is_gone) {
            if let Source::Row(table, _) = source
                && table.is_new
            {
                match tables.get(&table.number) {
                    Some(newest) => {
                        let known = last.take().filter(|(old, _)| Arc::ptr_eq(old, table));
                        let (old, new) =
                            known.unwrap_or_else(|| (table.clone(), for_rows_of(table, newest)));
                        *table = new.clone();
                        last = Some((old, new));
                    }
                    None => *is_gone = true,
                }
            }
        }
        self.retain_writes(|index, _| !is_gone[index]);
    }

    /// Adds the last numbers of the new sequences that the transaction has used.
    pub(super) fn keep_numbers(&mut self, db: &Database) {
        let Some(numbers) = self.own.numbers.clone() else {
            return;
        };
        let catalog = self.own.catalog(db);
        for sequence in catalog.all_sequences().filter(|s| s.is_new) {
            if let Some((key, value)) = numbers.new_row(sequence, 0) {
                self.writes.must_be_new.insert(self.writes.len());
                self.writes.writes.push(Write::InsertRow { key, value });
                self.sources.push(Source::Numbers(sequence.name.clone()));
                self.used_sequences.push(sequence.clone());
            }
        }
    }

    /// If there are rows of new tables, says which numbers these must get. Returns the writes that can only be there
    /// already because of this: the rows, if another table has got the number, and tables that may not be somebody
    /// else's, although it wouldn't matter otherwise. `settings` are those that the client has afterwards.
    pub(super) fn number_new_tables(
        &mut self,
        db: &Database,
        settings: &Settings,
    ) -> BTreeSet<usize> {
        let mut relied_on = BTreeSet::new();
        if !self.own.has_changed_tables() {
            return relied_on;
        }
        let catalog = self.own.catalog(db);
        let is_new = |write: &Write| match write.key() {
            Key::Row(key) => catalog.place_among_new(key.table).is_some(),
            _ => false,
        };
        // Other entries know a role or a schema by its number, and SET ROLE knows a role by it.
        // The last number of a sequence has the number of the sequence in its key.
        let is_chosen =
            chosen_roles(settings).any(|number| catalog.place_among_new(number).is_some());
        // It can even have been dropped again, and then nobody else may get the number.
        let has_known = is_chosen
            || self.writes.len() > 1
                && (self.sources.iter()).any(|source| {
                    matches!(
                        source,
                        Source::User(_) | Source::Schema(_) | Source::Numbers(_)
                    )
                });
        if !has_known && !self.writes.writes.iter().any(is_new) {
            // A table that was dropped again has only kept a number for the later ones.
            self.retain_writes(|_, write| {
                !matches!(write, Write::CreateTable { definition, .. } if definition.is_empty())
            });
            return relied_on;
        }
        let mut place = 0;
        for (index, write) in self.writes.writes.for_good().iter_mut().enumerate() {
            if let Write::CreateTable { number, .. } = write {
                *number = catalog.new_number(place);
                place += 1;
                if self.writes.must_be_new.insert(index) {
                    relied_on.insert(index);
                }
            } else if is_new(write) {
                relied_on.insert(index);
            }
        }
        relied_on
    }

    /// Leaves out some writes. What the transaction knows of its own rows is wrong afterwards.
    fn retain_writes(&mut self, is_kept: impl Fn(usize, &Write) -> bool) {
        let writes = std::mem::take(self.writes.writes.for_good());
        let sources = std::mem::take(self.sources.for_good());
        let must_be_new = std::mem::take(self.writes.must_be_new.for_good());
        for (index, (write, source)) in writes.into_iter().zip(sources).enumerate() {
            if is_kept(index, &write) {
                if must_be_new.contains(index) {
                    self.writes.must_be_new.insert(self.writes.len());
                }
                self.writes.writes.push(write);
                self.sources.push(source);
            }
        }
    }
}

/// The numbers of the roles of `SET ROLE` and `SET SESSION AUTHORIZATION`.
fn chosen_roles(settings: &Settings) -> impl Iterator<Item = TableNumber> {
    let chosen = [settings.chosen_role(), settings.chosen_session_role()];
    let roles = chosen.into_iter().flatten();
    roles.filter_map(|(_, role)| number_of(role.oid()))
}

/// The numbers of the tables and the like that a transaction makes. Its rows have them in their keys.
pub(super) struct NewNumbers {
    first: TableNumber,
}

impl NewNumbers {
    /// `None` if they can't be changed any more. `settings` are those that the client has afterwards.
    pub fn of(transaction: &Transaction, sources: &[Source], settings: &Settings) -> Option<Self> {
        // The rights to something have the numbers of roles and schemas in them.
        let mut sources = sources.iter();
        if sources.any(|source| matches!(source, Source::User(_) | Source::Common)) {
            return None;
        }
        let numbers = transaction.writes.iter().map(|write| match write {
            Write::CreateTable { number, .. } => Ok(*number),
            // It has looked at all tables, and they have to stay as they are.
            Write::ChangeTables { .. } => Err(()),
            _ => Ok(None),
        });
        let numbers = numbers.collect::<Result<Vec<_>, ()>>().ok()?;
        let first = numbers.into_iter().flatten().min()?;
        // One that the transaction has made and dropped again is in no source any more.
        let has_new_role = chosen_roles(settings).any(|number| number >= first);
        (!has_new_role).then_some(Self { first })
    }

    /// Makes `next` the first of them, and returns by how much they are higher now. `None` if that isn't later.
    pub fn move_to(&mut self, next: TableNumber, transaction: &mut Transaction) -> Option<u32> {
        let first = self.first;
        let by = next.get().checked_sub(first.get()).filter(|by| *by > 0)?;
        let moved = |number: TableNumber| match number >= first {
            true => TableNumber::new(number.get() + by),
            false => number,
        };
        for write in &mut transaction.writes {
            match write {
                Write::InsertRow { key, .. }
                | Write::ChangeRow { key, .. }
                | Write::Update { key, .. }
                | Write::Unchanged { key, .. }
                | Write::Exists { key } => key.table = moved(key.table),
                Write::CreateTable { number, .. } => *number = number.map(moved),
                // New tables are empty, so nothing of them was read.
                Write::ChangeTables { .. } | Write::BuildIndex { .. } | Write::Reread { .. } => {}
            }
        }
        let unreferenced = std::mem::take(&mut transaction.unreferenced).into_iter();
        transaction.unreferenced = unreferenced.map(|(n, time)| (moved(n), time)).collect();
        let versions = std::mem::take(&mut transaction.versions).into_iter();
        transaction.versions = versions.map(|(n, version)| (moved(n), version)).collect();
        self.first = next;
        Some(by)
    }
}
