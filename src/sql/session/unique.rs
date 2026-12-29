//! `UNIQUE` constraints. Their values are rows of tables of their own, see [`Unique`], which this keeps up to date.

use super::*;
use crate::sql::catalog::{TableIndex, Unique};
use crate::sql::insert::NewRow;
use crate::sql::plan::Conflict;

/// What a transaction does to the row that a `UNIQUE` constraint has for certain values.
#[derive(Default)]
struct Entry {
    /// As it was before, if a row that the transaction changes had the values.
    old: Option<Vec<Value>>,
    /// As it is afterwards.
    new: Option<Vec<Value>>,
}

/// The changes of the entries of a constraint by their keys.
type Entries = BTreeMap<RowKey, Entry>;

impl Open {
    /// Changes the entries of all rows with new values for `UNIQUE` columns. Must be called before the commit.
    pub(super) fn keep_unique_values(&mut self) -> Result<(), SqlError> {
        let mut tables = BTreeMap::new();
        for source in &self.sources {
            if let Source::Row(table, _) = source
                && table.uniques().next().is_some()
            {
                tables.insert(table.number, table.clone());
            }
        }
        for table in tables.values() {
            for (index, unique) in table.uniques() {
                let entries = self.unique_entries(table, index)?;
                self.write_entries(unique, entries)?;
            }
        }
        Ok(())
    }

    /// Works out what the writes so far mean for the entries of a constraint.
    fn unique_entries(&self, table: &Table, index: &TableIndex) -> Result<Entries, SqlError> {
        let mut entries = Entries::new();
        for (write, source) in self.writes.writes.iter().zip(&self.sources) {
            let Source::Row(of, values) = source else {
                continue;
            };
            if of.number != table.number {
                continue;
            }
            let (was_there, new) = match write {
                Write::InsertRow { value, .. } => (false, Some(value)),
                Write::ChangeRow {
                    expected, value, ..
                } => (expected.is_some(), value.as_ref()),
                // An update that is left to the shard doesn't set these columns.
                _ => continue,
            };
            // The values are those from before the first change of the row.
            if was_there && let Some((key, old)) = index.unique_entry(table, values) {
                entries.entry(key).or_default().old = Some(old);
            }
            if let Some(new) = new {
                let new = decode_row(new, table.columns.len()).expect("it was just encoded");
                if let Some((key, new)) = index.unique_entry(table, &new) {
                    let entry = entries.entry(key).or_default();
                    if let Some(unique) = &index.unique
                        && entry.new.is_some()
                    {
                        return Err(not_unique(&unique.name, &describe(unique, &new)));
                    }
                    entry.new = Some(new);
                }
            }
        }
        Ok(entries)
    }

    fn write_entries(&mut self, unique: &Unique, entries: Entries) -> Result<(), SqlError> {
        let table = &unique.entries;
        // The first columns are the values, and the others say which row has them.
        let first = table.key.len();
        // If they are gone, somebody has changed the row, and the commit fails.
        let deletion = Arc::new(Step::unconditional(table, None));
        let mut deletion_number = None;
        // No foreign key can refer to this table.
        self.writes.unreferenced.insert(table.number, Time::MAX);
        for (key, Entry { old, new }) in entries {
            let source = |row: &[Value]| Source::Unique {
                name: unique.name.clone(),
                values: describe(unique, row),
                was_free: self.expects_free.contains(&key),
            };
            let (row, step) = match (old, new) {
                (None, None) => continue,
                (Some(old), Some(new)) if old[first..] == new[first..] => continue,
                (None, Some(new)) => {
                    let source = source(&new);
                    self.writes.must_be_new.insert(self.writes.len());
                    let value = encode_row(&new);
                    self.writes.writes.push(Write::InsertRow { key, value });
                    self.sources.push(source);
                    continue;
                }
                (Some(old), None) => {
                    let next = self.next_step();
                    let number = *deletion_number.get_or_insert(next);
                    (old, (number, deletion.clone()))
                }
                // The values go from one row to another.
                (Some(_), Some(new)) => {
                    let set = (first..new.len()).map(|i| (i, Expr::Const(new[i].clone())));
                    let step = Step::unconditional(table, Some(set.collect()));
                    (new, (self.next_step(), Arc::new(step)))
                }
            };
            let (number, step) = step;
            let work = step.len().map(|len| len + step.work(&row, Some(&row)));
            if !work.is_some_and(|work| self.own.leave_to_shard(work)) {
                return Err(ledger_error(Reject::TransactionTooLarge.into()));
            }
            let source = source(&row);
            self.writes.steps.insert(number, step);
            self.writes.writes.push(Write::Update {
                key,
                steps: vec![number],
                otherwise: None,
            });
            self.sources.push(source);
        }
        Ok(())
    }

    /// Inserts the rows of an `INSERT … ON CONFLICT DO NOTHING` whose values aren't there yet, and returns them.
    /// If somebody else is faster, the commit fails.
    pub(super) fn insert_unless_there(
        &mut self,
        db: &Database,
        table: &Arc<Table>,
        on: Conflict,
        rows: &[NewRow],
    ) -> Result<Vec<Vec<Value>>, SqlError> {
        let with_key = matches!(on, Conflict::Any | Conflict::Key);
        let mut there = HashSet::new();
        if with_key {
            let keys = rows.iter().map(|row| values_of(&table.key, &row.values));
            let found = select::rows_with_keys(db, table, distinct(keys), &self.own)?;
            there.extend(found.iter().map(|row| table.row_key(row)));
            // That a row is there doesn't depend on its contents.
            self.own.take_looked_at();
        }
        let uniques = table.uniques().map(|(index, _)| index);
        let uniques: Vec<_> = uniques
            .filter(|index| on == Conflict::Any || on == Conflict::Unique(index.number))
            .collect();
        for index in &uniques {
            there.extend(self.find_unique(db, table, index, rows)?.into_keys());
        }
        let mut inserted = Vec::new();
        for row in rows {
            let entries = uniques.iter();
            let entries = entries.filter_map(|index| index.unique_entry(table, &row.values));
            let entries: Vec<_> = entries.map(|(key, _)| key).collect();
            let key = with_key.then_some(&row.key);
            if entries.iter().chain(key).any(|key| there.contains(key)) {
                continue;
            }
            there.extend(entries.iter().chain(key).cloned());
            self.expects_free.extend(entries);
            self.insert_new(table, row, on)?;
            inserted.push(row.values.clone());
        }
        Ok(inserted)
    }

    /// Inserts a row that wasn't there when `ON CONFLICT` looked.
    pub(super) fn insert_new(
        &mut self,
        table: &Arc<Table>,
        row: &NewRow,
        on: Conflict,
    ) -> Result<(), SqlError> {
        if on == Conflict::Any || on == Conflict::Key {
            return self.insert_missing(table, row, None);
        }
        let source = Source::Row(table.clone(), row.values.clone());
        self.insert_row(row.key.clone(), row.stored.clone(), source)
    }

    /// Finds which of the values in new rows are there already. Returns the primary key of the row that has
    /// them, by the key of their entry.
    pub(super) fn find_unique(
        &self,
        db: &Database,
        table: &Table,
        index: &TableIndex,
        rows: &[NewRow],
    ) -> Result<HashMap<RowKey, Vec<Value>>, SqlError> {
        let unique = index.unique.as_ref().expect("it is a unique index");
        let count = index.columns.len();
        let wanted = rows
            .iter()
            .filter_map(|row| Some(index.unique_entry(table, &row.values)?.1));
        let wanted = distinct(wanted.map(|entry| entry[..count].to_vec()));
        let nothing = OwnRows::default();
        let found = select::rows_with_keys(db, &unique.entries, wanted, &nothing)?;
        let mut there = HashMap::new();
        for mut entry in found {
            entry.pop(); // The time.
            let key = unique.entries.row_key(&entry);
            there.insert(key, entry.split_off(count));
        }
        for (key, Entry { new, .. }) in self.unique_entries(table, index)? {
            match new {
                Some(mut new) => there.insert(key, new.split_off(count)),
                None => there.remove(&key),
            };
        }
        Ok(there)
    }
}

/// The values of these columns.
pub(super) fn values_of(columns: &[usize], row: &[Value]) -> Vec<Value> {
    columns.iter().map(|index| row[*index].clone()).collect()
}

/// Leaves out keys that are the same as an earlier one.
fn distinct(keys: impl Iterator<Item = Vec<Value>>) -> Vec<Vec<Value>> {
    let mut seen = HashSet::new();
    keys.filter(|key| seen.insert(encode_row(key))).collect()
}

fn describe(unique: &Unique, entry: &[Value]) -> String {
    insert::describe_key(&unique.entries, entry)
}

pub(super) fn not_unique(name: &str, values: &str) -> SqlError {
    let message = format!(
        "duplicate key value violates unique constraint \"{name}\", because {values} is there already"
    );
    SqlError::new(code::UNIQUE, message)
}
