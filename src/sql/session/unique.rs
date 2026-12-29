//! `UNIQUE` constraints. Their values are rows of tables of their own, see [`Unique`], which this keeps up to date.

use super::*;
use crate::sql::catalog::{TableIndex, Unique};
use crate::sql::change::MAX_WORK;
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
        // What the statements have left to the shards doesn't count, because they could do without that.
        let mut work = 0;
        for table in tables.values() {
            for (index, unique) in table.uniques() {
                let entries = self.unique_entries(table, index)?;
                self.write_entries(unique, entries, &mut work)?;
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
                let new = decode_own(table, new);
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

    /// Notes a row as it is now. `source` says which table it is in.
    pub(super) fn put_own(&mut self, key: RowKey, row: OwnRow, source: &Source) {
        if let Source::Row(table, _) = source
            && table.uniques().next().is_some()
        {
            let old = self.own.get(&key).and_then(|own| own.value.as_deref());
            for (entry, is_new) in entry_keys(table, old)
                .map(|entry| (entry, false))
                .chain(entry_keys(table, row.value.as_deref()).map(|entry| (entry, true)))
            {
                let holders = self.holders.entry(entry).or_default();
                if is_new {
                    holders.insert(key.clone());
                } else {
                    holders.remove(&key);
                }
            }
        }
        self.own.put(key, row);
    }

    /// Makes the changes. `work` is how much of it there is for the shards, see [`MAX_WORK`].
    fn write_entries(
        &mut self,
        unique: &Unique,
        entries: Entries,
        work: &mut usize,
    ) -> Result<(), SqlError> {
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
                was_free: self.expects_free.contains_key(&key),
                version: table.version,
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
            let len = step.len().unwrap_or(usize::MAX);
            *work = work
                .saturating_add(len)
                .saturating_add(step.work(&row, Some(&row)));
            if *work > MAX_WORK {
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
        for (index, unique) in table.uniques() {
            if (on == Conflict::Any || on == Conflict::Unique(index.number))
                && let Some((key, mut entry)) = index.unique_entry(table, &row.values)
            {
                entry.truncate(index.columns.len());
                let expected = (unique.entries.clone(), entry);
                self.expects_free.insert(key, expected);
            }
        }
        if on == Conflict::Any || on == Conflict::Key {
            // If an earlier statement has written this row, that one was about whether it is there.
            if self.own.get(&row.key).is_none() {
                let expected = (table.clone(), values_of(&table.key, &row.values));
                self.expects_free.insert(row.key.clone(), expected);
            }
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
            let holder = entry.split_off(count);
            // The transaction can have deleted that row, or given it other values.
            let Some(own) = self.own.get(&row_key(table, &holder)) else {
                there.insert(key, holder);
                continue;
            };
            // It has inserted a row whose key is taken, and that would only show at the commit.
            if needed_free(&self.writes.writes[own.write]).is_some() {
                let row = self.sources[own.write].describe();
                return Err(match self.writes.must_be_new.contains(&own.write) {
                    true => row_exists(&row),
                    false => row_changed(&row),
                });
            }
        }
        for row in rows {
            let Some((key, entry)) = index.unique_entry(table, &row.values) else {
                continue;
            };
            let mut holders = self.holders.get(&key).into_iter().flatten();
            let Some(holder) = holders.next() else {
                continue;
            };
            if holders.next().is_some() {
                return Err(not_unique(&unique.name, &describe(unique, &entry)));
            }
            let own = self.own.get(holder).and_then(|own| own.value.as_deref());
            let own = own.expect("rows without a value hold nothing");
            there.insert(key, values_of(&table.key, &decode_own(table, own)));
        }
        Ok(there)
    }
}

/// The key of a write that is only possible if there is no row with it.
pub(super) fn needed_free(write: &Write) -> Option<&RowKey> {
    match write {
        Write::InsertRow { key, .. }
        | Write::ChangeRow {
            key,
            expected: None,
            ..
        } => Some(key),
        _ => None,
    }
}

/// Looks whether something is there now that `ON CONFLICT` hasn't found. If so, returns the error that makes the client
/// run it again.
pub(super) fn find_taken(
    db: &Database,
    expects_free: HashMap<RowKey, (Arc<Table>, Vec<Value>)>,
) -> Option<SqlError> {
    let mut tables = BTreeMap::new();
    for (table, key) in expects_free.into_values() {
        let (_, keys) = tables
            .entry(table.number)
            .or_insert_with(|| (table, Vec::new()));
        keys.push(key);
    }
    tables.into_values().find_map(|(table, keys)| {
        let found = select::rows_with_keys(db, &table, keys, &OwnRows::default());
        let row = found.ok()?.pop()?;
        Some(row_changed(&insert::describe_key(&table, &row)))
    })
}

/// The keys of the entries that a stored row has.
fn entry_keys(table: &Table, row: Option<&[u8]>) -> impl Iterator<Item = RowKey> {
    let row = row.map(|row| decode_own(table, row));
    let uniques = table.uniques();
    uniques.filter_map(move |(index, _)| Some(index.unique_entry(table, row.as_ref()?)?.0))
}

fn decode_own(table: &Table, row: &[u8]) -> Vec<Value> {
    table.decode_row(row).expect("it was just encoded")
}

/// The key of the row with these values of the primary key.
fn row_key(table: &Table, key: &[Value]) -> RowKey {
    let mut row = vec![Value::Null; table.columns.len()];
    for (index, value) in table.key.iter().zip(key) {
        row[*index] = value.clone();
    }
    table.row_key(&row)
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
