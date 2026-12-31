//! `UNIQUE` constraints. Their values are rows of tables of their own, see [`Unique`], which this keeps up to date.
//!
//! # Tables with rows
//!
//! If a constraint is added to a table that has rows, the first step is that everybody knows it. From then on, whoever
//! writes a row also writes its entry. [`Session::fill_unique`] gives the others theirs, some rows at a time, each time in
//! one transaction that depends on the values of these rows. Whoever changes a row that may have no entry yet has to
//! look. The commit then depends on what was found, also if that is nothing. So every entry is right at any time,
//! and once the last row has been filled in, none is missing.

use super::*;
use crate::looks::Look;
use crate::sql::catalog::{TableIndex, Unique};
use crate::sql::change::MAX_WORK;
use crate::sql::insert::NewRow;
use crate::sql::plan::Conflict;
use crate::types::ShardId;

/// What a transaction does to the row that a `UNIQUE` constraint has for certain values.
#[derive(Default)]
struct Entry {
    /// As it was before, or would have been, for each row that had the values and that the transaction changes. More
    /// than one row can only have them if the constraint isn't filled yet.
    old: Vec<Vec<Value>>,
    /// As it is afterwards.
    new: Option<Vec<Value>>,
}

/// The changes of the entries of a constraint by their keys.
type Entries = BTreeMap<RowKey, Entry>;

/// Which entries a constraint has for certain values, if not all of its rows have theirs: the primary key of the row
/// that has the values, and the posting time of the entry.
type There = HashMap<RowKey, (Vec<Value>, Time)>;

/// How many rows get their entries in one transaction. If others change the rows meanwhile, it goes on with the next
/// number.
const FILLED_AT_ONCE: [usize; 3] = [1_000, 50, 1];

impl Open {
    /// Changes the entries of all rows with new values for `UNIQUE` columns. Must be called before the commit.
    pub(super) fn keep_unique_values(&mut self, db: &Database) -> Result<(), SqlError> {
        let mut tables = BTreeMap::new();
        for source in self.sources.iter() {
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
                let mut entries = self.unique_entries(table, (index, unique))?;
                if !unique.is_filled {
                    block_in_place(|| self.write_first_entries(db, unique, &mut entries))?;
                }
                self.write_entries((index, unique), entries, &mut work)?;
            }
        }
        Ok(())
    }

    /// Works out what the writes so far mean for the entries of a constraint.
    fn unique_entries(
        &self,
        table: &Table,
        (index, unique): (&TableIndex, &Unique),
    ) -> Result<Entries, SqlError> {
        let mut entries = Entries::new();
        for (write, source) in self.writes.writes.iter().zip(self.sources.iter()) {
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
            let old = was_there.then(|| index.unique_entry(table, values));
            // A later statement can have written a row that is too new for `table`, if somebody has altered it since.
            let new = new.map(|new| table.decode_row(new).ok_or_else(tables_changed));
            let new = new.transpose()?;
            let new = new.map(|new| index.unique_entry(table, &new));
            let (old, new) = (old.flatten(), new.flatten());
            if !unique.is_filled && old == new {
                // It may have no entry, and others may have the same values. This changes neither.
                continue;
            }
            if let Some((key, old)) = old {
                entries.entry(key).or_default().old.push(old);
            }
            if let Some((key, new)) = new {
                let entry = entries.entry(key).or_default();
                if entry.new.is_some() {
                    return Err(not_unique(&unique.name, &describe(unique, &new)));
                }
                entry.new = Some(new);
            }
        }
        Ok(entries)
    }

    /// Notes a row as it is now. `source` says which table it is in.
    pub(super) fn put_own(&mut self, key: RowKey, row: OwnRow, source: &Source) {
        if let Some(parts) = &mut self.parts {
            parts.written.insert(key.clone());
        }
        if let Source::Row(table, _) = source
            && table.uniques().next().is_some()
        {
            let old = self.own.get(&key).and_then(|own| own.value.as_deref());
            for (entry, is_new) in entry_keys(table, old)
                .map(|entry| (entry, false))
                .chain(entry_keys(table, row.value.as_deref()).map(|entry| (entry, true)))
            {
                if is_new {
                    self.holders.add(entry, key.clone());
                } else {
                    self.holders.remove(entry, &key);
                }
            }
        }
        if let Source::Row(table, _) = source
            && !table.is_new
            && let Some(Source::Row(of, _)) = self.sources.get(row.write)
            && of.version != table.version
        {
            self.mixed = Some(table.clone());
        }
        // The commit has to know which constraints a new table had when the row was written last.
        if let Source::Row(table, _) = source
            && table.is_new
            && let Some(Source::Row(of, _)) = self.sources.get_mut(row.write)
        {
            *of = table.clone();
        }
        self.own.put(key, row);
    }

    /// Makes those changes that are about an earlier entry, for a constraint that isn't filled yet. So that entry can
    /// be missing. Leaves the others in `entries`.
    ///
    /// Whoever fills it can't have done so with the row as it was, or this commit fails. That also goes for
    /// an entry that is only made after this has looked.
    fn write_first_entries(
        &mut self,
        db: &Database,
        unique: &Unique,
        entries: &mut Entries,
    ) -> Result<(), SqlError> {
        let table = &unique.entries;
        let first = table.key.len();
        let all = std::mem::take(entries).into_iter();
        let (changed, others): (Vec<_>, Vec<_>) = all.partition(|(_, e)| !e.old.is_empty());
        entries.extend(others);
        let old = changed.iter().map(|(_, entry)| &entry.old[0]);
        let there = find_entries(db, unique, old.map(|old| old[..first].to_vec()))?;
        // As in `write_entries`.
        let unreferenced = &mut self.writes.unreferenced;
        unreferenced.entry(table.number).or_insert(Time::MAX);
        for (key, entry) in changed {
            let found = there.get(&key);
            let source = Source::Unique {
                name: unique.name.clone(),
                values: describe(unique, &entry.old[0]),
                // If something is there by now, the transaction has to look again.
                was_free: found.is_none(),
                version: table.version,
            };
            let value = entry.new.map(|new| encode_row(&new));
            // Any of the rows can be the one that has the entry.
            let is_old = |holder: &[Value]| entry.old.iter().any(|old| *holder == old[first..]);
            let write = match (found, value) {
                (Some((holder, at)), value) if is_old(holder) => Write::ChangeRow {
                    key,
                    expected: Some(*at),
                    value,
                },
                // A row that stays has the same value. So the constraint can't become valid, unless that one goes too.
                (Some((_, at)), None) => Write::Unchanged { key, version: *at },
                (None, None) => Write::ChangeRow {
                    key,
                    expected: None,
                    value: None,
                },
                (_, Some(value)) => {
                    self.writes.must_be_new.insert(self.writes.len());
                    Write::InsertRow { key, value }
                }
            };
            self.writes.writes.push(write);
            self.sources.push(source);
        }
        Ok(())
    }

    /// Makes the changes. `work` is how much of it there is for the shards, see [`MAX_WORK`].
    fn write_entries(
        &mut self,
        (index, unique): (&TableIndex, &Unique),
        entries: Entries,
        work: &mut usize,
    ) -> Result<(), SqlError> {
        let table = &unique.entries;
        // The first columns are the values, and the others say which row has them.
        let first = table.key.len();
        // If they are gone, somebody has changed the row, and the commit fails.
        let deletion = Arc::new(Step::unconditional(table, None));
        let mut deletion_number = None;
        // Whoever has changed the rows has looked for others that refer to these values. All of them were written for
        // the same constraints, see `Open::table_with_two_versions`.
        let frees = entries
            .values()
            .any(|e| !e.old.is_empty() && e.new.is_none());
        let unreferenced = &mut self.writes.unreferenced;
        unreferenced.entry(table.number).or_insert_with(|| {
            // No foreign key can refer to values that only some rows keep apart.
            debug_assert!(
                !frees || index.only.is_some(),
                "nobody has looked for rows that refer to {}",
                unique.name
            );
            Time::MAX
        });
        for (key, Entry { mut old, new }) in entries {
            let source = |row: &[Value]| Source::Unique {
                name: unique.name.clone(),
                values: describe(unique, row),
                was_free: self.expects_free.contains_key(&key),
                version: table.version,
            };
            let (row, step) = match (old.pop(), new) {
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
            inserted.push(row.values.to_vec());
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
                let expected = (unique.entries.clone(), entry.into());
                self.expects_free.insert(key, expected);
            }
        }
        if on == Conflict::Any || on == Conflict::Key {
            // If an earlier statement has written this row, that one was about whether it is there.
            if self.own.get(&row.key).is_none() {
                let expected = (table.clone(), values_of(&table.key, &row.values).into());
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
            let posted_at = entry.pop();
            let key = unique.entries.row_key(&entry);
            let holder = entry.split_off(count);
            // The transaction can have deleted that row, or given it other values.
            let Some(own) = self.own.get(&row_key(table, &holder)) else {
                if let (Some(looks), Some(pin)) = (&self.own.looks, &self.own.as_of) {
                    // All else is read as of one time. If this one is from later, both don't fit together, and nobody would check
                    // that if the transaction writes nothing.
                    let time = Value::Int(pin.time().get() as i64);
                    if posted_at.is_none_or(|at| at.order(&time).is_gt()) {
                        return Err(read_changed());
                    }
                    looks.add(key.shard(db.ledger.shard_count()), [Look::Row(key.clone())]);
                }
                there.insert(key, holder);
                continue;
            };
            // It has inserted a row whose key is taken, and that would only show at the commit.
            if needed_free(&self.writes.writes[own.write]).is_some() {
                let row = self.sources[own.write].describe();
                return Err(match self.writes.must_be_new.contains(own.write) {
                    true => row_exists(&row),
                    false => row_changed(&row),
                });
            }
        }
        for row in rows {
            let Some((key, entry)) = index.unique_entry(table, &row.values) else {
                continue;
            };
            let mut holders = self.holders.of(&key);
            let Some(holder) = holders.next() else {
                continue;
            };
            if holders.next().is_some() {
                return Err(not_unique(&unique.name, &describe(unique, &entry)));
            }
            let own = self.own.get(holder).and_then(|own| own.value.as_deref());
            let own = own.expect("rows without a value hold nothing");
            let holder = values_of(&table.key, &decode_own(table, own));
            there.insert(key.clone(), holder);
        }
        Ok(there)
    }
}

/// Checks that otherwise only the commit makes. An application with a savepoint wants to know now, while it can still go
/// back and do something else.
impl Open {
    /// Looks whether the rows that a statement has just written go with those that are there now. Each comes with what
    /// it was before, if it isn't new. This finds some errors early, but the commit still checks everything.
    pub(super) fn check_now(
        &self,
        db: &Database,
        table: &Arc<Table>,
        rows: &[ChangedRow],
    ) -> Result<(), SqlError> {
        // Not those that the transaction has found or freed itself.
        let must_be_free = |row: &Vec<Value>| {
            let own = self.own.get(&table.row_key(row));
            own.is_some_and(|own| needed_free(&self.writes.writes[own.write]).is_some())
        };
        let new = rows.iter().map(|(_, new)| new);
        let keys = distinct(
            new.filter(|row| must_be_free(row))
                .map(|row| values_of(&table.key, row)),
        );
        let nothing = OwnRows::default();
        if let Some(row) = select::rows_with_keys(db, table, keys, &nothing)?.first() {
            let error = match self.expects_free.contains_key(&table.row_key(row)) {
                true => row_changed,
                false => row_exists,
            };
            return Err(error(&insert::describe_key(table, row)));
        }
        for (index, unique) in table.uniques() {
            let entries = rows.iter().filter_map(|(old, new)| {
                let (key, entry) = index.unique_entry(table, new)?;
                let old = old.as_ref().and_then(|old| index.unique_entry(table, old));
                old.is_none_or(|(old, _)| old != key)
                    .then_some((key, entry))
            });
            let entries: BTreeMap<_, _> = entries.collect();
            let count = index.columns.len();
            let values = entries.values().map(|entry| entry[..count].to_vec());
            let there = find_entries(db, unique, values)?;
            for (key, entry) in &entries {
                let holders = self.holders.len_of(key);
                // A row that the transaction has written is among the holders if it still has the values.
                let is_taken = there
                    .get(key)
                    .is_some_and(|(row, _)| self.own.get(&row_key(table, row)).is_none());
                // `ON CONFLICT` hasn't found it, so somebody else was faster. It will the next time.
                if holders <= 1 && is_taken && self.expects_free.contains_key(key) {
                    return Err(row_changed(&describe(unique, entry)));
                }
                if holders > 1 || is_taken {
                    return Err(not_unique(&unique.name, &describe(unique, entry)));
                }
            }
        }
        self.check_references_now(db, table, rows, |_| true)
    }

    /// The same only for foreign keys, and only for those that don't wait and that `matters` is true for.
    pub(super) fn check_references_now(
        &self,
        db: &Database,
        table: &Arc<Table>,
        rows: &[ChangedRow],
        matters: impl Fn(&Reference) -> bool,
    ) -> Result<(), SqlError> {
        let catalog = self.own.catalog(db);
        for reference in &table.references {
            if self.deferred.waits(table, reference) || !matters(reference) {
                continue;
            }
            // If it is gone, the commit fails.
            let Some(of) = catalog.table(&reference.table) else {
                continue;
            };
            let other = reference.target(of).ok_or_else(tables_changed)?;
            let mut wanted = BTreeMap::new();
            for (old, new) in rows {
                let old = old.as_ref();
                let old = old.and_then(|old| Table::referred(reference, other, old));
                match Table::referred(reference, other, new) {
                    Some(key) if old.as_ref() != Some(&key) => {
                        wanted.insert(key, values_of(&reference.columns, new));
                    }
                    _ => {}
                }
            }
            // Those of the transaction itself are there, unless it has deleted them. A search would note that it has
            // looked at them, and the commit would depend on what is in them.
            let is_own = |key: &RowKey| match reference.to {
                None => self.own.get(key).is_some_and(|own| own.value.is_some()),
                Some(_) => self.holders.len_of(key) > 0,
            };
            wanted.retain(|key, _| !is_own(key));
            let values = wanted.values().cloned().collect();
            // A row that is there now is enough, also with `REPEATABLE READ`.
            for row in select::present_rows_with_keys(db, other, values, &self.own)? {
                // An entry says which row has the values. If the transaction has changed that one, it has them no more.
                let holder = reference.to.as_ref();
                let holder =
                    holder.map(|_| row_key(of, &row[other.key.len()..other.columns.len()]));
                if holder.is_none_or(|key| self.own.get(&key).is_none()) {
                    wanted.remove(&other.row_key(&row));
                }
            }
            if let Some(key) = wanted.into_values().next() {
                let row = insert::describe_key(other, &row_with(other, &key));
                return Err(row_missing(&row, &(table.clone(), reference.name.clone())));
            }
        }
        Ok(())
    }
}

impl Session {
    /// Gives all rows of a table their entries in a `UNIQUE` constraint, while others go on writing. All of these must
    /// know the constraint. Returns `false` if two rows have the same values.
    pub(super) async fn fill_unique(
        &mut self,
        table: TableNumber,
        constraint: &Constraint,
    ) -> Result<bool, SqlError> {
        for shard in self.db.ledger.shard_count().shards() {
            let mut start = Vec::new();
            let mut tries = 0;
            let mut started = Instant::now();
            loop {
                let count = *FILLED_AT_ONCE.get(tries).unwrap_or(&1);
                let place = (shard, start.clone());
                match self.fill_some(table, constraint, place, count).await {
                    Ok(Filled::UpTo(key)) => {
                        start = key;
                        start.push(0);
                        (tries, started) = (0, Instant::now());
                    }
                    Ok(Filled::All) => break,
                    Ok(Filled::Twice) => return Ok(false),
                    // Somebody has changed the rows or the table, or the rows are large.
                    Err(e)
                        if [code::SERIALIZATION, code::NO_TABLE, code::TOO_LARGE]
                            .contains(&&*e.code)
                            && started.elapsed() < MAX_RETRY
                            && self.still_has(table, constraint) =>
                    {
                        tries += 1;
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(true)
    }

    /// Whether the constraint is still there. Another client can have dropped it, or emptied the table.
    fn still_has(&self, table: TableNumber, constraint: &Constraint) -> bool {
        let newest = self.newest(table);
        newest.is_ok_and(|table| table.is_some_and(|table| constraint.unique(&table).is_some()))
    }

    /// Does this for the next rows on a shard, beginning with a key.
    async fn fill_some(
        &mut self,
        number: TableNumber,
        constraint: &Constraint,
        place: (ShardId, Vec<u8>),
        count: usize,
    ) -> Result<Filled, SqlError> {
        let table = self.newest(number)?.ok_or_else(tables_changed)?;
        let (index, unique) = constraint.unique(&table).ok_or_else(tables_changed)?;
        let first = index.columns.len();
        let columns = [&index.columns[..], &table.key].concat();
        let is_twice = |values: &[Value]| {
            block_in_place(|| select::is_there_twice(&self.db, &table, index, values))
        };
        let (rows, there) = block_in_place(|| {
            let rows = select::next_rows(&self.db, &table, place, (&columns, index), count)?;
            let values = rows.iter().map(|row| row[..first].to_vec());
            let there = find_entries(&self.db, unique, values)?;
            Ok::<_, SqlError>((rows, there))
        })?;
        let last = rows.last().filter(|_| rows.len() == count);
        let last = last.map(|row| table.row_key(&row_with(&table, &row[first..])).key);
        let mut open = Open::new(false, &self.numbers);
        let mut filled = HashSet::new();
        for mut entry in rows {
            let Some(Value::Int(at)) = entry.pop() else {
                unreachable!("the last one is the posting time");
            };
            let version = Time::new(at as u64);
            let entry_key = unique.entries.row_key(&entry);
            let holder = there.get(&entry_key).map(|(holder, _)| holder);
            if holder.is_some_and(|holder| *holder == entry[first..]) {
                continue;
            }
            if holder.is_some() || !filled.insert(entry_key.clone()) {
                return match is_twice(&entry[..first])? {
                    true => Ok(Filled::Twice),
                    // One of them has changed in the meantime.
                    false => Err(row_changed(&describe(unique, &entry))),
                };
            }
            let row = row_with(&table, &entry[first..]);
            let key = table.row_key(&row);
            let guard = if count == FILLED_AT_ONCE[0] {
                Write::Unchanged { key, version }
            } else {
                // Others can add to the row all the time, which doesn't matter here.
                let step = Step::nothing_if(&table, index, &entry[..first]);
                let number = open.next_step();
                open.writes.steps.insert(number, Arc::new(step));
                Write::Update {
                    key,
                    steps: vec![number],
                    otherwise: None,
                }
            };
            open.writes.writes.push(guard);
            open.sources.push(Source::Row(table.clone(), row.into()));
            open.writes.must_be_new.insert(open.writes.len());
            open.writes.writes.push(Write::InsertRow {
                key: entry_key,
                value: encode_row(&entry),
            });
            open.sources.push(Source::Unique {
                name: unique.name.clone(),
                values: describe(unique, &entry),
                was_free: true,
                version: unique.entries.version,
            });
        }
        self.transaction = Some(open);
        self.commit().await?;
        Ok(last.map_or(Filled::All, |key| Filled::UpTo(key.to_vec())))
    }
}

/// How far a constraint is filled on a shard.
enum Filled {
    /// The key of the last row that has its entry.
    UpTo(Vec<u8>),
    All,
    /// Two rows have the same values.
    Twice,
}

fn find_entries(
    db: &Database,
    unique: &Unique,
    values: impl Iterator<Item = Vec<Value>>,
) -> Result<There, SqlError> {
    let table = &unique.entries;
    let found = select::rows_with_keys(db, table, distinct(values), &OwnRows::default())?;
    let found = found.into_iter().map(|mut entry| {
        let Some(Value::Int(at)) = entry.pop() else {
            unreachable!("the last one is the posting time");
        };
        let key = table.row_key(&entry);
        let holder = entry.split_off(table.key.len());
        (key, (holder, Time::new(at as u64)))
    });
    Ok(found.collect())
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
    expects_free: HashMap<RowKey, (Arc<Table>, Arc<[Value]>)>,
) -> Option<SqlError> {
    let mut tables = BTreeMap::new();
    for (table, key) in expects_free.into_values() {
        let (_, keys) = tables
            .entry(table.number)
            .or_insert_with(|| (table, Vec::new()));
        keys.push(key.to_vec());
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
    table.row_key(&row_with(table, key))
}

/// A row with these values of the primary key, and nothing else.
fn row_with(table: &Table, key: &[Value]) -> Vec<Value> {
    let mut row = vec![Value::Null; table.columns.len()];
    for (index, value) in table.key.iter().zip(key) {
        row[*index] = value.clone();
    }
    row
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

fn describe(unique: &Unique, entry: &[Value]) -> NamedRow {
    insert::describe_key(&unique.entries, entry)
}

pub(super) fn not_unique(name: &Name, values: &NamedRow) -> SqlError {
    let message = format!(
        "duplicate key value violates unique constraint \"{name}\", because {values} is there already"
    );
    SqlError::new(code::UNIQUE, message).about(values)
}
