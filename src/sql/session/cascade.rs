//! What foreign keys with `ON DELETE CASCADE` and the like do to the rows that refer to a row that goes away.

use super::*;
use crate::shard::MAX_TRANSACTION;
use crate::sql::catalog::{Action, Deferral};
use crate::sql::plan::default_value;
use crate::sql::plan::{Change, MAX_CHANGED};
use crate::sql::select::subquery::ValueSet;
use std::collections::VecDeque;

/// With more keys of several columns than this, they are looked up in several steps.
const MAX_COMPARED: usize = if cfg!(test) { 2 } else { 100 };

/// The old and the new key of a row.
type Move = (Vec<Value>, Vec<Value>);

/// What foreign keys can refer to: the primary key of a table, or one of its `UNIQUE` constraints.
#[derive(Clone)]
pub(super) struct Target {
    pub of: Arc<Table>,
    /// The one that has the values as its primary key, see [`Reference::target`].
    pub table: Arc<Table>,
    /// The same as in [`Reference::to`].
    pub to: Option<Vec<usize>>,
}

impl Target {
    pub fn key_of(table: &Arc<Table>) -> Self {
        Self {
            of: table.clone(),
            table: table.clone(),
            to: None,
        }
    }

    /// The same for what [`Catalog::target_with`] has found.
    pub fn of(catalog: &Catalog, table: &Arc<Table>) -> Option<Self> {
        let of = catalog.table(&table.name)?;
        let mut uniques = of.uniques();
        let index = uniques.find(|(index, _)| index.number == table.number);
        Some(Self {
            of: of.clone(),
            table: table.clone(),
            to: index.map(|(index, _)| index.columns.clone()),
        })
    }
}

/// The values that changed rows give up in columns with a `UNIQUE` constraint.
pub(super) fn gone_from_uniques(table: &Arc<Table>, found: &[Found]) -> Vec<Gone> {
    let uniques = table.uniques().map(|(index, unique)| {
        let mut gone = Gone {
            target: Target {
                of: table.clone(),
                table: unique.entries.clone(),
                to: Some(index.columns.clone()),
            },
            keys: Vec::new(),
            deleted: Vec::new(),
            moved: Vec::new(),
        };
        for Found { old, new, .. } in found {
            let Some((key, mut values)) = index.unique_entry(table, old) else {
                continue;
            };
            values.truncate(index.columns.len());
            // One with WHERE can leave the row out although the values are still the same.
            let stays = |new: &Vec<Value>| {
                index
                    .unique_entry(table, new)
                    .is_some_and(|(other, _)| other == key)
            };
            if new.as_ref().is_some_and(stays) {
                continue;
            }
            let new = new.as_ref().map(|new| values_of(&index.columns, new));
            match new {
                Some(new) => gone.moved.push((values.clone(), new)),
                None => gone.deleted.push(values.clone()),
            }
            gone.keys.push((key, values));
        }
        gone
    });
    uniques.collect()
}

/// The keys of a table that a statement has given up.
pub(super) struct Gone {
    pub target: Target,
    /// All of them, with their values.
    pub keys: Vec<(RowKey, Vec<Value>)>,
    /// The same without those of rows that have another key now.
    pub deleted: Vec<Vec<Value>>,
    /// Those of the others.
    pub moved: Vec<Move>,
}

/// The keys of one table that are gone after all actions.
struct AllGone {
    target: Target,
    keys: Vec<(RowKey, Vec<Value>)>,
    events: Events,
}

/// Rows of one table that foreign keys have changed at once, with what each was and has become, or `None` if it is gone.
pub(super) struct Followed {
    table: Arc<Table>,
    rows: Vec<(Vec<Value>, Option<Vec<Value>>)>,
}

/// What has happened to rows that others may refer to.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Events {
    pub has_deleted: bool,
    pub has_moved: bool,
}

impl Events {
    pub fn and(self, other: Self) -> Self {
        Self {
            has_deleted: self.has_deleted || other.has_deleted,
            has_moved: self.has_moved || other.has_moved,
        }
    }

    /// Whether no row can refer to these any more after what the foreign key does about it.
    pub fn are_followed(self, reference: &Reference) -> bool {
        let is_followed = |action| matches!(action, Action::Cascade | Action::SetNull);
        (!self.has_deleted || is_followed(reference.on_delete))
            && (!self.has_moved || is_followed(reference.on_update))
    }
}

impl Open {
    /// Changes the rows that refer to rows that are gone, as their foreign keys say, and those that refer to these.
    /// Then nothing may refer to any of them any more.
    pub(super) fn follow(&mut self, db: &Database, gone: Vec<Gone>) -> Result<(), SqlError> {
        if let Some(parts) = &mut self.parts {
            parts.gone.extend(gone);
            return Ok(());
        }
        let mut all = BTreeMap::<_, AllGone>::new();
        let mut next = VecDeque::from(gone);
        let mut count = 0;
        while let Some(gone) = next.pop_front() {
            // If a primary key refers to its own table, two rows can go on swapping their keys without an end.
            count += gone.keys.len();
            if count > MAX_CHANGED || self.writes.len() > MAX_TRANSACTION {
                return Err(ledger_error(Reject::TransactionTooLarge.into()));
            }
            self.act(db, &gone, &mut next)?;
            let of_table = all.entry(gone.target.table.number);
            let of_table = of_table.or_insert_with(|| AllGone {
                target: gone.target.clone(),
                keys: Vec::new(),
                events: Events::default(),
            });
            of_table.keys.extend(gone.keys);
            of_table.events = of_table.events.and(Events {
                has_deleted: !gone.deleted.is_empty(),
                has_moved: !gone.moved.is_empty(),
            });
        }
        for gone in all.into_values() {
            self.check_deleted(db, &gone.target, gone.keys, gone.events)?;
        }
        Ok(())
    }

    /// Does what the foreign keys to one table say, and adds what is gone because of that to `next`.
    fn act(
        &mut self,
        db: &Database,
        gone: &Gone,
        next: &mut VecDeque<Gone>,
    ) -> Result<(), SqlError> {
        let is_for_now = |r: &Reference, action: Action| {
            // Without this, a foreign key that waits would look at the end of the transaction.
            let is_strict = action == Action::Restrict && r.deferral != Deferral::Never;
            action.changes_rows() || is_strict
        };
        let has_action = |r: &Reference| is_for_now(r, r.on_delete) || is_for_now(r, r.on_update);
        let catalog = self.own.catalog(db).clone();
        let Target { of, table, to } = &gone.target;
        // Several constraints can have the same columns. An action must only happen for one of them.
        let is_about = |r: &Reference| {
            let target = r.target(of);
            r.to == *to && target.is_some_and(|target| target.number == table.number)
        };
        let referrers = || catalog.referrers(&table.name).filter(|(_, r)| is_about(r));
        if !referrers().any(|(_, r)| has_action(r)) {
            return Ok(());
        }
        let moved: Vec<_> = gone.moved.iter().map(|(old, _)| old.clone()).collect();
        for (action, keys) in [
            (
                Reference::on_delete as fn(&Reference) -> Action,
                &gone.deleted,
            ),
            (Reference::on_update, &moved),
        ] {
            if keys.is_empty() {
                continue;
            }
            // These don't wait for the others.
            for (referrer, reference) in referrers() {
                if action(reference) == Action::Restrict {
                    let columns = (referrer, &*reference.columns);
                    let found = select::find_referrer(db, columns, (table, keys), &self.own)?;
                    self.forget_looked_at();
                    if let Some(key) = found {
                        let names = (&referrer.name, &*reference.name);
                        return Err(still_referred(table, key, names));
                    }
                }
            }
            for (referrer, reference) in referrers() {
                let action = action(reference);
                if !action.changes_rows() {
                    continue;
                }
                self.check_readable(referrer)?;
                let is_deletion = std::ptr::eq(keys, &gone.deleted);
                let step = match *reference.columns {
                    [_] => keys.len(),
                    _ => MAX_COMPARED,
                };
                // All of them before any is changed, because the new key of one can be the old key of another one.
                let (mut found, mut memory) = (Vec::new(), Vec::new());
                for keys in keys.chunks(step) {
                    let (more, its_memory) = self.referring_rows(db, referrer, reference, keys)?;
                    found.extend(more);
                    memory.extend(its_memory.map(|mut memory| {
                        memory.shrink_to(usize::MAX); // There can be many that use only a little.
                        memory
                    }));
                    if found.len() > MAX_CHANGED {
                        return Err(ledger_error(Reject::TransactionTooLarge.into()));
                    }
                }
                if found.is_empty() {
                    self.forget_looked_at();
                    continue;
                }
                if !(is_deletion && action == Action::Cascade) {
                    let new_keys = &gone.moved;
                    let referrer = (referrer, reference);
                    self.set_references(db, &mut found, referrer, action, (table, new_keys))?;
                }
                if self.has_savepoints() {
                    let rows = found.iter().map(|row| (row.old.clone(), row.new.clone()));
                    self.followed.push(Followed {
                        table: referrer.clone(),
                        rows: rows.collect(),
                    });
                }
                next.extend(self.write_changes(referrer, found, vec![None])?);
            }
        }
        Ok(())
    }

    /// Does [`Self::check_now`] for the rows that a statement has changed, as they are after what foreign keys have done
    /// since, and also for those that these have changed.
    pub(super) fn check_followed(
        &mut self,
        db: &Database,
        changed: Vec<(Arc<Table>, Vec<ChangedRow>)>,
    ) -> Result<(), SqlError> {
        let mut all = BTreeMap::<_, (Arc<Table>, BTreeMap<RowKey, ChangedRow>)>::new();
        for (table, rows) in changed {
            let rows = rows.into_iter().map(|row| (table.row_key(&row.1), row));
            let rows: Vec<_> = rows.collect();
            let of_table = all.entry(table.number);
            let (_, known) = of_table.or_insert_with(|| (table, BTreeMap::new()));
            known.extend(rows);
        }
        for Followed { table, rows } in std::mem::take(&mut self.followed) {
            let of_table = all.entry(table.number);
            let (table, known) = of_table.or_insert_with(|| (table, BTreeMap::new()));
            // Two rows can have swapped their keys, so all old ones go first.
            let rows = rows.into_iter().map(|(old, new)| {
                let first = match known.remove(&table.row_key(&old)) {
                    Some((first, _)) => first,
                    None => Some(old),
                };
                (first, new)
            });
            let rows: Vec<_> = rows.collect();
            for (first, new) in rows {
                if let Some(new) = new {
                    known.insert(table.row_key(&new), (first, new));
                }
            }
        }
        for (table, rows) in all.into_values() {
            let rows: Vec<_> = rows.into_values().collect();
            self.check_now(db, &table, &rows)?;
        }
        Ok(())
    }

    /// What nobody will change because of what it was. The search at the end looks again.
    fn forget_looked_at(&mut self) {
        let looked_at = self.own.take_looked_at();
        self.pin(looked_at);
    }

    /// The rows that refer to one of these keys, and their memory.
    fn referring_rows(
        &mut self,
        db: &Database,
        table: &Arc<Table>,
        reference: &Reference,
        keys: &[Vec<Value>],
    ) -> Result<(Vec<Found>, Option<Reserved>), SqlError> {
        let column = |index: &usize| Box::new(Expr::Column(*index));
        let filter = match &*reference.columns {
            [index] => {
                let values: ValueSet = keys.iter().map(|key| key[0].clone()).collect();
                Some(Expr::InSet(column(index), Arc::new(values)))
            }
            columns => {
                let row = Expr::Row(columns.iter().map(|index| *column(index)).collect());
                let keys = keys.iter().map(|key| Value::Array(key.clone().into()));
                let set = Arc::new(ValueSet::of_rows(keys));
                Some(Expr::InSet(Box::new(row), set))
            }
        };
        let change = Change::deletion(table, filter);
        let own = &self.own;
        let (found, _, memory) = change::find(db, &change, &[], &self.started_at, own)?;
        Ok((found, memory))
    }

    /// Gives rows that refer to a key that is gone another one, or none.
    fn set_references(
        &self,
        db: &Database,
        found: &mut [Found],
        (table, reference): (&Arc<Table>, &Reference),
        action: Action,
        (other, new_keys): (&Table, &[Move]),
    ) -> Result<(), SqlError> {
        let new_keys = new_keys
            .iter()
            .map(|(old, new)| (other.key_of(old.iter()), new));
        let new_keys: HashMap<_, _> = new_keys.collect();
        for row in found {
            let mut new = row.old.clone();
            let old_key = other.key_of(reference.columns.iter().map(|index| &row.old[*index]));
            for (position, index) in reference.columns.iter().enumerate() {
                let value = match action {
                    Action::Cascade => {
                        // The other column can be a larger type of whole numbers.
                        let (from, to) = (other.key[position], *index);
                        let (from, to) = (other.columns[from].ty, table.columns[to].ty);
                        new_keys[&old_key][position].clone().cast(from, to)?
                    }
                    Action::SetDefault => {
                        let mut value = default_value(table, *index);
                        // It can be the next number of a sequence.
                        let know = |function| select::know(db, Some(&self.own), function);
                        value.fill_with(&[], &self.started_at, Some(&know));
                        value.eval(&|_| unreachable!("a default has no columns"))?
                    }
                    _ => Value::Null,
                };
                new[*index] = table.check(*index, value)?;
            }
            table.finish_row(&mut new)?;
            row.new = Some(new);
        }
        Ok(())
    }
}
