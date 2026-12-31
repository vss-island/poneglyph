//! `CREATE SEQUENCE`, `ALTER SEQUENCE` and what `DROP SEQUENCE` does to columns.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{KnownTable, Open, Source, article};
use crate::numbers::TableNumber;
use crate::sql::Database;
use crate::sql::catalog::{Catalog, Default, Pending, Table};
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;
use crate::sql::plan::{Restart, SequencePlan};
use crate::sql::rights::{Kind, Role};
use crate::sql::sequence::{NewSequence, Owner, Sequence, State};
use crate::sql::value::Type;

impl Open {
    /// Makes or alters a sequence. Returns `false` if nothing changes.
    pub(super) fn change_sequence(
        &mut self,
        db: &Database,
        plan: &SequencePlan,
    ) -> Result<bool, SqlError> {
        match plan.alter {
            None => self.create_sequence(db, plan),
            Some(restart) => self.alter_sequence(db, plan, restart),
        }
    }

    fn create_sequence(&mut self, db: &Database, plan: &SequencePlan) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        if catalog.has(&plan.name) {
            return match plan.is_lenient {
                true => Ok(false),
                false => Err(super::table_exists(&plan.name)),
            };
        }
        self.check_may_make(&catalog, plan.name.schema())?;
        let ty = plan.ty.unwrap_or(Type::Int8);
        let mut needs = Vec::new();
        let owner = match plan.owner.iter().flatten().next() {
            None => None,
            Some((table, column)) => {
                needs.extend(self.table(db, table)?.1);
                Some(owner(
                    &catalog,
                    &plan.name,
                    (table, column),
                    self.actor().role,
                )?)
            }
        };
        let new = NewSequence {
            owner,
            ty: Some(ty),
            options: plan.options(ty, None)?,
            about: self.first_about(&catalog, plan.name.schema(), Kind::Sequence),
        };
        self.writes.must_be_new.insert(self.writes.len());
        let source = Source::Sequence(plan.name.clone());
        self.make(db, source, new.encode(), needs)?;
        Ok(true)
    }

    fn alter_sequence(
        &mut self,
        db: &Database,
        plan: &SequencePlan,
        restart: Restart,
    ) -> Result<bool, SqlError> {
        // The commit has to notice if somebody else changes the shared one meanwhile.
        let catalog = self.own.catalog(db);
        self.own.change_tables(self.own.pending(), catalog.clone());
        let name = &plan.name;
        let Some(sequence) = catalog.sequence_named(name) else {
            if catalog.has(name) {
                let message = format!("\"{name}\" is not {}", article("sequence"));
                return Err(SqlError::new(code::WRONG_OBJECT, message));
            }
            return match plan.is_lenient {
                true => Ok(false),
                false => Err(catalog.no_table(name)),
            };
        };
        self.actor()
            .check_owner(&sequence.about.access, "sequence", name)?;
        (catalog.path).check_own(name, "alter temporary sequences")?;
        let mut new = NewSequence::of(sequence);
        let mut change = Pending::default();
        let ty = plan.ty.unwrap_or(sequence.ty);
        if new.ty.is_some() {
            new.ty = Some(ty);
        } else if ty != sequence.ty {
            let what = "a sequence with another type than its column";
            return Err(SqlError::unsupported(what).hint("Change the type of the column."));
        }
        new.options = plan.options(ty, Some((sequence.ty, sequence.options)))?;
        if let Some(of) = &plan.owner {
            let of = of.as_ref();
            let of = of.map(|(table, column)| {
                owner(&catalog, name, (table, column), sequence.about.access.owner)
            });
            let of = of.transpose()?;
            if sequence.is_of_column && of != sequence.owner {
                // From now on, the default of its old column has to say which one it is.
                if let Some((table, column)) = numbered_column(&catalog, sequence, true)? {
                    let mut table = Table::clone(&table);
                    table.columns[column].default = Some(Default::Sequence(name.clone(), None));
                    let new = ((&table.name).into(), table.encode());
                    change.redefined.insert(table.number, new);
                }
                new.ty = Some(ty);
            }
            new.owner = of;
        }
        // Other nodes may still have numbers for these. With a new version of the table, they notice that these are old.
        for table in catalog.all_tables() {
            if table.takes_numbers_from(sequence) {
                let same = ((&table.name).into(), table.encode());
                change.redefined.entry(table.number).or_insert(same);
            }
        }
        if restart == Restart::No {
            let new = (name.into(), new.encode());
            change.redefined.insert(sequence.number, new);
            return self.change_tables(db, &catalog, change);
        }
        // Like TRUNCATE, this makes a new one, so that a ROLLBACK undoes it.
        change.dropped.insert(sequence.number);
        self.writes.must_be_new.insert(self.writes.len());
        let source = Source::Sequence(name.clone());
        self.make(db, source, new.encode(), Vec::new())?;
        let catalog = self.own.catalog(db);
        self.change_tables(db, &catalog, change)?;
        if let Restart::With(number) = restart
            && let Some(numbers) = &self.own.numbers
        {
            let catalog = self.own.catalog(db);
            let sequence = catalog.sequence_named(name).expect("it was just made");
            let state = State {
                last: number,
                is_called: false,
            };
            numbers.set_number(sequence, state)?;
        }
        Ok(true)
    }
}

/// `role` is the one that the sequence belongs to.
fn owner(
    catalog: &Catalog,
    sequence: &Name,
    (table, column): (&Name, &str),
    role: Role,
) -> Result<Owner, SqlError> {
    let Some(of) = catalog.table(table) else {
        if catalog.has(table) {
            let message = format!("sequence cannot be owned by relation \"{table}\"");
            return Err(SqlError::new(code::WRONG_OBJECT, message));
        }
        return Err(catalog.no_table(table));
    };
    if of.about.access.owner != role {
        let message = "sequence must have same owner as table it is linked to";
        return Err(SqlError::new(code::NOT_POSSIBLE_NOW, message));
    }
    if table.schema() != sequence.schema() {
        let message = "sequence must be in same schema as table it is linked to";
        return Err(SqlError::new(code::NOT_POSSIBLE_NOW, message));
    }
    let index = of.column(column).ok_or_else(|| {
        let message = format!("column \"{column}\" of relation \"{table}\" does not exist");
        SqlError::new(code::NO_COLUMN, message)
    })?;
    Ok(Owner {
        table: table.clone(),
        column: index,
    })
}

/// The column whose default is the next number of the sequence that was made together with it.
fn numbered_column(
    catalog: &Catalog,
    sequence: &Arc<Sequence>,
    is_moved: bool,
) -> Result<Option<(Arc<Table>, usize)>, SqlError> {
    let Some(Owner { table, column }) = sequence.owner.as_ref().filter(|_| sequence.is_of_column)
    else {
        return Ok(None);
    };
    let of = catalog.table(table).expect("it has the sequence");
    if of.sequence_of(*column) != Some(sequence) {
        return Ok(None);
    }
    if of.columns[*column].identity().is_some() {
        return Err(match is_moved {
            true => SqlError::unsupported("another owner for the sequence of an identity column"),
            false => {
                let message = format!(
                    "cannot drop sequence {} because column {} of table {table} requires it",
                    sequence.name, of.columns[*column].name
                );
                SqlError::new(code::NEEDED, message)
            }
        });
    }
    let has_it = matches!(of.columns[*column].default, Some(Default::Number(_)));
    Ok(has_it.then(|| (of.clone(), *column)))
}

/// What `DROP SEQUENCE` does to the column that the sequence was made for. `tables` are those that change.
pub(super) fn drop_from_column(
    catalog: &Catalog,
    sequence: &Arc<Sequence>,
    cascade: bool,
    tables: &mut BTreeMap<TableNumber, Table>,
) -> Result<(), SqlError> {
    let Some((table, column)) = numbered_column(catalog, sequence, false)? else {
        return Ok(());
    };
    if !cascade {
        return Err(is_needed(&sequence.name, &table.name));
    }
    let table = tables
        .entry(table.number)
        .or_insert_with(|| Table::clone(&table));
    table.columns[column].default = None;
    Ok(())
}

/// The sequences that a new table gets defaults from, as far as the transaction doesn't make them itself.
pub(super) fn needed_sequences(
    catalog: &Catalog,
    table: &Table,
) -> Result<Vec<KnownTable>, SqlError> {
    let mut needed = Vec::new();
    for column in &table.columns {
        if let Some(Default::Sequence(name, _)) = &column.default {
            let sequence = catalog.sequence_named(name);
            let sequence = sequence.ok_or_else(|| match catalog.has(name) {
                true => {
                    let message = format!("\"{name}\" is not {}", article("sequence"));
                    SqlError::new(code::WRONG_OBJECT, message)
                }
                false => SqlError::no_table(name),
            })?;
            if !sequence.is_new {
                needed.push((sequence.number, sequence.version));
            }
        }
    }
    Ok(needed)
}

/// Fails if a column gets its numbers from a sequence that isn't there any more.
pub(super) fn check_defaults(before: &Catalog, after: &Catalog) -> Result<(), SqlError> {
    for table in after.all_tables() {
        for column in &table.columns {
            if let Some(Default::Sequence(name, None)) = &column.default {
                return Err(match before.has_sequence(name) {
                    true => is_needed(name, &table.name),
                    false => SqlError::no_table(name),
                });
            }
        }
    }
    Ok(())
}

fn is_needed(sequence: &Name, table: &Name) -> SqlError {
    let (sequence, table) = (sequence.full(), table.full());
    let message = format!("cannot drop sequence {sequence} because other objects depend on it");
    SqlError::new(code::NEEDED, message).hint(format!(
        "A default of table {table} depends on it. Use CASCADE to drop the default too."
    ))
}
