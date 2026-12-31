//! Gives tables, views, types and so on other names, or moves them into another schema.

use std::collections::HashMap;

use super::catalog::{Catalog, Column, Default, NewIndex, Pending, Table};
use super::enums;
use super::error::{SqlError, code};
use super::name::{Name, PUBLIC};
use super::plan::{
    Quoted, parse, parse_expression, rename_quoted, rename_types, renamed_condition,
};
use super::sequence::NewSequence;
use super::view::NewView;

/// What gets another name, by what it is called before.
#[derive(Debug, std::default::Default)]
pub(super) struct Moves {
    /// Tables, indexes, sequences and views.
    pub relations: HashMap<Name, Name>,
    pub types: HashMap<Name, Name>,
}

impl Moves {
    /// Everything that is in a schema.
    pub fn of_schema(catalog: &Catalog, from: &str, to: &str) -> Self {
        let is_there = |name: &&Name| name.schema() == from;
        let moved = |name: &Name| (name.clone(), Name::new(to, name.plain()));
        let relations = catalog.names_of_relations();
        let types = catalog.types.all().map(|made| &made.ty.definition().name);
        Self {
            relations: relations.filter(is_there).map(moved).collect(),
            types: types.filter(is_there).map(moved).collect(),
        }
    }

    fn relation(&self, name: &mut Name) {
        if let Some(new) = self.relations.get(name) {
            name.clone_from(new);
        }
    }

    /// Fails if something else has one of the new names.
    fn check(&self, catalog: &Catalog) -> Result<(), SqlError> {
        for new in self.relations.values() {
            if catalog.has(new) && !self.relations.contains_key(new) {
                let message = format!(
                    "relation \"{new}\" already exists in schema \"{}\"",
                    new.schema()
                );
                return Err(SqlError::new(code::DUPLICATE_TABLE, message));
            }
        }
        Ok(())
    }

    /// The new name of a type that stored SQL names.
    fn type_in_sql(&self, schema: Option<&str>, name: &str) -> Option<Name> {
        let name = Name::new(schema.unwrap_or(PUBLIC), name);
        self.types.get(&name).cloned()
    }

    /// `None` if it stays the same.
    fn expression(&self, sql: &str) -> Result<Option<String>, SqlError> {
        if self.types.is_empty() {
            return Ok(None);
        }
        let old = parse_expression(sql)?;
        let mut new = old.clone();
        rename_types(&mut new, |schema, name| self.type_in_sql(schema, name));
        Ok((new != old).then(|| new.to_string()))
    }

    /// The same for the query of a view.
    fn query(&self, sql: &str, keys: &HashMap<Name, Name>) -> Result<Option<String>, SqlError> {
        let old = parse(sql)?;
        let mut new = old.clone();
        rename_types(&mut new, |schema, name| self.type_in_sql(schema, name));
        rename_quoted(&mut new, |what, schema, name| {
            // Those without a schema are from before there were others, or are not there.
            let name = Name::new(schema.unwrap_or(PUBLIC), name);
            let array = || {
                let element = name.beside(name.plain().strip_prefix('_')?);
                let new = self.types.get(&element)?;
                Some(new.beside(&format!("_{}", new.plain())))
            };
            match what {
                Quoted::Relation => self
                    .relations
                    .get(&name)
                    .or_else(|| keys.get(&name))
                    .cloned(),
                Quoted::Type => self.types.get(&name).cloned().or_else(array),
            }
        });
        let is_same = new == old;
        Ok(match (is_same, &new[..]) {
            (false, [query]) => Some(query.to_string()),
            _ => None,
        })
    }

    fn table(&self, old: &Table) -> Result<Table, SqlError> {
        let mut table = old.clone();
        self.relation(&mut table.name);
        for reference in &mut table.references {
            self.relation(&mut reference.table);
        }
        for column in &mut table.columns {
            match &mut column.default {
                Some(Default::Sequence(name, _)) => self.relation(name),
                Some(Default::Computed(sql, _)) => {
                    if let Some(new) = self.expression(sql)? {
                        *sql = new;
                    }
                }
                Some(Default::Generated(generated)) => {
                    if let Some(new) = self.expression(&generated.sql)? {
                        generated.sql = new;
                    }
                    if table.name != old.name {
                        let to = Some(&table.name);
                        generated.sql = renamed_condition(&generated.sql, None, to)?;
                    }
                }
                _ => {}
            }
        }
        for check in &mut table.checks {
            if let Some(new) = self.expression(&check.sql)? {
                check.sql = new;
            }
            // The name of the table can be there too, also with its schema.
            if table.name != old.name {
                check.sql = renamed_condition(&check.sql, None, Some(&table.name))?;
            }
        }
        Ok(table)
    }

    /// The new entries of everything that has one of these names, or that knows something by one.
    pub fn apply(&self, catalog: &Catalog) -> Result<Pending, SqlError> {
        self.check(catalog)?;
        let mut pending = Pending::default();
        let mut enums = Vec::new();
        for made in catalog.types.all() {
            let old = made.ty.definition();
            if let Some(name) = self.types.get(&old.name) {
                if catalog.types.get(name).is_some() && !self.types.contains_key(name) {
                    return Err(enums::type_exists(name));
                }
                let new = old.renamed(name);
                let entry = (enums::entry_name(name), made.about.encode(new.encode()));
                pending.redefined.insert(made.entry.0, entry);
                enums.push(new.share());
            }
        }
        let renew = |columns: &mut Vec<Column>| {
            enums.iter().for_each(|new| new.renew(columns));
        };
        // The indexes of primary keys are only known by their tables.
        let mut keys = HashMap::new();
        let new_name = |old: &Name| self.relations.get(old).unwrap_or(old).clone();
        for old in catalog.all_tables() {
            let mut table = self.table(old)?;
            renew(&mut table.columns);
            let is_renamed = table.name != old.name;
            if let (true, Some(old), Some(new)) = (is_renamed, old.key_name(), table.key_name()) {
                keys.insert(old, new);
            }
            for (name, index) in catalog.indexes_of(old) {
                let new = new_name(&name);
                if is_renamed || new != name {
                    let definition = NewIndex::of(&table, &index).encode();
                    let new = ((&new).into(), definition);
                    pending.redefined.insert(index.number, new);
                }
            }
            let definition = table.encode();
            if !is_renamed && definition == old.encode() {
                continue;
            }
            if Table::decode(table.number, table.name.key(), &definition).is_none() {
                let message = format!(
                    "a CHECK, a DEFAULT or a generated column of the table \"{old}\" doesn't fit the change",
                    old = old.name
                );
                return Err(SqlError::unsupported(message));
            }
            let new = ((&table.name).into(), definition);
            pending.redefined.insert(table.number, new);
        }
        for sequence in catalog.all_sequences() {
            let name = new_name(&sequence.name);
            let owner = sequence.owner.as_ref().map(|owner| &owner.table);
            let new_owner = owner.map(new_name);
            if name == sequence.name && new_owner.as_ref() == owner {
                continue;
            }
            let mut definition = NewSequence::of(sequence);
            if let Some(owner) = &new_owner {
                definition.rename_table(owner);
            }
            let new = ((&name).into(), definition.encode());
            pending.redefined.insert(sequence.number, new);
        }
        for view in catalog.all_views() {
            let mut new = NewView::clone(&view.new);
            for read in &mut new.reads {
                self.relation(&mut read.table);
            }
            renew(&mut new.columns);
            if let Some(sql) = self.query(&new.sql, &keys)? {
                new.sql = sql;
            }
            let name = new_name(&view.name);
            if name != view.name || new.encode()? != view.new.encode()? {
                pending
                    .redefined
                    .insert(view.number, ((&name).into(), new.encode()?));
            }
        }
        Ok(pending)
    }
}
