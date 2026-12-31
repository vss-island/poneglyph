//! Running `CREATE SCHEMA`, `ALTER SCHEMA` and `DROP SCHEMA`, and moving things from one schema into another.

use std::collections::BTreeSet;

use super::{KnownTable, Open, Session, Source};
use crate::sql::Database;
use crate::sql::about::About;
use crate::sql::catalog::{Catalog, DATABASE_NAME, Pending};
use crate::sql::enums::no_type;
use crate::sql::error::{SqlError, code};
use crate::sql::moves::Moves;
use crate::sql::name::{Name, PUBLIC, TEMPORARY, is_temporary};
use crate::sql::plan::{DropKind, DropPlan, Only, SchemaPlan, check_new_schema, names_in_quotes};
use crate::sql::rights::{Access, Common, Kind, Rights};
use crate::sql::schema::{Schema, no_schema};
use crate::sql::system::SchemaTable;
use crate::sql::view::View;

impl Session {
    pub(super) async fn change_schemas(&mut self, plan: &SchemaPlan) -> Result<(), SqlError> {
        self.change_tables(plan.tag(), |open, db| match plan {
            SchemaPlan::Create {
                name,
                owner,
                if_not_exists,
            } => {
                let catalog = open.own.catalog(db);
                open.check_may_make_schemas(&catalog)?;
                let owner = match owner {
                    Some(owner) => open.name_of_role(owner),
                    None => open.actor().name.clone(),
                };
                let role = open.may_give_to(&catalog, &owner)?;
                let name = name.as_ref().unwrap_or(&owner);
                // It can be the name of a role, which can be longer.
                check_new_schema(name)?;
                if exists(&catalog, name) {
                    return match if_not_exists {
                        true => Ok(false),
                        false => Err(schema_exists(name)),
                    };
                }
                let access = catalog.common.first(role, 0, Kind::Schema);
                open.make_schema(db, name, &About::of(access))?;
                Ok(true)
            }
            SchemaPlan::Rename { name, to } => open.rename_schema(db, name, to),
            SchemaPlan::SetOwner { name, to } => {
                let catalog = open.own.catalog(db);
                let access = own_schema(&catalog, name)?;
                open.actor().check_owner(access, "schema", name)?;
                let to = open.may_give_to(&catalog, &open.name_of_role(to))?;
                open.check_may_make_schemas(&catalog)?;
                if access.owner == to {
                    return Ok(false);
                }
                open.change_schema(db, &catalog, name, |about| about.access.set_owner(to))
            }
            SchemaPlan::Drop {
                names,
                if_exists,
                cascade,
            } => open.drop_schemas(db, names, *if_exists, *cascade),
        })
        .await
    }
}

pub(super) fn exists(catalog: &Catalog, name: &str) -> bool {
    SchemaTable::is_schema(name) || catalog.schema(name).is_ok()
}

pub(super) fn schema_exists(name: &str) -> SqlError {
    let message = format!("schema \"{name}\" already exists");
    SqlError::new(code::DUPLICATE_SCHEMA, message)
}

/// One that a user can change.
pub(super) fn own_schema<'a>(catalog: &'a Catalog, name: &str) -> Result<&'a Access, SqlError> {
    match SchemaTable::is_schema(name) {
        true => {
            let message = format!("permission denied: \"{name}\" is a system schema");
            Err(SqlError::new(code::DENIED, message))
        }
        false => catalog.schema(name),
    }
}

impl Open {
    fn check_may_make_schemas(&self, catalog: &Catalog) -> Result<(), SqlError> {
        let access = &catalog.common.database;
        let (kind, right) = (Kind::Database, Rights::CREATE);
        self.actor()
            .check(access, kind, right, "database", DATABASE_NAME)
    }

    pub(super) fn make_schema(
        &mut self,
        db: &Database,
        name: &str,
        about: &About,
    ) -> Result<(), SqlError> {
        if name == PUBLIC {
            let catalog = self.own.catalog(db);
            let mut common = catalog.common.clone();
            common.set_schema(Some(about));
            self.keep_common(db, &catalog, &common)?;
            return Ok(());
        }
        self.writes.must_be_new.insert(self.writes.len());
        self.make(
            db,
            Source::Schema(name.into()),
            Schema::encode(about),
            vec![],
        )
    }

    /// Changes what is known about a schema.
    pub(super) fn change_schema(
        &mut self,
        db: &Database,
        catalog: &Catalog,
        name: &str,
        change: impl FnOnce(&mut About),
    ) -> Result<bool, SqlError> {
        if let Some(schema) = catalog.schemas.get(name) {
            let pending = Pending {
                redefined: [schema.with(name, change)].into(),
                ..Pending::default()
            };
            return self.change_tables(db, catalog, pending);
        }
        let mut common = catalog.common.clone();
        let mut about = common.about_schema().ok_or_else(|| no_schema(name))?;
        change(&mut about);
        common.set_schema(Some(&about));
        self.keep_common(db, catalog, &common)
    }

    fn rename_schema(&mut self, db: &Database, name: &str, to: &str) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let access = own_schema(&catalog, name)?;
        if is_temporary(name) {
            let message = format!("permission denied: \"{name}\" has temporary tables");
            return Err(SqlError::new(code::DENIED, message));
        }
        if exists(&catalog, to) {
            return Err(schema_exists(to));
        }
        self.actor().check_owner(access, "schema", name)?;
        self.check_may_make_schemas(&catalog)?;
        let mut pending = Moves::of_schema(&catalog, name, to).apply(&catalog)?;
        if to == PUBLIC || name == PUBLIC {
            // One of them has an entry of its own, and the other one hasn't.
            let about = match catalog.schemas.get(name) {
                Some(schema) => About::clone(&schema.about),
                None => (catalog.common.about_schema()).ok_or_else(|| no_schema(name))?,
            };
            self.make_schema(db, to, &about)?;
            let catalog = self.own.catalog(db);
            self.change_tables(db, &catalog, pending)?;
            self.deferred.move_named(name, to, |_| true);
            let catalog = self.own.catalog(db);
            let (old, new) = (catalog.schema_oid(name)?, catalog.schema_oid(to)?);
            let mut common = catalog.common.clone();
            let defaults = std::mem::take(&mut common.defaults).into_iter();
            let moved = defaults.map(|((role, schema, kind), acl)| {
                let schema = schema.map(|oid| if oid == old { new } else { oid });
                ((role, schema, kind), acl)
            });
            common.defaults = moved.collect();
            self.keep_common(db, &catalog, &common)?;
            self.forget_schema(db, name)?;
            return Ok(true);
        }
        let schema = catalog.schemas.get(name).ok_or_else(|| no_schema(name))?;
        pending.redefined.extend([schema.with(to, |_| {})]);
        self.deferred.move_named(name, to, |_| true);
        self.change_tables(db, &catalog, pending)
    }

    /// Drops a schema with nothing in it.
    fn forget_schema(&mut self, db: &Database, name: &str) -> Result<(), SqlError> {
        let catalog = self.own.catalog(db);
        let oid = catalog.schema_oid(name)?;
        let mut common = Common::clone(&catalog.common);
        common
            .defaults
            .retain(|(_, schema, _), _| *schema != Some(oid));
        if name == PUBLIC {
            common.set_schema(None);
        }
        self.keep_common(db, &catalog, &common)?;
        if let Some(schema) = catalog.schemas.get(name) {
            let pending = Pending {
                dropped: [schema.entry.0].into(),
                ..Pending::default()
            };
            let catalog = self.own.catalog(db);
            self.change_tables(db, &catalog, pending)?;
        }
        Ok(())
    }

    /// Returns `false` if there is nothing to drop.
    fn drop_schemas(
        &mut self,
        db: &Database,
        names: &[String],
        if_exists: bool,
        cascade: bool,
    ) -> Result<bool, SqlError> {
        let mut dropped = BTreeSet::new();
        let catalog = self.own.catalog(db);
        for name in names {
            match own_schema(&catalog, name) {
                Err(e) if e.code == code::NO_SCHEMA && if_exists => continue,
                access => self.actor().check_owner(access?, "schema", name)?,
            }
            dropped.insert(name.as_str());
        }
        self.drop_named_schemas(db, &dropped, if_exists, cascade)
    }

    /// Drops everything in a schema, and the schema too.
    pub(super) fn drop_all_in(&mut self, db: &Database, name: &str) -> Result<bool, SqlError> {
        match self.own.catalog(db).schemas.contains_key(name) {
            true => self.drop_named_schemas(db, &BTreeSet::from([name]), true, true),
            false => Ok(false),
        }
    }

    fn drop_named_schemas(
        &mut self,
        db: &Database,
        dropped: &BTreeSet<&str>,
        if_exists: bool,
        cascade: bool,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let is_there = |name: &Name| dropped.contains(name.schema());
        if !cascade {
            let relations = catalog.names_of_relations().map(|name| ("relation", name));
            let types = catalog.types.all();
            let types = types.map(|made| ("type", &made.ty.definition().name));
            if let Some((what, name)) = relations.chain(types).find(|(_, name)| is_there(name)) {
                let schema = name.schema();
                let message =
                    format!("cannot drop schema {schema} because other objects depend on it");
                let hint = format!(
                    "The {what} {name} is in it. Use DROP ... CASCADE to drop the dependent objects too."
                );
                return Err(SqlError::new(code::NEEDED, message).hint(hint));
            }
        }
        // Whoever has the schema may drop what is in it, whoever has made that.
        for kind in [DropKind::View, DropKind::Table, DropKind::Sequence] {
            let catalog = self.own.catalog(db);
            let names: Vec<Name> = match kind {
                DropKind::View => {
                    // Also those elsewhere that name something of the schemas only in quotes.
                    let quotes = |view: &View| {
                        names_in_quotes(&view.new.sql).is_ok_and(|n| n.iter().any(is_there))
                    };
                    let views = catalog.all_views();
                    let views = views.filter(|view| is_there(&view.name) || quotes(view));
                    views.map(|view| view.name.clone()).collect()
                }
                DropKind::Table => catalog.all_tables().map(|t| t.name.clone()).collect(),
                _ => catalog.all_sequences().map(|s| s.name.clone()).collect(),
            };
            let is_dropped = |name: &Name| kind == DropKind::View || is_there(name);
            let names: Vec<_> = names.into_iter().filter(is_dropped).collect();
            if !names.is_empty() {
                let drop = DropPlan {
                    kind,
                    names,
                    if_exists,
                    cascade,
                };
                self.drop_tables(db, &drop, false)?;
            }
        }
        let catalog = self.own.catalog(db);
        let types = catalog.types.all();
        let types = types.map(|made| made.ty.definition().name.clone());
        let types: Vec<_> = types.filter(is_there).collect();
        if !types.is_empty() {
            self.drop_types(db, &types, false, cascade, true)?;
        }
        for name in dropped {
            self.forget_schema(db, name)?;
        }
        Ok(!dropped.is_empty())
    }

    /// `ALTER … SET SCHEMA`
    pub(super) fn move_to_schema(
        &mut self,
        db: &Database,
        name: &Name,
        only: Option<Only>,
        schema: &str,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let mut moves = Moves::default();
        let new = Name::new(schema, name.plain());
        if only == Some(Only::Type) {
            let made = catalog.types.get(name).ok_or_else(|| no_type(name))?;
            let access = &made.about.access;
            self.actor().check_owner(access, "type", name)?;
            moves.types.insert(name.clone(), new);
        } else {
            self.check_owns(&catalog, name)?;
            let wrong = |message: String| Err(SqlError::new(code::WRONG_OBJECT, message));
            let is_right = match only {
                Some(Only::View) => catalog.view(name).is_some(),
                Some(Only::Sequence) => catalog.has_sequence(name),
                _ => true,
            };
            if let (false, Some(only)) = (is_right, only) {
                return wrong(format!("\"{name}\" is not a {}", only.title()));
            }
            if catalog.index(name).is_some() || catalog.is_key(name) {
                return wrong(format!("cannot change schema of index \"{name}\""));
            }
            let mut names = vec![name.clone()];
            if let Some(table) = catalog.table(name) {
                let indexes = catalog.indexes_of(table).into_iter();
                names.extend(indexes.map(|(name, _)| name));
                names.extend(table.sequences.iter().map(|sequence| sequence.name.clone()));
            }
            if let Some(sequence) = catalog.sequence_named(name)
                && let Some(owner) = &sequence.owner
            {
                let message = "cannot move an owned sequence into another schema";
                let hint = format!(
                    "Sequence \"{name}\" is linked to table \"{}\".",
                    owner.table
                );
                return Err(SqlError::new(code::UNSUPPORTED, message).hint(hint));
            }
            let moved = |name: Name| {
                let new = Name::new(schema, name.plain());
                (name, new)
            };
            moves.relations = names.into_iter().map(moved).collect();
        }
        if SchemaTable::is_schema(schema) {
            let message = format!("cannot move objects into the system schema {schema}");
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        if is_temporary(name.schema()) || is_temporary(schema) || schema == TEMPORARY {
            let message = "cannot move objects into or out of temporary schemas";
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        self.check_may_make(&catalog, schema)?;
        if name.schema() == schema {
            return Ok(false);
        }
        if let Some(table) = catalog.table(name) {
            let references = &table.references;
            self.deferred
                .move_named(name.schema(), schema, |constraint| {
                    references.iter().any(|r| r.name == constraint)
                });
        }
        self.change_tables(db, &catalog, moves.apply(&catalog)?)
    }

    /// What the commit has to find as it is now, so that a new table or the like has a schema.
    pub(super) fn needed_schema(&mut self, catalog: &Catalog, name: &str) -> Vec<KnownTable> {
        let Some(schema) = catalog.schemas.get(name) else {
            return Vec::new();
        };
        if let Some(place) = catalog.place_among_new(schema.entry.0) {
            let write = self.write_that_makes(place);
            self.writes.must_be_new.insert(write);
            return Vec::new();
        }
        let is_changed = self.own.pending().redefined.contains_key(&schema.entry.0);
        // If the transaction changes it, the commit fails anyway if somebody else has changed any table.
        (!is_changed).then_some(schema.entry).into_iter().collect()
    }
}
