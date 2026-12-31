//! Running `GRANT`, `REVOKE` and `ALTER DEFAULT PRIVILEGES`, and what else changes who may do something.

use std::collections::BTreeSet;
use std::fmt::Display;
use std::sync::Arc;

use super::comments::{Entry, of_sequence, of_table, of_type, of_view};
use super::{Open, Source, article};
use crate::sql::Database;
use crate::sql::about::About;
use crate::sql::actor::Actor;
use crate::sql::catalog::{Catalog, Column, DATABASE_NAME, Pending, Table};
use crate::sql::error::{SqlError, code};
use crate::sql::name::{Name, is_temporary};
use crate::sql::needs::{self, Need};
use crate::sql::plan::{GrantOn, GrantPlan, Only, RightsChange, RoleName, check_kind};
use crate::sql::rights::{Access, Acl, Common, Kind, Rights, Role, denied, grantor};
use crate::sql::sequence::Sequence;
use crate::sql::user::no_user;
use crate::sql::view::View;

/// A table, a view or a sequence.
enum Relation<'a> {
    Table(&'a Arc<Table>),
    View(&'a Arc<View>),
    Sequence(&'a Arc<Sequence>),
}

impl<'a> Relation<'a> {
    fn find(catalog: &'a Catalog, name: &Name) -> Result<Self, SqlError> {
        if let Some(table) = catalog.table(name) {
            return Ok(Self::Table(table));
        }
        if let Some(view) = catalog.view(name) {
            return Ok(Self::View(view));
        }
        if let Some(sequence) = catalog.sequence_named(name) {
            return Ok(Self::Sequence(sequence));
        }
        if catalog.has(name) {
            let message = format!("\"{name}\" is an index");
            return Err(SqlError::new(code::WRONG_OBJECT, message));
        }
        Err(catalog.no_table(name))
    }

    fn name(&self) -> &Name {
        match self {
            Self::Table(table) => &table.name,
            Self::View(view) => &view.name,
            Self::Sequence(sequence) => &sequence.name,
        }
    }

    fn title(&self) -> &'static str {
        match self {
            Self::Table(_) => "table",
            Self::View(_) => "view",
            Self::Sequence(_) => "sequence",
        }
    }

    fn kind(&self) -> Kind {
        match self {
            Self::Sequence(_) => Kind::Sequence,
            _ => Kind::Table,
        }
    }

    fn columns(&self) -> &[Column] {
        match self {
            Self::Table(table) => &table.columns,
            Self::View(view) => &view.new.columns,
            Self::Sequence(_) => &[],
        }
    }

    fn access(&self) -> &Access {
        match self {
            Self::Table(table) => &table.about.access,
            Self::View(view) => &view.new.about.access,
            Self::Sequence(sequence) => &sequence.about.access,
        }
    }

    /// Its entry in the list of tables with other rights.
    fn with(&self, access: Access) -> Result<Entry, SqlError> {
        Ok(match self {
            Self::Table(table) => of_table(table, |about| about.access = access),
            Self::View(view) => of_view(view, |about| about.access = access)?,
            Self::Sequence(sequence) => of_sequence(sequence, |about| about.access = access),
        })
    }
}

/// A change of rights with the roles that it is about.
struct Change<'a> {
    what: &'a RightsChange,
    actor: &'a Actor,
    to: Vec<Role>,
    /// What comes after `GRANTED BY`.
    by: Option<Role>,
}

impl Change<'_> {
    /// Makes the change for the whole of something.
    fn make(
        &self,
        access: &mut Access,
        kind: Kind,
        (title, name): (&str, &dyn Display),
    ) -> Result<(), SqlError> {
        let all = match self.what.rights {
            Some(rights) => rights,
            None => kind.all(),
        };
        check_kind(all, kind)?;
        if !all.is_none() {
            let mut acl = access.acl(kind);
            let may = self.apply(access, &mut acl, kind, all)?;
            if !may && !self.has_any(access, kind) {
                return Err(denied(title, name));
            }
            access.acl = Some(acl);
        }
        if !self.what.is_grant && kind == Kind::Table {
            // Those on columns go with them.
            let all = all.common(Kind::Column.all());
            if all.is_none() {
                return Ok(());
            }
            for column in access.columns.keys().copied().collect::<Vec<_>>() {
                self.make_for_column(access, column, all, (title, name))?;
            }
        }
        Ok(())
    }

    fn make_for_column(
        &self,
        access: &mut Access,
        column: usize,
        rights: Rights,
        (title, name): (&str, &dyn Display),
    ) -> Result<(), SqlError> {
        check_kind(rights, Kind::Column)?;
        let mut acl = access.columns.get(&column).cloned().unwrap_or_default();
        let may = self.apply(access, &mut acl, Kind::Column, rights)?;
        if !may && !self.has_any(access, Kind::Table) {
            return Err(denied(title, name));
        }
        match acl.0.is_empty() {
            true => access.columns.remove(&column),
            false => access.columns.insert(column, acl),
        };
        Ok(())
    }

    /// Whether the actor has any right, so that it may know why nothing happens.
    fn has_any(&self, access: &Access, kind: Kind) -> bool {
        self.actor.is_superuser() || !access.rights_of(kind, &self.actor.roles).is_none()
    }

    /// Returns `false` if the actor may not give or take any of these.
    fn apply(
        &self,
        access: &Access,
        acl: &mut Acl,
        kind: Kind,
        rights: Rights,
    ) -> Result<bool, SqlError> {
        let (mut by, mut options) = grantor(access, acl, (kind, rights), self.actor);
        if kind == Kind::Column {
            // Whoever may give a right on the table may also give it on a column.
            let table = access.acl(Kind::Table);
            let of_table = grantor(access, &table, (Kind::Table, rights), self.actor);
            if options.common(rights).is_none() {
                (by, options) = of_table;
            }
        }
        if let Some(named) = self.by
            && named != by
        {
            let message = "grantor must be current user";
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        let rights = rights.common(options);
        if rights.is_none() {
            return Ok(false);
        }
        for to in &self.to {
            if self.what.is_grant {
                let option = self.what.option && *to != access.owner;
                if option && by != access.owner && acl.is_circle(by, *to, rights, access.owner) {
                    let message = "grant options cannot be granted back to your own grantor";
                    return Err(SqlError::new(code::BAD_GRANT, message));
                }
                acl.grant(by, *to, rights, option);
                continue;
            }
            let ends = (by, access.owner);
            let done = acl.revoke(ends, *to, rights, self.what.option, self.what.cascade);
            done.map_err(|_| {
                let message = "dependent privileges exist";
                SqlError::new(code::NEEDED, message).hint("Use CASCADE to revoke them too.")
            })?;
        }
        Ok(true)
    }
}

impl Open {
    /// Returns `false` if nothing changes.
    pub(super) fn grant(&mut self, db: &Database, plan: &GrantPlan) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let actor = self.actor();
        let role = |name: &_| {
            let name = self.name_of_role(name);
            catalog.users.role(&name).ok_or_else(|| no_user(&name))
        };
        let to = plan.change.to.iter().map(|name| match name {
            Some(name) => role(name),
            None => Ok(Role::EVERYBODY),
        });
        let change = Change {
            what: &plan.change,
            actor: &actor,
            to: to.collect::<Result<_, _>>()?,
            by: plan.change.by.as_ref().map(role).transpose()?,
        };
        let relations: Vec<_> = match &plan.on {
            GrantOn::Nothing(schemas) => {
                find_schemas(&catalog, schemas)?;
                return Ok(false);
            }
            GrantOn::Schemas(names) => {
                find_schemas(&catalog, names)?;
                let mut common = catalog.common.clone();
                let mut pending = Pending::default();
                for name in names.iter().collect::<BTreeSet<_>>() {
                    let title = ("schema", name as &dyn Display);
                    let Some(schema) = catalog.schemas.get(name) else {
                        if let Some(public) = &mut common.schema {
                            change.make(public, Kind::Schema, title)?;
                        }
                        continue;
                    };
                    let mut access = schema.about.access.clone();
                    change.make(&mut access, Kind::Schema, title)?;
                    if access != schema.about.access {
                        let entry = schema.with(name, |about| about.access = access);
                        pending.redefined.extend([entry]);
                    }
                }
                let is_changed = self.change_tables(db, &catalog, pending)?;
                let catalog = self.own.catalog(db);
                return Ok(self.keep_common(db, &catalog, &common)? || is_changed);
            }
            GrantOn::Database => {
                let mut common = catalog.common.clone();
                let name = &crate::sql::catalog::DATABASE_NAME;
                change.make(&mut common.database, Kind::Database, ("database", name))?;
                return self.keep_common(db, &catalog, &common);
            }
            GrantOn::New { kind, by, schemas } => {
                let schemas = match schemas.is_empty() {
                    true => vec![None],
                    false => find_schemas(&catalog, schemas)?
                        .into_iter()
                        .map(Some)
                        .collect(),
                };
                let owners = match by.is_empty() {
                    true => vec![actor.role],
                    false => by.iter().map(role).collect::<Result<_, _>>()?,
                };
                return self.change_defaults(db, &catalog, &change, *kind, &owners, &schemas);
            }
            GrantOn::Named(kind, names) => {
                let mut found = Vec::new();
                let distinct: BTreeSet<_> = names.iter().collect();
                for name in distinct {
                    let relation = Relation::find(&catalog, name)?;
                    if let Some(kind) = kind
                        && *kind != relation.kind()
                    {
                        let message = format!("\"{name}\" is not {}", article(kind.title()));
                        return Err(SqlError::new(code::WRONG_OBJECT, message));
                    }
                    found.push(relation);
                }
                found
            }
            GrantOn::All(kind, schemas) => {
                find_schemas(&catalog, schemas)?;
                let all: Vec<_> = match kind {
                    Kind::Sequence => catalog.all_sequences().map(Relation::Sequence).collect(),
                    _ => {
                        let views = catalog.all_views().map(Relation::View);
                        let tables = catalog.all_tables().map(Relation::Table);
                        tables.chain(views).collect()
                    }
                };
                let is_there = |relation: &Relation| {
                    let schema = relation.name().schema();
                    schemas.iter().any(|known| known == schema)
                };
                all.into_iter().filter(is_there).collect()
            }
        };
        let mut pending = Pending::default();
        for relation in relations {
            let (name, kind) = (relation.name(), relation.kind());
            let mut access = relation.access().clone();
            let title = relation.title();
            change.make(&mut access, kind, (title, name))?;
            for (column, right) in &plan.change.columns {
                let mut columns = relation.columns().iter();
                let index = columns.position(|c| c.name == *column && !c.is_dropped());
                let index = index.ok_or_else(|| {
                    let message =
                        format!("column \"{column}\" of relation \"{name}\" does not exist");
                    SqlError::new(code::NO_COLUMN, message)
                })?;
                change.make_for_column(&mut access, index, *right, (title, name))?;
            }
            if access != *relation.access() {
                let (number, new) = relation.with(access)?;
                pending.redefined.insert(number, new);
            }
        }
        self.change_tables(db, &catalog, pending)
    }

    fn change_defaults(
        &mut self,
        db: &Database,
        catalog: &Catalog,
        change: &Change,
        kind: Kind,
        owners: &[Role],
        schemas: &[Option<i64>],
    ) -> Result<bool, SqlError> {
        let mut common = catalog.common.clone();
        let all = owners
            .iter()
            .flat_map(|owner| schemas.iter().map(move |s| (owner, *s)));
        for (owner, schema) in all {
            if !change.actor.is_superuser() && !change.actor.roles.contains(owner) {
                let message = "permission denied to change default privileges";
                return Err(SqlError::new(code::DENIED, message));
            }
            let key = (*owner, schema, kind);
            let first = match schema {
                Some(_) => Acl::default(),
                None => Acl::first(kind, *owner),
            };
            let mut access = Access::of(*owner);
            access.acl = Some(common.defaults.get(&key).unwrap_or(&first).clone());
            // Like the owner, whoever that is.
            let as_owner = Actor {
                role: *owner,
                roles: [*owner].into(),
                ..change.actor.clone()
            };
            let change = Change {
                actor: &as_owner,
                to: change.to.clone(),
                ..*change
            };
            let mut acl = access.acl(kind);
            let rights = change.what.rights.unwrap_or(kind.all());
            change.apply(&access, &mut acl, kind, rights)?;
            match acl == first {
                true => common.defaults.remove(&key),
                false => common.defaults.insert(key, acl),
            };
        }
        self.keep_common(db, catalog, &common)
    }

    /// Writes the rights that belong to nothing else. Returns `false` if nothing changes.
    pub(super) fn keep_common(
        &mut self,
        db: &Database,
        catalog: &Catalog,
        common: &Common,
    ) -> Result<bool, SqlError> {
        if *common == catalog.common {
            return Ok(false);
        }
        let Some(number) = catalog.common_entry else {
            self.writes.must_be_new.insert(self.writes.len());
            self.make(db, Source::Common, common.encode(), Vec::new())?;
            return Ok(true);
        };
        let new = (Common::ENTRY.into(), common.encode());
        let pending = Pending {
            redefined: [(number, new)].into(),
            ..Pending::default()
        };
        self.change_tables(db, catalog, pending)
    }

    /// Fails unless the one who runs the statement may make something in this schema.
    pub(super) fn check_may_make(&self, catalog: &Catalog, schema: &str) -> Result<(), SqlError> {
        let access = catalog.schema(schema)?;
        if is_temporary(schema) {
            let (kind, right) = (Kind::Database, Rights::TEMPORARY);
            let database = &catalog.common.database;
            let actor = self.actor();
            return actor.check(database, kind, right, "database", DATABASE_NAME);
        }
        self.actor()
            .check(access, Kind::Schema, Rights::CREATE, "schema", schema)
    }

    /// Whom something new belongs to, and the rights on it.
    pub(super) fn first_about(&self, catalog: &Catalog, schema: &str, kind: Kind) -> Arc<About> {
        let access = catalog.first_access(self.actor().role, schema, kind);
        About::of(access).into()
    }

    /// Fails unless a table, a view, a sequence or an index belongs to the one who runs the statement.
    pub(super) fn check_owns(&self, catalog: &Catalog, name: &Name) -> Result<(), SqlError> {
        if let Some((table, _)) = catalog.index(name) {
            let access = &table.about.access;
            return self.actor().check_owner(access, "index", name);
        }
        // The name of a primary key's index is no name of its own.
        let Ok(relation) = Relation::find(catalog, name) else {
            let of_key = |table: &&Arc<Table>| table.key_name().is_some_and(|key| key == *name);
            return match catalog.all_tables().find(of_key) {
                Some(table) => (self.actor()).check_owner(&table.about.access, "index", name),
                None => Ok(()),
            };
        };
        (self.actor()).check_owner(relation.access(), relation.title(), name)
    }

    /// Fails unless a foreign key of the one who runs the statement may refer to these columns, or to the primary key.
    pub(super) fn check_may_refer(
        &self,
        catalog: &Catalog,
        name: &Name,
        columns: &[String],
    ) -> Result<(), SqlError> {
        let Some(table) = catalog.table(name) else {
            return Ok(()); // Something else says so.
        };
        catalog.path.check_not_of_others(name)?;
        let columns = match columns {
            [] => table.key.clone(),
            columns => columns.iter().filter_map(|c| table.column(c)).collect(),
        };
        let need = Need {
            columns,
            ..Need::of(name, Rights::REFERENCES)
        };
        needs::check(&[need], catalog, &self.actor())
    }

    /// Gives something to another role. Returns `false` if it belongs to that one already.
    pub(super) fn change_owner(
        &mut self,
        db: &Database,
        name: &Name,
        only: Option<Only>,
        to: &RoleName,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let to = self.name_of_role(to);
        let mut pending = Pending::default();
        if only == Some(Only::Type)
            && let Some(made) = catalog.types.get(name)
        {
            let access = &made.about.access;
            self.actor().check_owner(access, "type", name)?;
            let to = self.new_owner(&catalog, &to, name.schema())?;
            if access.owner != to {
                let (number, new) = of_type(made, |about| about.access.set_owner(to));
                pending.redefined.insert(number, new);
            }
            return self.change_tables(db, &catalog, pending);
        }
        self.check_owns(&catalog, name)?;
        let to = self.new_owner(&catalog, &to, name.schema())?;
        // An index belongs to whoever has its table.
        if catalog.index(name).is_some() {
            return Ok(false);
        }
        let relation = Relation::find(&catalog, name)?;
        let is_right = match only {
            Some(Only::View) => matches!(relation, Relation::View(_)),
            Some(Only::Sequence) => matches!(relation, Relation::Sequence(_)),
            _ => true,
        };
        if let (false, Some(only)) = (is_right, only) {
            let message = format!("\"{name}\" is not a {}", only.title());
            return Err(SqlError::new(code::WRONG_OBJECT, message));
        }
        let mut all = vec![];
        match &relation {
            Relation::Table(table) => all.extend(table.sequences.iter().map(Relation::Sequence)),
            Relation::Sequence(sequence) => {
                let is_owner = |table: &&Arc<Table>| {
                    table.sequences.iter().any(|s| s.number == sequence.number)
                };
                if let Some(table) = catalog.all_tables().find(is_owner)
                    && table.about.access.owner != to
                {
                    let message = format!("cannot change owner of sequence \"{name}\"");
                    let hint =
                        format!("Sequence \"{name}\" is linked to table \"{}\".", table.name);
                    return Err(SqlError::new(code::UNSUPPORTED, message).hint(hint));
                }
            }
            Relation::View(_) => {}
        }
        all.push(relation);
        for relation in all {
            let mut access = relation.access().clone();
            if access.owner != to {
                access.set_owner(to);
                let (number, new) = relation.with(access)?;
                pending.redefined.insert(number, new);
            }
        }
        self.change_tables(db, &catalog, pending)
    }

    /// Fails unless the one who runs the statement may give something to this role.
    /// `schema` is where that is.
    pub(super) fn new_owner(
        &self,
        catalog: &Catalog,
        name: &str,
        schema: &str,
    ) -> Result<Role, SqlError> {
        let role = self.may_give_to(catalog, name)?;
        // The new owner could not have made it otherwise.
        if !self.actor().is_superuser() {
            let other = Actor::new(&catalog.users, name);
            let access = catalog.schema(schema)?;
            other.check(access, Kind::Schema, Rights::CREATE, "schema", schema)?;
        }
        Ok(role)
    }

    /// Fails unless the one who runs the statement may give something to the role with this name.
    pub(super) fn may_give_to(&self, catalog: &Catalog, name: &str) -> Result<Role, SqlError> {
        use crate::sql::user::Via;
        let role = catalog.users.role(name).ok_or_else(|| no_user(name))?;
        let actor = self.actor();
        let may =
            actor.is_superuser() || catalog.users.roles_of(actor.role, Via::Set).contains(&role);
        if !may {
            let message = format!("must be able to SET ROLE \"{name}\"");
            return Err(SqlError::new(code::DENIED, message));
        }
        Ok(role)
    }
}

/// The oids of the schemas with these names.
fn find_schemas(catalog: &Catalog, names: &[String]) -> Result<Vec<i64>, SqlError> {
    let oids = names.iter().map(|name| catalog.schema_oid(name));
    oids.collect()
}
