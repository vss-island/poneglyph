//! Schemas, and where names without one are looked up.

use std::sync::Arc;

use super::about::About;
use super::catalog::Catalog;
use super::error::{SqlError, code};
use super::name::{Name, PUBLIC, TEMPORARY, is_temporary};
use super::needs;
use super::rights::{Access, Kind, Rights, Role};
use super::system::{PUBLIC as PUBLIC_OID, SchemaTable, oid_of};
use super::value::Value;
use crate::numbers::TableNumber;
use crate::types::Version;

/// The number of an entry in the list of tables, and its new name and definition.
pub(super) type Entry = (TableNumber, (Arc<str>, Arc<[u8]>));

/// Says that an entry in the list of tables is one of a schema.
pub(super) const SCHEMA_VERSION: i64 = 29;
/// What its name begins with there.
const PREFIX: &str = "\0schema ";

/// One that somebody has made with `CREATE SCHEMA`. `public` has no entry.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Schema {
    pub entry: (TableNumber, Version),
    pub about: Arc<About>,
}

pub(super) fn entry_name(name: &str) -> Arc<str> {
    format!("{PREFIX}{name}").into()
}

/// The other way round.
pub(super) fn name_in(entry: &str) -> &str {
    entry.strip_prefix(PREFIX).unwrap_or(entry)
}

impl Schema {
    pub fn encode(about: &About) -> Arc<[u8]> {
        about.encode(super::catalog::encode_row(&[Value::Int(SCHEMA_VERSION)]))
    }

    /// The same with a change, as an entry of the list.
    pub fn with(&self, name: &str, change: impl FnOnce(&mut About)) -> Entry {
        let mut about = About::clone(&self.about);
        change(&mut about);
        (self.entry.0, (entry_name(name), Self::encode(&about)))
    }

    pub fn oid(&self) -> i64 {
        oid_of(self.entry.0)
    }

    pub fn decode(
        entry: (TableNumber, Version),
        name: &str,
        definition: &[u8],
    ) -> Option<(String, Self)> {
        let name = name.strip_prefix(PREFIX)?;
        let (about, rest) = About::decode(definition)?;
        let is_one = *rest == *super::catalog::encode_row(&[Value::Int(SCHEMA_VERSION)]);
        let about = about.into();
        is_one.then(|| (name.into(), Self { entry, about }))
    }
}

/// The schemas where names without one are looked up, one after another. All are there, and the client may look into them.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SearchPath {
    schemas: Arc<[String]>,
    /// The one for the client's own temporary tables, if it has asked for some. It may not be there yet.
    temporary: Option<Arc<str>>,
    /// Whether that is the first one although the client has not said so. Then nothing goes there by itself.
    is_implied: bool,
}

impl SearchPath {
    pub fn is_usual(&self) -> bool {
        self.temporary.is_none() && matches!(&self.schemas[..], [only] if only == PUBLIC)
    }

    /// Where types are looked up. The system has none that need a schema.
    pub fn iter(&self) -> impl Iterator<Item = &str> {
        self.schemas.iter().map(String::as_str)
    }

    /// Those that the client has named.
    pub fn named(&self) -> impl Iterator<Item = &str> {
        self.iter().skip(usize::from(self.is_implied))
    }

    /// Where relations are looked up, with the system tables.
    pub fn with_system(&self) -> impl Iterator<Item = &str> {
        let system = (!self.iter().any(|schema| schema == SYSTEM)).then_some(SYSTEM);
        let implied = self.iter().take(usize::from(self.is_implied));
        implied.chain(system).chain(self.named())
    }

    /// The schema that a statement calls this.
    pub fn meant<'a>(&'a self, schema: &'a str) -> &'a str {
        match &self.temporary {
            Some(temporary) if schema == TEMPORARY => temporary,
            _ => schema,
        }
    }

    /// The one for the client's own temporary tables, if it has asked for some.
    pub fn temporary(&self) -> Option<&str> {
        self.temporary.as_deref()
    }

    /// Fails for what is temporary and belongs to another client. The rights don't say this if both have the same role.
    pub fn check_not_of_others(&self, name: &Name) -> Result<(), SqlError> {
        self.check_own(name, "access temporary tables")
    }

    /// The same for a statement that does something else with it, which the message names.
    pub fn check_own(&self, name: &Name, what: &str) -> Result<(), SqlError> {
        if !name.is_temporary() || self.is_own_temporary(name.schema()) {
            return Ok(());
        }
        let message = format!("cannot {what} of other sessions");
        Err(SqlError::new(code::UNSUPPORTED, message))
    }

    /// Whether it is the one for the client's own temporary tables.
    pub fn is_own_temporary(&self, schema: &str) -> bool {
        self.temporary.as_deref() == Some(schema)
    }
}

impl Default for SearchPath {
    /// Of every client who hasn't chosen another one, as long as there are no other schemas.
    fn default() -> Self {
        Self {
            schemas: [PUBLIC.into()].into(),
            temporary: None,
            is_implied: false,
        }
    }
}

/// The schema of the system tables, which is in front of all others if the search path doesn't name it.
pub(crate) const SYSTEM: &str = "pg_catalog";

/// For a name without a schema that is nowhere on the search path.
const NOWHERE: &str = "";

/// The name for something that isn't there.
pub(super) fn nowhere(name: &str) -> Name {
    needs::note_missing();
    Name::new(NOWHERE, name)
}

impl Catalog {
    /// Finds a table, an index, a sequence or a view. If there is none, neither will the result be found.
    pub fn resolve(&self, schema: Option<&str>, name: &str) -> Name {
        if let Some(schema) = schema {
            return Name::new(self.path.meant(schema), name);
        }
        let mut names = self.path.iter().map(|schema| Name::new(schema, name));
        let found = names.find(|name| self.has(name) || self.is_key(name));
        found.unwrap_or_else(|| nowhere(name))
    }

    /// Finds a system table. Those of `pg_catalog` come first, unless the search path has it in another place.
    pub fn system_table(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> Option<&'static Arc<SchemaTable>> {
        if schema.is_some() {
            return SchemaTable::find(schema, name);
        }
        self.path.with_system().find_map(|schema| {
            let own = Name::new(schema, name);
            match SchemaTable::find(Some(schema), name) {
                Some(table) => Some(Some(table)),
                None => (self.has(&own) || self.is_key(&own)).then_some(None),
            }
        })?
    }

    /// Whether it is the index of a primary key, which has no entry of its own.
    pub fn is_key(&self, name: &Name) -> bool {
        let of = name.plain().strip_suffix("_pkey");
        let of = of.and_then(|of| self.table(&name.beside(of)));
        of.is_some_and(|of| of.key_name().as_ref() == Some(name))
    }

    /// The same for a table that a new one refers to, which can be that one itself.
    pub fn resolve_beside(&self, schema: Option<&str>, name: &str, new: &Name) -> Name {
        if schema.is_some() {
            return self.resolve(schema, name);
        }
        let mut names = self.path.iter().map(|schema| Name::new(schema, name));
        // The schema for temporary tables may not be there yet, and is the first one then.
        let is_first = new.is_temporary() && !self.path.iter().any(|schema| schema == new.schema());
        if is_first && name == new.plain() {
            return new.clone();
        }
        let found = names.find(|name| name == new || self.has(name));
        found.unwrap_or_else(|| nowhere(name))
    }

    /// Says that there is nothing with a name that a statement changes.
    pub fn no_table(&self, name: &Name) -> SqlError {
        let schema = Some(name.schema()).filter(|schema| *schema != NOWHERE);
        if SchemaTable::find(schema, name.plain()).is_some() {
            let message = format!("\"{name}\" is a system table");
            return SqlError::new(code::WRONG_OBJECT, message);
        }
        let is_there = |schema| schema == NOWHERE || self.schema(schema).is_ok();
        match is_there(name.schema()) || SchemaTable::is_schema(name.schema()) {
            true => SqlError::no_table(name),
            false => no_schema(name.schema()),
        }
    }

    /// Where something new goes that a statement calls this.
    pub fn resolve_new(&self, schema: Option<&str>, name: &str) -> Result<Name, SqlError> {
        let schema = match schema {
            Some(schema) => self.path.meant(schema),
            None => self.path.named().next().ok_or_else(|| {
                let message = "no schema has been selected to create in";
                SqlError::new(code::NO_SCHEMA, message)
            })?,
        };
        if SchemaTable::is_schema(schema) {
            let message = format!("permission denied to create \"{schema}.{name}\"");
            let hint = "System catalog modifications are currently disallowed.";
            return Err(SqlError::new(code::DENIED, message).hint(hint));
        }
        if self.path.is_own_temporary(schema) {
            // It is made together with the first thing in it.
            return Ok(Name::new(schema, name));
        }
        if is_temporary(schema) {
            let message = "cannot create relations in temporary schemas of other sessions";
            return Err(SqlError::new(code::BAD_TABLE, message));
        }
        self.schema(schema)?;
        Ok(Name::new(schema, name))
    }

    /// Who may do what in a schema. Fails if there is none with this name.
    pub fn schema(&self, name: &str) -> Result<&Access, SqlError> {
        let found = match name {
            PUBLIC => self.common.schema.as_ref(),
            _ => self.schemas.get(name).map(|schema| &schema.about.access),
        };
        found.ok_or_else(|| no_schema(name))
    }

    pub fn schema_oid(&self, name: &str) -> Result<i64, SqlError> {
        match name {
            PUBLIC => self.schema(name).map(|_| PUBLIC_OID),
            _ if SchemaTable::is_schema(name) => {
                let message = format!("changing the schema {name}");
                Err(SqlError::unsupported(message))
            }
            _ => match self.schemas.get(name) {
                Some(schema) => Ok(schema.oid()),
                None => Err(no_schema(name)),
            },
        }
    }

    /// Whom something new in a schema belongs to, and the rights on it.
    pub fn first_access(&self, owner: Role, schema: &str, kind: Kind) -> Access {
        self.common
            .first(owner, self.schema_oid(schema).unwrap_or(0), kind)
    }

    /// The schemas on a search path that the client can use. `temporary` is the one for its own temporary tables.
    pub fn usable<'a>(
        &self,
        path: impl IntoIterator<Item = &'a str>,
        temporary: Option<&Arc<str>>,
        actor: &super::actor::Actor,
    ) -> SearchPath {
        let is_there = |schema: &&Arc<str>| self.schemas.contains_key(&***schema);
        let mut is_implied = temporary.filter(is_there).is_some();
        let mut found: Vec<String> = Vec::new();
        for name in path {
            let name = match temporary {
                // Then it has another place, and new tables without a schema can go there.
                Some(own) if name == TEMPORARY || *name == **own => {
                    is_implied = false;
                    found.push(own.to_string());
                    continue;
                }
                _ => name,
            };
            let may = |access: &Access| {
                let check = actor.check(access, Kind::Schema, Rights::USAGE, "schema", name);
                check.is_ok()
            };
            let is_there = SchemaTable::is_schema(name) || self.schema(name).is_ok_and(may);
            if is_there && !found.iter().any(|known| known == name) {
                found.push(name.into());
            }
        }
        if is_implied {
            found.insert(
                0,
                temporary.map(|name| name.to_string()).unwrap_or_default(),
            );
        }
        SearchPath {
            schemas: found.into(),
            temporary: temporary.cloned(),
            is_implied,
        }
    }
}

pub(crate) fn no_schema(name: &str) -> SqlError {
    SqlError::new(code::NO_SCHEMA, format!("schema \"{name}\" does not exist"))
}
