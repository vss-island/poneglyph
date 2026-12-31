//! The names of tables, indexes, sequences, views and types, which are in schemas.

use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlparser::ast::{Ident, ObjectName};

/// The schema that every database has.
pub(crate) const PUBLIC: &str = "public";

/// What a client calls the schema of its own temporary tables.
pub(crate) const TEMPORARY: &str = "pg_temp";

/// Whether a schema has the temporary tables of some client. Nobody else can make one with such a name.
pub(crate) fn is_temporary(schema: &str) -> bool {
    let number = schema.strip_prefix(TEMPORARY);
    number.is_some_and(|number| number.starts_with('_'))
}

/// Between the name of the schema and the rest. No client can write such a character.
const SEPARATOR: char = '\0';

/// A name with its schema. It is shown without that, as Postgres does in messages.
///
/// The entries in the list of tables have it as one text, see [`Self::key`]. For `public`, that is only the name, as before there were
/// other schemas.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Name(Arc<str>);

impl Name {
    pub fn new(schema: &str, name: &str) -> Self {
        match schema {
            PUBLIC => Self(name.into()),
            _ => Self(format!("{schema}{SEPARATOR}{name}").into()),
        }
    }

    /// As it is stored.
    pub fn key(&self) -> &str {
        &self.0
    }

    pub fn schema(&self) -> &str {
        self.0.split_once(SEPARATOR).map_or(PUBLIC, |(s, _)| s)
    }

    /// Without the schema.
    pub fn plain(&self) -> &str {
        self.0.split_once(SEPARATOR).map_or(&self.0, |(_, n)| n)
    }

    /// For messages where it matters in which schema it is.
    pub fn full(&self) -> String {
        match self.schema() {
            PUBLIC => self.plain().into(),
            schema => format!("{schema}.{}", self.plain()),
        }
    }

    /// As in a statement, in quotes.
    pub fn sql(&self) -> String {
        self.written().to_string()
    }

    /// As the parser gives it.
    pub fn written(&self) -> ObjectName {
        let quoted = |name| Ident::with_quote('"', name);
        vec![quoted(self.schema()), quoted(self.plain())].into()
    }

    /// Whether it is gone when a client leaves.
    pub fn is_temporary(&self) -> bool {
        is_temporary(self.schema())
    }

    /// Another name in the same schema.
    pub fn beside(&self, name: &str) -> Self {
        Self::new(self.schema(), name)
    }
}

/// From what [`Name::key`] returns.
impl From<&str> for Name {
    fn from(key: &str) -> Self {
        Self(key.into())
    }
}

impl From<String> for Name {
    fn from(key: String) -> Self {
        Self(key.into())
    }
}

impl From<Arc<str>> for Name {
    fn from(key: Arc<str>) -> Self {
        Self(key)
    }
}

impl From<&Name> for Arc<str> {
    fn from(name: &Name) -> Self {
        name.0.clone()
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.plain())
    }
}

impl fmt::Debug for Name {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{:?}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_in_public_are_stored_as_before() {
        let table = Name::new("public", "orders");
        assert_eq!(table, "orders".into());
        assert_eq!((table.schema(), table.plain()), ("public", "orders"));
        let other = Name::new("shop", "orders");
        assert_ne!(table, other);
        assert_eq!((other.schema(), other.plain()), ("shop", "orders"));
        assert_eq!(Name::from(other.key()), other);
        assert_eq!(other.beside("lines"), Name::new("shop", "lines"));
        assert_eq!(format!("{table} {other}"), "orders orders");
    }
}
