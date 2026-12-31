//! Errors as Postgres clients expect them: a five-letter SQLSTATE code and a message.

use std::borrow::Cow;
use std::fmt;

use serde::{Deserialize, Serialize};

use super::catalog::Table;
use super::name::{Name, PUBLIC};
use crate::numbers::TableNumber;
use crate::storage::StorageError;

/// See <https://www.postgresql.org/docs/current/errcodes-appendix.html>.
pub(crate) mod code {
    pub const UNSUPPORTED: &str = "0A000";
    pub const OUT_OF_RANGE: &str = "22003";
    pub const DIVISION_BY_ZERO: &str = "22012";
    pub const TOO_LONG: &str = "22001";
    pub const INVALID_TEXT: &str = "22P02";
    pub const INVALID_DATETIME: &str = "22007";
    pub const DATETIME_OUT_OF_RANGE: &str = "22008";
    pub const INVALID_OFFSET: &str = "22009";
    pub const BAD_SUBSCRIPT: &str = "2202E";
    pub const INVALID_REGEX: &str = "2201B";
    pub const INVALID_LIMIT: &str = "2201W";
    pub const BAD_COPY: &str = "22P04";
    pub const NOT_UTF8: &str = "22021";
    pub const INVALID_BINARY: &str = "22P03";
    pub const INVALID_PARAMETER: &str = "22023";
    pub const INVALID_FRAME: &str = "22013";
    pub const INVALID_NTILE: &str = "22014";
    pub const INVALID_NTH_VALUE: &str = "22016";
    pub const NULL_NOT_ALLOWED: &str = "22004";
    pub const CARDINALITY: &str = "21000";
    pub const NOT_NULL: &str = "23502";
    pub const REFERENCE: &str = "23503";
    pub const UNIQUE: &str = "23505";
    pub const CHECK: &str = "23514";
    pub const ACTIVE_TRANSACTION: &str = "25001";
    pub const READ_ONLY: &str = "25006";
    pub const FAILED_TRANSACTION: &str = "25P02";
    /// For what works only between BEGIN and COMMIT.
    pub const NO_TRANSACTION: &str = "25P01";
    pub const NO_STATEMENT: &str = "26000";
    pub const NO_CURSOR: &str = "34000";
    pub const DUPLICATE_CURSOR: &str = "42P03";
    pub const DUPLICATE_STATEMENT: &str = "42P05";
    pub const NO_SAVEPOINT: &str = "3B001";
    pub const SERIALIZATION: &str = "40001";
    pub const DEADLOCK: &str = "40P01";
    pub const LOCK_NOT_AVAILABLE: &str = "55P03";
    pub const SEQUENCE_LIMIT: &str = "2200H";
    pub const IDENTITY: &str = "428C9";
    pub const SYNTAX: &str = "42601";
    pub const NO_COLUMN: &str = "42703";
    pub const NO_FUNCTION: &str = "42883";
    pub const NO_TABLE: &str = "42P01";
    pub const AMBIGUOUS: &str = "42702";
    pub const AMBIGUOUS_FUNCTION: &str = "42725";
    pub const DUPLICATE_COLUMN: &str = "42701";
    pub const DUPLICATE_ALIAS: &str = "42712";
    pub const DUPLICATE_TABLE: &str = "42P07";
    pub const DUPLICATE_OBJECT: &str = "42710";
    pub const GROUPING: &str = "42803";
    pub const WINDOWING: &str = "42P20";
    pub const WRONG_OBJECT: &str = "42809";
    pub const TYPE_MISMATCH: &str = "42804";
    pub const RECURSION: &str = "42P19";
    pub const BAD_TABLE: &str = "42P16";
    pub const BAD_DEFINITION: &str = "42P17";
    pub const BAD_FOREIGN_KEY: &str = "42830";
    pub const BAD_REFERENCE: &str = "42P10";
    pub const NO_PARAMETER: &str = "42P02";
    /// Also an index.
    pub const NO_SETTING: &str = "42704";
    pub const INVALID_NAME: &str = "42602";
    pub const RESERVED_NAME: &str = "42939";
    pub const DENIED: &str = "42501";
    pub const DUPLICATE_SCHEMA: &str = "42P06";
    pub const AMBIGUOUS_ALIAS: &str = "42P09";
    pub const NO_SCHEMA: &str = "3F000";
    pub const BAD_GRANT: &str = "0LP01";
    pub const NEEDED: &str = "2BP01";
    pub const PROTOCOL: &str = "08P01";
    pub const OUTCOME_UNKNOWN: &str = "08007";
    pub const OUT_OF_MEMORY: &str = "53200";
    pub const NOT_POSSIBLE_NOW: &str = "55000";
    pub const IN_USE: &str = "55006";
    /// The client may not connect.
    pub const NOT_ALLOWED: &str = "28000";
    pub const WRONG_PASSWORD: &str = "28P01";
    pub const TOO_LARGE: &str = "54000";
    pub const TOO_MANY_COLUMNS: &str = "54011";
    pub const TOO_COMPLEX: &str = "54001";
    pub const CANCELED: &str = "57014";
    pub const TERMINATED: &str = "57P01";
    pub const IDLE_TRANSACTION: &str = "25P03";
    pub const IDLE_SESSION: &str = "57P05";
    pub const UNAVAILABLE: &str = "57P03";
    pub const IO: &str = "58030";
    pub const INTERNAL: &str = "XX000";
    pub const CORRUPT: &str = "XX001";
}

/// Why a SQL statement failed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlError {
    /// The SQLSTATE code.
    pub code: Cow<'static, str>,
    pub message: String,
    pub hint: Option<Cow<'static, str>>,
    /// The row that the message names, if there is one. Only this node looks at it.
    #[serde(skip)]
    pub(crate) row: Option<Box<NamedRow>>,
}

/// How messages name a row, or something else that has changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NamedRow {
    /// The table. Only who may read it can know the values.
    pub table: Name,
    /// Its number, or that of its index that has the values.
    pub number: Option<TableNumber>,
    text: String,
    /// Where the values begin in the text, if there are any.
    values: Option<usize>,
}

impl NamedRow {
    /// `values` are those of its key.
    pub fn new(table: &Table, columns: &str, values: &str) -> Self {
        let start = format!("\"{}\" ({columns})=(", table.name);
        Self {
            table: table.name.clone(),
            number: Some(table.number),
            values: Some(start.len()),
            text: format!("{start}{values})"),
        }
    }

    /// The same if the values come from a row of another table.
    pub fn with_values_of(&self, table: &Table) -> Self {
        Self {
            table: table.name.clone(),
            number: Some(table.number),
            ..self.clone()
        }
    }
}

impl From<String> for NamedRow {
    /// For what isn't a row.
    fn from(text: String) -> Self {
        Self {
            table: Name::new(PUBLIC, ""),
            number: None,
            text,
            values: None,
        }
    }
}

impl fmt::Display for NamedRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl SqlError {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            hint: None,
            row: None,
        }
    }

    /// Also from a shard, if the table has been dropped since the statement was planned.
    pub(crate) fn no_table(name: &Name) -> Self {
        let name = match name.schema() {
            PUBLIC | "" => name.to_string(),
            schema => format!("{schema}.{name}"),
        };
        let message = format!("relation \"{name}\" does not exist");
        Self::new(code::NO_TABLE, message)
    }

    pub(crate) fn unsupported(what: impl fmt::Display) -> Self {
        Self::new(code::UNSUPPORTED, format!("{what} is not supported"))
    }

    /// Says that the message has the text of this.
    pub(crate) fn about(mut self, row: &NamedRow) -> Self {
        self.row = row.values.is_some().then(|| row.clone().into());
        self
    }

    /// Takes the values of the row out of the message, for somebody who may not read the table.
    pub(crate) fn without_values(mut self) -> Self {
        if let Some(row) = self.row.take()
            && let Some(start) = row.values
        {
            let hidden = format!("{}…)", &row.text[..start]);
            self.message = self.message.replace(&row.text, &hidden);
        }
        self
    }

    pub(crate) fn hint(mut self, hint: impl Into<Cow<'static, str>>) -> Self {
        self.hint = Some(hint.into());
        self
    }
}

impl From<StorageError> for SqlError {
    fn from(e: StorageError) -> Self {
        let code = match e {
            StorageError::Io(_) => code::IO,
            StorageError::Corrupt(_) | StorageError::CorruptStore { .. } => code::CORRUPT,
        };
        Self::new(code, e.to_string())
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.message, self.code)
    }
}

impl std::error::Error for SqlError {}
