//! SQL types and values, with their text, binary and stored forms.

use std::cmp::Ordering;
use std::fmt::{self, Write as _};
use std::ops::RangeInclusive;
use std::sync::Arc;

use bigdecimal::num_bigint::{BigInt, Sign};
use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive, Zero};
use chrono::format::ParseErrorKind;
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, Timelike};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::enums::{Enum, Label};
use super::error::{SqlError, code};
use super::float::{Double, Real};
use super::interval::Interval;
use super::json::{self, Jsonb};
use super::memory::size_of_values;
use crate::numbers::Time;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Type {
    Bool,
    Int2,
    Int4,
    Int8,
    Numeric,
    Text,
    Uuid,
    Timestamptz,
    Date,
    Real,
    Double,
    /// A day and a time, without saying where.
    Timestamp,
    /// The time of a day.
    Time,
    Bytea,
    /// A length of time.
    Interval,
    /// The text that somebody gave. The values are `Text`.
    Json,
    /// JSON in a form that is the same for equal values.
    Jsonb,
    /// The number of a table, a type or something else in the system tables. Like all that follow, only in queries: no
    /// column of a table can have one. The values are `Int`.
    Oid,
    /// The same, but shown and written as a name.
    Named(Named),
    /// Columns can have it, but none of `oid`.
    Array(Element),
    /// `int2vector` and `oidvector`: lists in the system tables that are arrays, but look like `1 2` and are numbered
    /// from 0.
    Vector(Element),
    /// `character(n)`, or `bpchar` with 0. The values are `Text` without the spaces at the end, which don't count in
    /// comparisons and in other types. They only come back in what the client gets.
    Char(u32),
    /// `"char"`, which the system tables have for kinds. The values are `Text` with one byte, or none.
    Letter,
    /// One that somebody has made with `CREATE TYPE`.
    Enum(Enum),
}

/// What the number of a [`Type::Named`] is of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Named {
    /// `regclass`, which is a table or an index.
    Relation,
    /// `regtype`
    Type,
    /// `regnamespace`
    Schema,
    /// `regproc`. No function has a number here.
    Function,
    /// `regrole`
    Role,
}

/// The type of what is in an array.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Element(Item);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum Item {
    Known(Known),
    Enum(Enum),
}

/// A place in [`Type::ELEMENTS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "u8")]
struct Known(u8);

impl TryFrom<u8> for Known {
    type Error = &'static str;

    fn try_from(index: u8) -> Result<Self, Self::Error> {
        let is_known = usize::from(index) < Type::ELEMENTS.len();
        is_known.then_some(Self(index)).ok_or("not a type")
    }
}

impl Element {
    const fn known(index: u8) -> Self {
        Self(Item::Known(Known(index)))
    }

    pub(crate) const fn ty(self) -> Type {
        match self.0 {
            Item::Known(index) => Type::ELEMENTS[index.0 as usize],
            Item::Enum(ty) => Type::Enum(ty),
        }
    }
}

impl Type {
    /// Those that a column of a table can have. Its place here is what a table stores, so new ones go to the end.
    pub(crate) const ALL: [Self; 18] = [
        Self::Bool,
        Self::Int2,
        Self::Int4,
        Self::Int8,
        Self::Numeric,
        Self::Text,
        Self::Uuid,
        Self::Timestamptz,
        Self::Date,
        Self::Real,
        Self::Double,
        Self::Timestamp,
        Self::Time,
        Self::Bytea,
        Self::Interval,
        Self::Json,
        Self::Jsonb,
        Self::Letter,
    ];

    /// Those that the items of an array can have.
    pub(crate) const ELEMENTS: [Self; 18] = [
        Self::Bool,
        Self::Int2,
        Self::Int4,
        Self::Int8,
        Self::Numeric,
        Self::Text,
        Self::Uuid,
        Self::Timestamptz,
        Self::Date,
        Self::Oid,
        Self::Real,
        Self::Double,
        Self::Timestamp,
        Self::Time,
        Self::Bytea,
        Self::Interval,
        Self::Json,
        Self::Jsonb,
    ];

    /// `text[]`
    pub(crate) const TEXTS: Self = Self::Array(Element::known(5));

    pub fn name(self) -> &'static str {
        match self {
            Self::Bool => "boolean",
            Self::Int2 => "smallint",
            Self::Int4 => "integer",
            Self::Int8 => "bigint",
            Self::Numeric => "numeric",
            Self::Text => "text",
            Self::Uuid => "uuid",
            Self::Timestamptz => "timestamp with time zone",
            Self::Date => "date",
            Self::Real => "real",
            Self::Double => "double precision",
            Self::Timestamp => "timestamp without time zone",
            Self::Time => "time without time zone",
            Self::Bytea => "bytea",
            Self::Interval => "interval",
            Self::Oid => "oid",
            Self::Named(Named::Relation) => "regclass",
            Self::Named(Named::Type) => "regtype",
            Self::Named(Named::Schema) => "regnamespace",
            Self::Named(Named::Role) => "regrole",
            Self::Named(Named::Function) => "regproc",
            Self::Vector(element) if element.ty() == Self::Oid => "oidvector",
            Self::Vector(_) => "int2vector",
            Self::Json => "json",
            Self::Jsonb => "jsonb",
            Self::Char(_) => "character",
            Self::Letter => "\"char\"",
            Self::Enum(ty) => ty.title(),
            Self::Array(element) => match element.ty() {
                Self::Bool => "boolean[]",
                Self::Int2 => "smallint[]",
                Self::Int4 => "integer[]",
                Self::Int8 => "bigint[]",
                Self::Numeric => "numeric[]",
                Self::Text => "text[]",
                Self::Uuid => "uuid[]",
                Self::Timestamptz => "timestamp with time zone[]",
                Self::Date => "date[]",
                Self::Real => "real[]",
                Self::Double => "double precision[]",
                Self::Timestamp => "timestamp without time zone[]",
                Self::Time => "time without time zone[]",
                Self::Bytea => "bytea[]",
                Self::Interval => "interval[]",
                Self::Json => "json[]",
                Self::Jsonb => "jsonb[]",
                Self::Oid => "oid[]",
                Self::Enum(ty) => ty.title_of_array(),
                Self::Named(_)
                | Self::Array(_)
                | Self::Vector(_)
                | Self::Char(_)
                | Self::Letter => {
                    unreachable!("no array has these in it")
                }
            },
        }
    }

    /// The numbers of Postgres for this type and for arrays of it.
    const fn numbers(self) -> (u32, u32) {
        match self {
            Self::Bool => (16, 1000),
            Self::Int2 => (21, 1005),
            Self::Int4 => (23, 1007),
            Self::Int8 => (20, 1016),
            Self::Numeric => (1700, 1231),
            Self::Text => (25, 1009),
            Self::Uuid => (2950, 2951),
            Self::Timestamptz => (1184, 1185),
            Self::Date => (1082, 1182),
            Self::Real => (700, 1021),
            Self::Double => (701, 1022),
            Self::Timestamp => (1114, 1115),
            Self::Time => (1083, 1183),
            Self::Bytea => (17, 1001),
            Self::Interval => (1186, 1187),
            Self::Oid => (26, 1028),
            Self::Named(Named::Relation) => (2205, 2210),
            Self::Named(Named::Type) => (2206, 2211),
            Self::Named(Named::Schema) => (4089, 4090),
            Self::Named(Named::Role) => (4096, 4097),
            Self::Named(Named::Function) => (24, 1008),
            Self::Json => (114, 199),
            Self::Jsonb => (3802, 3807),
            Self::Char(_) => (1042, 1014),
            Self::Letter => (18, 1002),
            Self::Array(_) | Self::Enum(_) => (0, 0),
            Self::Vector(element) => match element.ty() {
                Self::Oid => (30, 1013),
                _ => (22, 1006),
            },
        }
    }

    /// The number by which clients know the type.
    pub(crate) fn oid(self) -> u32 {
        match self {
            Self::Enum(ty) => ty.id().oid(),
            Self::Array(Element(Item::Enum(ty))) => ty.id().oid() + 1,
            Self::Array(element) => element.ty().numbers().1,
            ty => ty.numbers().0,
        }
    }

    /// Not for those of [`Types`](super::enums::Types).
    pub(crate) fn from_oid(oid: u32) -> Option<Self> {
        // Other types of Postgres for text: varchar and name.
        match oid {
            18 => return Some(Self::Letter),
            1043 | 19 => return Some(Self::Text),
            1042 => return Some(Self::Char(0)),
            1015 | 1014 | 1003 | 1002 => return Self::Text.array(),
            22 => return Self::Int2.vector(),
            30 => return Self::Oid.vector(),
            _ => {}
        }
        let named = [
            Named::Relation,
            Named::Type,
            Named::Schema,
            Named::Function,
            Named::Role,
        ];
        let named = named.map(Self::Named);
        let mut types = Self::ELEMENTS.into_iter().chain(named);
        types.find_map(|ty| match ty.numbers() {
            (own, _) if own == oid => Some(ty),
            (_, array) if array == oid => ty.array(),
            _ => None,
        })
    }

    /// The type of arrays of this one, or `None` if it is an array itself.
    pub(crate) fn array(self) -> Option<Self> {
        match self {
            Self::Char(_) | Self::Letter => return Self::Text.array(),
            Self::Enum(ty) => return Some(Self::Array(Element(Item::Enum(ty)))),
            _ => {}
        }
        let index = Self::ELEMENTS.iter().position(|ty| *ty == self)?;
        Some(Self::Array(Element::known(index as u8)))
    }

    fn vector(self) -> Option<Self> {
        match self.array()? {
            Self::Array(element) => Some(Self::Vector(element)),
            _ => None,
        }
    }

    /// Whether equal values can look different, as 1 and 1.0 do, or 0 and -0, or a day and 24 hours.
    pub(crate) fn has_equal_forms(self) -> bool {
        let ty = self.element().unwrap_or(self);
        matches!(ty, Self::Numeric | Self::Interval | Self::Jsonb) || ty.is_float()
    }

    /// The type of what is in the array, if it is one.
    pub(crate) fn element(self) -> Option<Self> {
        match self {
            Self::Array(element) | Self::Vector(element) => Some(element.ty()),
            _ => None,
        }
    }

    /// The type itself, or that of the items, if somebody has made it.
    pub(crate) fn enumeration(self) -> Option<Enum> {
        match self.element().unwrap_or(self) {
            Self::Enum(ty) => Some(ty),
            _ => None,
        }
    }

    /// The same with another definition of the type that [`Self::enumeration`] returns.
    pub(crate) fn with_enumeration(self, new: Enum) -> Self {
        match self {
            Self::Enum(_) => Self::Enum(new),
            _ => Self::Array(Element(Item::Enum(new))),
        }
    }

    pub(crate) fn is_integer(self) -> bool {
        self.integer_range().is_some()
    }

    pub(crate) fn is_number(self) -> bool {
        self.is_exact() || self.is_float()
    }

    /// Whether it is a number that is stored exactly, so that sums don't depend on the order.
    pub(crate) fn is_exact(self) -> bool {
        self.is_integer() || self == Self::Numeric
    }

    /// Whether its values are texts, which can be compared with those of the other such types.
    pub(crate) fn is_text(self) -> bool {
        matches!(self, Self::Text | Self::Char(_) | Self::Letter)
    }

    /// What it is for functions and operators that take a text.
    pub(crate) fn without_length(self) -> Self {
        match self {
            Self::Char(_) | Self::Letter => Self::Text,
            ty => ty,
        }
    }

    pub(crate) fn is_float(self) -> bool {
        matches!(self, Self::Real | Self::Double)
    }

    /// Whether it says when something is, so that it can be compared with others that do.
    pub(crate) fn is_moment(self) -> bool {
        matches!(self, Self::Date | Self::Timestamp | Self::Timestamptz)
    }

    /// Whether it is a number in the system tables.
    pub(crate) fn is_oid(self) -> bool {
        matches!(self, Self::Oid | Self::Named(_))
    }

    /// The lowest and highest number of an integer type.
    pub(crate) fn integer_range(self) -> Option<(i64, i64)> {
        match self {
            Self::Int2 => Some((i16::MIN.into(), i16::MAX.into())),
            Self::Int4 => Some((i32::MIN.into(), i32::MAX.into())),
            Self::Int8 => Some((i64::MIN, i64::MAX)),
            _ => None,
        }
    }
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Values of all integer types are `Int`. The type itself is known from the context.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Numeric(BigDecimal),
    Text(String),
    Uuid(Uuid),
    /// Microseconds since the Unix epoch.
    Timestamptz(i64),
    /// Days since the Unix epoch.
    Date(i32),
    Real(Real),
    Double(Double),
    /// Microseconds since the first moment of 1970, wherever that is.
    Timestamp(i64),
    /// Microseconds since the day began. The end of the day, 24:00, is one too.
    Time(i64),
    Bytea(Vec<u8>),
    Interval(Interval),
    Jsonb(Jsonb),
    Enum(Label),
    /// Only with one dimension, and numbered from 1. All that aren't null have the same type.
    Array(Arc<[Value]>),
}

/// A text with spaces up to this many characters.
fn padded(text: &str, length: u32) -> String {
    let missing = (length as usize).saturating_sub(text.chars().count());
    text.to_string() + &" ".repeat(missing)
}

impl From<&str> for Value {
    fn from(text: &str) -> Self {
        Self::Text(text.into())
    }
}

impl Value {
    /// `infinity` as a day or moment, which is later than all others, or `-infinity`. They have the largest and the
    /// smallest number, as in Postgres.
    pub(crate) fn infinity(ty: Type, is_later: bool) -> Self {
        let micros = if is_later { i64::MAX } else { i64::MIN };
        match ty {
            Type::Date => Self::Date(if is_later { i32::MAX } else { i32::MIN }),
            Type::Timestamp => Self::Timestamp(micros),
            _ => Self::Timestamptz(micros),
        }
    }

    /// Whether this is `infinity`, or with `Some(false)` `-infinity`.
    pub(crate) fn infinite(&self) -> Option<bool> {
        match self {
            Self::Date(i32::MAX) | Self::Timestamp(i64::MAX) | Self::Timestamptz(i64::MAX) => {
                Some(true)
            }
            Self::Date(i32::MIN) | Self::Timestamp(i64::MIN) | Self::Timestamptz(i64::MIN) => {
                Some(false)
            }
            _ => None,
        }
    }

    pub(crate) fn is_null(&self) -> bool {
        *self == Self::Null
    }

    /// A timestamp from a shard, without what is less than a microsecond.
    pub(crate) fn from_time(time: Time) -> Self {
        Self::Timestamptz((time.get() / 1_000) as i64)
    }

    /// Orders two values of the same type. Nulls come last. Text is ordered by its bytes.
    pub(crate) fn order(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Greater,
            (_, Self::Null) => Ordering::Less,
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Numeric(a), Self::Numeric(b)) => a.cmp(b),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            (Self::Uuid(a), Self::Uuid(b)) => a.cmp(b),
            (Self::Timestamptz(a), Self::Timestamptz(b)) => a.cmp(b),
            (Self::Date(a), Self::Date(b)) => a.cmp(b),
            (Self::Real(a), Self::Real(b)) => a.cmp(b),
            (Self::Double(a), Self::Double(b)) => a.cmp(b),
            (Self::Timestamp(a), Self::Timestamp(b)) => a.cmp(b),
            (Self::Time(a), Self::Time(b)) => a.cmp(b),
            (Self::Bytea(a), Self::Bytea(b)) => a.cmp(b),
            (Self::Interval(a), Self::Interval(b)) => a.cmp(b),
            (Self::Jsonb(a), Self::Jsonb(b)) => a.cmp(b),
            (Self::Enum(a), Self::Enum(b)) => a.cmp(b),
            (Self::Array(a), Self::Array(b)) => {
                let mut pairs = a.iter().zip(&**b).map(|(a, b)| a.order(b));
                let differ = pairs.find(|order| order.is_ne());
                differ.unwrap_or_else(|| a.len().cmp(&b.len()))
            }
            _ => unreachable!("{self:?} and {other:?} have different types"),
        }
    }

    /// Makes an array, unless it is too large. Queries within queries can double one at every level.
    pub(crate) fn array(items: Vec<Self>) -> Result<Self, SqlError> {
        check_array_size(size_of_values(&items))?;
        Ok(Self::Array(items.into()))
    }

    /// Reads a number in SQL, which has the smallest type with room for it.
    pub(super) fn of_number(text: &str) -> Result<(Self, Type), SqlError> {
        let integer = [Type::Int4, Type::Int8]
            .into_iter()
            .find_map(|ty| Some((Self::parse(text, ty).ok()?, ty)));
        match integer {
            Some(found) => Ok(found),
            None => Ok((Self::parse(text, Type::Numeric)?, Type::Numeric)),
        }
    }

    /// Reads the text form of a value.
    pub(crate) fn parse(text: &str, ty: Type) -> Result<Self, SqlError> {
        let invalid = || {
            // Postgres has these two without the rest of the name here.
            let name = match ty {
                Type::Timestamp => "timestamp",
                Type::Time => "time",
                ty => ty.name(),
            };
            let message = format!("invalid input syntax for type {name}: \"{text}\"");
            SqlError::new(code::INVALID_TEXT, message)
        };
        let trimmed = text.trim();
        Ok(match ty {
            Type::Text => Self::Text(checked_text(text)?.into()),
            Type::Char(_) => Self::Text(checked_text(text)?.trim_end_matches(' ').into()),
            Type::Letter => {
                // Like Postgres, which has room for no more.
                let first = checked_text(text)?.chars().next();
                Self::Text(
                    first
                        .filter(char::is_ascii)
                        .map_or(String::new(), Into::into),
                )
            }
            Type::Json => {
                json::check(checked_text(text)?)?;
                Self::Text(text.into())
            }
            Type::Jsonb => Self::Jsonb(Jsonb::parse(checked_text(text)?)?),
            Type::Bool => match trimmed.to_ascii_lowercase().as_str() {
                "t" | "true" | "y" | "yes" | "on" | "1" => Self::Bool(true),
                "f" | "false" | "n" | "no" | "off" | "0" => Self::Bool(false),
                _ => return Err(invalid()),
            },
            Type::Int2 | Type::Int4 | Type::Int8 => {
                let digits = trimmed.strip_prefix(['-', '+']).unwrap_or(trimmed);
                if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid());
                }
                let n = trimmed.parse().map_err(|_| out_of_range(ty))?;
                integer(n, ty)?
            }
            // Names are looked up by the functions in `system.rs`.
            // Postgres takes the bits.
            Type::Oid
                if trimmed.starts_with('-')
                    && trimmed[1..].bytes().all(|b| b.is_ascii_digit())
                    && trimmed.len() > 1 =>
            {
                let n = trimmed.parse::<i32>().map_err(|_| out_of_range(ty))?;
                Self::Int((n as u32).into())
            }
            Type::Oid | Type::Named(_) => match trimmed.parse::<u32>() {
                Ok(n) => Self::Int(n.into()),
                Err(_) if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) => {
                    return Err(out_of_range(ty));
                }
                Err(_) => return Err(invalid()),
            },
            Type::Numeric => Self::Numeric(parse_numeric(trimmed).ok_or_else(invalid)??),
            // The library also knows a form that starts with `urn:uuid:`, but Postgres doesn't.
            Type::Uuid if trimmed.starts_with(['u', 'U']) => return Err(invalid()),
            Type::Uuid => Self::Uuid(trimmed.parse().map_err(|_| invalid())?),
            Type::Real => Self::Real(Real::parse(trimmed).ok_or_else(invalid)??),
            Type::Double => Self::Double(Double::parse(trimmed).ok_or_else(invalid)??),
            Type::Bytea => Self::Bytea(parse_bytea(text)?),
            Type::Interval => Self::Interval(Interval::parse(text, None)?),
            Type::Enum(ty) => ty.parse(text)?,
            Type::Timestamptz | Type::Timestamp | Type::Date
                if infinity_named(trimmed).is_some() =>
            {
                Self::infinity(ty, infinity_named(trimmed) == Some(true))
            }
            Type::Timestamptz | Type::Timestamp | Type::Date | Type::Time => {
                let parsed = match ty {
                    Type::Date => parse_date(trimmed).map(Self::Date),
                    Type::Time => parse_time(trimmed).map(Self::Time),
                    Type::Timestamp => parse_timestamp(trimmed, false).map(Self::Timestamp),
                    _ => parse_timestamp(trimmed, true).map(Self::Timestamptz),
                };
                parsed.map_err(|kind| match kind {
                    ParseErrorKind::OutOfRange => {
                        let message = format!("date/time field value out of range: \"{text}\"");
                        SqlError::new(code::DATETIME_OUT_OF_RANGE, message)
                    }
                    _ => SqlError::new(code::INVALID_DATETIME, invalid().message),
                })?
            }
            Type::Vector(element) => {
                let items = trimmed.split_ascii_whitespace();
                let items = items.map(|item| Self::parse(item, element.ty()));
                Self::array(items.collect::<Result<_, _>>()?)?
            }
            Type::Array(element) => {
                let items = split_array(text)?.into_iter();
                let items = items.map(|item| match item {
                    None => Ok(Self::Null),
                    Some(item) => Self::parse(&item, element.ty()),
                });
                Self::array(items.collect::<Result<_, _>>()?)?
            }
        })
    }

    /// Converts between types. `from` is the type of this value.
    pub(crate) fn cast(self, from: Type, to: Type) -> Result<Self, SqlError> {
        Ok(match (self, to) {
            (Self::Null, _) => Self::Null,
            (value, _) if from == to => value,
            (Self::Text(letter), Type::Int4) if from == Type::Letter => {
                Self::Int(letter.bytes().next().unwrap_or(0).into())
            }
            (Self::Int(n), Type::Letter) => match u8::try_from(n) {
                Ok(0) => Self::Text(String::new()),
                Ok(n) if n.is_ascii() => Self::Text(char::from(n).into()),
                _ if i8::try_from(n).is_ok() => {
                    let what = "a \"char\" that isn't an ASCII character";
                    return Err(SqlError::unsupported(what));
                }
                _ => return Err(out_of_range(to)),
            },
            (Self::Int(n), Type::Numeric) => Self::Numeric(n.into()),
            (Self::Int(n), Type::Bool) if from == Type::Int4 => Self::Bool(n != 0),
            // Postgres only looks at the bits here.
            (Self::Int(n), Type::Int4) if from.is_oid() => Self::Int((n as i32).into()),
            (Self::Int(n), to) if to.is_integer() => integer(n, to)?,
            (Self::Bool(b), Type::Int4) => Self::Int(b.into()),
            (Self::Int(n), to) if to.is_oid() => match u32::try_from(n) {
                Ok(n) => Self::Int(n.into()),
                // Postgres takes the bits of a smaller number.
                Err(_) if from != Type::Int8 && n < 0 => Self::Int(n + (1 << 32)),
                Err(_) => return Err(out_of_range(to)),
            },
            (Self::Numeric(n), to) if to.is_integer() => {
                let n = n.with_scale_round(0, RoundingMode::HalfUp);
                integer(n.to_i64().ok_or_else(|| out_of_range(to))?, to)?
            }
            (Self::Int(n), Type::Real) => Self::Real(Real(n as f32)),
            (Self::Int(n), Type::Double) => Self::Double(Double(n as f64)),
            (Self::Numeric(n), Type::Real | Type::Double) => Self::parse(&n.to_string(), to)?,
            (Self::Real(n), Type::Double) => Self::Double(Double(n.0.into())),
            (Self::Double(n), Type::Real) => {
                let (is_infinite, is_zero) = (n.0.is_infinite(), n.0 == 0.0);
                Self::Real(Real::checked(n.0 as f32, is_infinite, is_zero)?)
            }
            (Self::Real(n), Type::Numeric) => Self::Numeric(decimal(&format!("{:.5e}", n.0))?),
            (Self::Double(n), Type::Numeric) => Self::Numeric(decimal(&format!("{:.14e}", n.0))?),
            (Self::Real(n), to) if to.is_integer() => integer_near(n.0.into(), to)?,
            (Self::Double(n), to) if to.is_integer() => integer_near(n.0, to)?,
            (Self::Text(text), Type::Text) => Self::Text(text),
            (Self::Text(text), to) => Self::parse(&text, to)?,
            (Self::Jsonb(json), Type::Json) => Self::Text(json.as_str().into()),
            (Self::Jsonb(json), to) if to.is_number() || to == Type::Bool => json.cast(to)?,
            (value, Type::Text) if matches!(from, Type::Vector(_)) => {
                Self::Text(value.to_text(from))
            }
            (Self::Array(items), Type::Array(to)) => {
                let from = from.element().expect("it is an array");
                let items = items.iter().map(|item| item.clone().cast(from, to.ty()));
                Self::array(items.collect::<Result<_, _>>()?)?
            }
            (value @ (Self::Date(_) | Self::Timestamp(_) | Self::Timestamptz(_)), to)
                if to != Type::Text && value.infinite().is_some() =>
            {
                let is_later = value.infinite() == Some(true);
                match to {
                    Type::Date | Type::Timestamp | Type::Timestamptz => {
                        Self::infinity(to, is_later)
                    }
                    Type::Time => Self::Null,
                    to => value.cast(from, Type::Text)?.cast(Type::Text, to)?,
                }
            }
            // Days are those of UTC, like everything that shows a time.
            (Self::Date(day), Type::Timestamptz) => {
                Self::Timestamptz(i64::from(day) * MICROS_PER_DAY)
            }
            (Self::Date(day), Type::Timestamp) => Self::Timestamp(i64::from(day) * MICROS_PER_DAY),
            (Self::Timestamptz(t) | Self::Timestamp(t), Type::Date) => {
                date(t.div_euclid(MICROS_PER_DAY))?
            }
            (Self::Timestamptz(t) | Self::Timestamp(t), Type::Time) => {
                Self::Time(t.rem_euclid(MICROS_PER_DAY))
            }
            (Self::Time(micros), Type::Interval) => Self::Interval(Interval {
                micros,
                ..Interval::default()
            }),
            (Self::Interval(span), Type::Time) => {
                Self::Time(span.micros.rem_euclid(MICROS_PER_DAY))
            }
            (Self::Timestamptz(t), Type::Timestamp) => Self::Timestamp(t),
            (Self::Timestamp(t), Type::Timestamptz) => Self::Timestamptz(t),
            (value, Type::Text) => Self::Text(match value {
                Self::Bool(b) => b.to_string(),
                value => value.to_string(),
            }),
            (value, Type::Char(_) | Type::Letter) => {
                value.cast(from, Type::Text)?.cast(Type::Text, to)?
            }
            _ => {
                let message = format!("cannot cast type {from} to {to}");
                return Err(SqlError::new(code::NO_FUNCTION, message));
            }
        })
    }

    /// Whether [`cast`](Self::cast) has a conversion between these types.
    pub(crate) fn can_cast(from: Type, to: Type) -> bool {
        if let (Some(from), Type::Array(to)) = (from.element(), to) {
            return Self::can_cast(from, to.ty());
        }
        // This one is a number for Postgres.
        if from == Type::Letter && !to.is_text() || to == Type::Letter && !from.is_text() {
            return from == Type::Int4 || to == Type::Int4;
        }
        from == to
            || from.is_text()
            || to.is_text()
            || from.is_number() && to.is_number()
            || from.is_oid() && (to.is_oid() || matches!(to, Type::Int4 | Type::Int8))
            || from.is_integer() && to.is_oid()
            || from.is_moment() && to.is_moment()
            || from == Type::Jsonb && (to.is_number() || to == Type::Bool)
            || matches!(
                (from, to),
                (Type::Json, Type::Jsonb)
                    | (Type::Jsonb, Type::Json)
                    | (Type::Int4, Type::Bool)
                    | (Type::Bool, Type::Int4)
                    | (
                        Type::Timestamptz | Type::Timestamp | Type::Interval,
                        Type::Time
                    )
                    | (Type::Time, Type::Interval)
            )
    }

    /// The format of the text protocol. Not for nulls, which have no text.
    pub(crate) fn to_text(&self, ty: Type) -> String {
        match (self, ty) {
            (Self::Array(items), Type::Vector(_)) => {
                let items: Vec<_> = items.iter().map(Self::to_string).collect();
                items.join(" ")
            }
            (Self::Text(text), Type::Char(length)) => padded(text, length),
            _ => self.to_string(),
        }
    }

    /// The format of the binary protocol. Not for nulls, which have no bytes.
    pub(crate) fn to_binary(&self, ty: Type, out: &mut Vec<u8>) {
        match self {
            Self::Null => {}
            Self::Bool(b) => out.push((*b).into()),
            Self::Int(n) => match ty {
                Type::Int2 => out.extend((*n as i16).to_be_bytes()),
                Type::Int4 => out.extend((*n as i32).to_be_bytes()),
                ty if ty.is_oid() => out.extend((*n as u32).to_be_bytes()),
                _ => out.extend(n.to_be_bytes()),
            },
            Self::Numeric(n) => numeric_to_binary(n, out),
            Self::Text(text) => match ty {
                Type::Char(length) => out.extend(padded(text, length).as_bytes()),
                Type::Letter if text.is_empty() => out.push(0),
                _ => out.extend(text.as_bytes()),
            },
            Self::Uuid(id) => out.extend(id.as_bytes()),
            // Those have the same numbers there.
            Self::Timestamptz(t) | Self::Timestamp(t) if self.infinite().is_some() => {
                out.extend(t.to_be_bytes());
            }
            Self::Date(day) if self.infinite().is_some() => out.extend(day.to_be_bytes()),
            Self::Timestamptz(t) => out.extend((t - POSTGRES_EPOCH).to_be_bytes()),
            Self::Date(day) => out.extend((day - POSTGRES_EPOCH_DAY).to_be_bytes()),
            Self::Real(n) => out.extend(n.0.to_be_bytes()),
            Self::Double(n) => out.extend(n.0.to_be_bytes()),
            Self::Timestamp(t) => out.extend((t - POSTGRES_EPOCH).to_be_bytes()),
            Self::Time(t) => out.extend(t.to_be_bytes()),
            Self::Bytea(bytes) => out.extend(bytes),
            Self::Enum(label) => out.extend(label.name.as_bytes()),
            Self::Jsonb(json) => {
                // The version of this form
                out.push(1);
                out.extend(json.as_str().as_bytes());
            }
            Self::Interval(span) => {
                out.extend(span.micros.to_be_bytes());
                out.extend(span.days.to_be_bytes());
                out.extend(span.months.to_be_bytes());
            }
            Self::Array(items) => {
                let element = ty.element().expect("it is an array");
                let dimensions = i32::from(!items.is_empty());
                let has_null = i32::from(items.iter().any(Self::is_null));
                out.extend(dimensions.to_be_bytes());
                out.extend(has_null.to_be_bytes());
                out.extend(element.oid().to_be_bytes());
                if items.is_empty() {
                    return;
                }
                out.extend((items.len() as i32).to_be_bytes());
                let first = i32::from(!matches!(ty, Type::Vector(_)));
                out.extend(first.to_be_bytes());
                for item in &**items {
                    let start = out.len();
                    out.extend((-1_i32).to_be_bytes());
                    if !item.is_null() {
                        item.to_binary(element, out);
                        let len = (out.len() - start - 4) as i32;
                        out[start..start + 4].copy_from_slice(&len.to_be_bytes());
                    }
                }
            }
        }
    }

    pub(crate) fn from_binary(bytes: &[u8], ty: Type) -> Result<Self, SqlError> {
        let value = match ty {
            Type::Bool => match bytes {
                [b] => Some(Self::Bool(*b != 0)),
                _ => None,
            },
            Type::Int2 => bytes
                .try_into()
                .ok()
                .map(|b| Self::Int(i16::from_be_bytes(b).into())),
            Type::Int4 => bytes
                .try_into()
                .ok()
                .map(|b| Self::Int(i32::from_be_bytes(b).into())),
            Type::Oid | Type::Named(_) => bytes
                .try_into()
                .ok()
                .map(|b| Self::Int(u32::from_be_bytes(b).into())),
            Type::Int8 => bytes
                .try_into()
                .ok()
                .map(|b| Self::Int(i64::from_be_bytes(b))),
            Type::Numeric => match numeric_from_binary(bytes) {
                Some(n) => Some(Self::Numeric(check_numeric(n)?)),
                None => None,
            },
            Type::Text => match std::str::from_utf8(bytes) {
                Ok(text) => Some(Self::Text(checked_text(text)?.into())),
                Err(_) => None,
            },
            Type::Letter if bytes == [0] => Some(Self::Text(String::new())),
            Type::Letter if bytes.len() != 1 => None,
            Type::Char(_) | Type::Letter | Type::Enum(_) => match std::str::from_utf8(bytes) {
                Ok(text) => Some(Self::parse(text, ty)?),
                Err(_) => None,
            },
            Type::Uuid => Uuid::from_slice(bytes).ok().map(Self::Uuid),
            Type::Timestamptz | Type::Timestamp | Type::Date
                if infinity_of_bytes(bytes, ty).is_some() =>
            {
                infinity_of_bytes(bytes, ty).map(|is_later| Self::infinity(ty, is_later))
            }
            Type::Timestamptz | Type::Timestamp => bytes
                .try_into()
                .ok()
                .and_then(|b| i64::from_be_bytes(b).checked_add(POSTGRES_EPOCH))
                .filter(|t| DateTime::from_timestamp_micros(*t).is_some())
                .map(match ty {
                    Type::Timestamp => Self::Timestamp,
                    _ => Self::Timestamptz,
                }),
            Type::Time => bytes
                .try_into()
                .ok()
                .map(i64::from_be_bytes)
                .filter(|t| (0..=MICROS_PER_DAY).contains(t))
                .map(Self::Time),
            Type::Real => bytes
                .try_into()
                .ok()
                .map(|b| Self::Real(Real(f32::from_be_bytes(b)))),
            Type::Double => bytes
                .try_into()
                .ok()
                .map(|b| Self::Double(Double(f64::from_be_bytes(b)))),
            Type::Bytea => Some(Self::Bytea(bytes.into())),
            Type::Interval => bytes.try_into().ok().map(|b: [u8; 16]| {
                // The length of the array says how long the parts are.
                let all = u128::from_be_bytes(b);
                Self::Interval(Interval {
                    micros: (all >> 64) as i64,
                    days: (all >> 32) as i32,
                    months: all as i32,
                })
            }),
            Type::Date => bytes
                .try_into()
                .ok()
                .map(|b| i64::from(i32::from_be_bytes(b)) + i64::from(POSTGRES_EPOCH_DAY))
                .and_then(|day| date(day).ok()),
            Type::Json => match std::str::from_utf8(bytes) {
                Ok(text) => Some(Self::parse(text, ty)?),
                Err(_) => None,
            },
            Type::Jsonb => match bytes.split_first() {
                Some((1, text)) => match std::str::from_utf8(text) {
                    Ok(text) => Some(Self::parse(text, ty)?),
                    Err(_) => None,
                },
                _ => None,
            },
            // Nobody has a reason to send one.
            Type::Vector(_) => None,
            Type::Array(element) => match array_items(bytes)? {
                Some(items) => {
                    let items = items.into_iter().map(|item| match item {
                        None => Ok(Self::Null),
                        Some(bytes) => Self::from_binary(bytes, element.ty()),
                    });
                    Some(Self::array(items.collect::<Result<_, _>>()?)?)
                }
                None => None,
            },
        };
        value.ok_or_else(|| {
            let message = format!("invalid binary value for type {ty}");
            SqlError::new(code::INVALID_BINARY, message)
        })
    }

    /// The form in which rows are stored. It can be read back without the type.
    pub(crate) fn store(&self, out: &mut Vec<u8>) {
        let mut put = |tag, bytes: &[u8]| {
            out.push(tag);
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(bytes);
        };
        match self {
            Self::Null => out.push(0),
            Self::Bool(b) => out.extend_from_slice(&[1, (*b).into()]),
            Self::Int(n) => {
                out.push(2);
                out.extend_from_slice(&n.to_le_bytes());
            }
            Self::Numeric(n) => {
                let (digits, scale) = n.as_bigint_and_exponent();
                let mut bytes = (scale as i32).to_le_bytes().to_vec();
                bytes.extend(digits.to_signed_bytes_le());
                put(3, &bytes);
            }
            Self::Text(text) => put(4, text.as_bytes()),
            Self::Uuid(id) => {
                out.push(5);
                out.extend_from_slice(id.as_bytes());
            }
            Self::Timestamptz(t) => {
                out.push(6);
                out.extend_from_slice(&t.to_le_bytes());
            }
            Self::Date(day) => {
                out.push(7);
                out.extend_from_slice(&day.to_le_bytes());
            }
            Self::Real(n) => {
                out.push(9);
                out.extend_from_slice(&n.0.to_le_bytes());
            }
            Self::Double(n) => {
                out.push(10);
                out.extend_from_slice(&n.0.to_le_bytes());
            }
            Self::Timestamp(t) => {
                out.push(11);
                out.extend_from_slice(&t.to_le_bytes());
            }
            Self::Time(t) => {
                out.push(12);
                out.extend_from_slice(&t.to_le_bytes());
            }
            Self::Bytea(bytes) => put(13, bytes),
            Self::Jsonb(json) => put(15, json.as_str().as_bytes()),
            Self::Enum(label) => {
                out.push(16);
                out.extend_from_slice(&label.order.to_le_bytes());
                out.extend_from_slice(&(label.name.len() as u32).to_le_bytes());
                out.extend_from_slice(label.name.as_bytes());
            }
            Self::Interval(span) => {
                out.push(14);
                out.extend_from_slice(&span.months.to_le_bytes());
                out.extend_from_slice(&span.days.to_le_bytes());
                out.extend_from_slice(&span.micros.to_le_bytes());
            }
            Self::Array(items) => {
                out.push(8);
                out.extend_from_slice(&(items.len() as u32).to_le_bytes());
                items.iter().for_each(|item| item.store(out));
            }
        }
    }

    /// The form that a value has in a key, which must not be null. The bytes of two values of the same
    /// type have the same order as the values, and equal values have equal bytes. No value's bytes are
    /// the beginning of another's, so this also holds for several values in a row.
    pub(crate) fn store_sorted(&self, out: &mut Vec<u8>) {
        // The lowest number has only zero bits.
        let of_int = |n: i64| (n as u64 ^ 1 << 63).to_be_bytes();
        match self {
            Self::Null => unreachable!("a key has no nulls"),
            Self::Array(_) => unreachable!("a key has no arrays"),
            Self::Jsonb(_) => unreachable!("a key has no JSON"),
            Self::Bool(b) => out.push((*b).into()),
            Self::Int(n) | Self::Timestamptz(n) | Self::Timestamp(n) | Self::Time(n) => {
                out.extend(of_int(*n));
            }
            Self::Date(day) => out.extend((*day as u32 ^ 1 << 31).to_be_bytes()),
            Self::Numeric(n) => store_sorted_numeric(n, out),
            Self::Real(n) => out.extend(n.sorted_bytes()),
            Self::Double(n) => out.extend(n.sorted_bytes()),
            Self::Text(text) => store_sorted_bytes(text.as_bytes(), out),
            Self::Bytea(bytes) => store_sorted_bytes(bytes, out),
            Self::Interval(span) => out.extend(span.sorted_bytes()),
            Self::Uuid(id) => out.extend(id.as_bytes()),
            Self::Enum(label) => out.extend(of_int(label.order)),
        }
    }

    /// Whether [`Self::load_sorted`] can give back the values of a type as they were. Numerics lose the zeros at their
    /// end, floating point numbers the sign of a zero, and intervals which
    /// days are months.
    pub(crate) fn is_whole_in_keys(ty: Type) -> bool {
        match ty {
            Type::Bool | Type::Int2 | Type::Int4 | Type::Int8 | Type::Uuid => true,
            Type::Text | Type::Char(_) | Type::Letter | Type::Enum(_) => true,
            Type::Timestamptz | Type::Date | Type::Timestamp | Type::Time | Type::Bytea => true,
            Type::Numeric | Type::Real | Type::Double | Type::Interval => false,
            // No index has these.
            Type::Json | Type::Jsonb | Type::Array(_) => false,
            // No column of a table has these.
            Type::Oid | Type::Named(_) | Type::Vector(_) => false,
        }
    }

    /// Takes one value off the front of `input` that [`Self::store_sorted`] has put there.
    pub(crate) fn load_sorted(input: &mut &[u8], ty: Type) -> Option<Self> {
        fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
            let (head, rest) = input.split_first_chunk::<N>()?;
            *input = rest;
            Some(*head)
        }
        let int = |input: &mut &[u8]| Some((u64::from_be_bytes(take(input)?) ^ 1 << 63) as i64);
        Some(match ty {
            Type::Bool => Self::Bool(take::<1>(input)? != [0]),
            Type::Int2 | Type::Int4 | Type::Int8 => Self::Int(int(input)?),
            Type::Timestamptz => Self::Timestamptz(int(input)?),
            Type::Timestamp => Self::Timestamp(int(input)?),
            Type::Time => Self::Time(int(input)?),
            Type::Date => Self::Date((u32::from_be_bytes(take(input)?) ^ 1 << 31) as i32),
            Type::Uuid => Self::Uuid(Uuid::from_bytes(take(input)?)),
            Type::Text | Type::Char(_) | Type::Letter => {
                Self::Text(String::from_utf8(load_sorted_bytes(input)?).ok()?)
            }
            Type::Bytea => Self::Bytea(load_sorted_bytes(input)?),
            Type::Enum(ty) => Self::Enum(ty.definition().label_at(int(input)?)?.clone()),
            _ => return None,
        })
    }

    /// Does the same as [`Self::load`] without the value.
    pub(crate) fn skip(input: &mut &[u8]) -> Option<()> {
        let (tag, rest) = input.split_first()?;
        let len = match tag {
            0 => 0,
            1 => 1,
            2 | 6 | 10 | 11 | 12 => 8,
            3 | 4 | 13 | 15 => 4 + u32::from_le_bytes(*rest.first_chunk()?) as usize,
            5 | 14 => 16,
            7 | 9 => 4,
            _ => return Self::load(input).map(|_| ()),
        };
        *input = rest.get(len..)?;
        Some(())
    }

    /// Does the same as [`Self::load`]. Integers, which are the most common, are written right to their place, and a text
    /// or a short numeric takes the memory of the one before.
    pub(crate) fn load_from(&mut self, input: &mut &[u8]) -> Option<()> {
        if let Some((&[2, ref n @ ..], rest)) = input.split_first_chunk::<9>() {
            *input = rest;
            *self = Self::Int(i64::from_le_bytes(*n));
        } else if let (Self::Text(text), Some((4, rest))) = (&mut *self, input.split_first())
            && text.capacity() <= MAX_KEPT_TEXT
        {
            let (len, rest) = rest.split_first_chunk::<4>()?;
            let (new, rest) = rest.split_at_checked(u32::from_le_bytes(*len) as usize)?;
            text.clear();
            text.push_str(std::str::from_utf8(new).ok()?);
            *input = rest;
        } else if let Self::Numeric(before) = &mut *self
            && let Some((digits, scale, rest)) = short_numeric(input)
        {
            let (mut kept, _) = std::mem::take(before).into_bigint_and_exponent();
            let sign = match digits.signum() {
                -1 => Sign::Minus,
                0 => Sign::NoSign,
                _ => Sign::Plus,
            };
            let digits = digits.unsigned_abs();
            let parts = [0, 32, 64, 96].map(|place| (digits >> place) as u32);
            kept.assign_from_slice(sign, &parts);
            *before = BigDecimal::new(kept, scale.into());
            *input = rest;
        } else {
            *self = Self::load(input)?;
        }
        Some(())
    }

    /// Takes one stored value off the front of `input`.
    pub(crate) fn load(input: &mut &[u8]) -> Option<Self> {
        fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
            let (head, rest) = input.split_first_chunk::<N>()?;
            *input = rest;
            Some(*head)
        }
        fn bytes<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
            let len = u32::from_le_bytes(take(input)?);
            let (head, rest) = input.split_at_checked(len as usize)?;
            *input = rest;
            Some(head)
        }
        Some(match take(input)? {
            [0] => Self::Null,
            [1] => Self::Bool(take::<1>(input)? != [0]),
            [2] => Self::Int(i64::from_le_bytes(take(input)?)),
            [3] => {
                let mut bytes = bytes(input)?;
                let scale = i32::from_le_bytes(take(&mut bytes)?);
                let digits = BigInt::from_signed_bytes_le(bytes);
                Self::Numeric(BigDecimal::new(digits, scale.into()))
            }
            [4] => Self::Text(std::str::from_utf8(bytes(input)?).ok()?.into()),
            [5] => Self::Uuid(Uuid::from_bytes(take(input)?)),
            [6] => Self::Timestamptz(i64::from_le_bytes(take(input)?)),
            [7] => Self::Date(i32::from_le_bytes(take(input)?)),
            [9] => Self::Real(Real(f32::from_le_bytes(take(input)?))),
            [10] => Self::Double(Double(f64::from_le_bytes(take(input)?))),
            [11] => Self::Timestamp(i64::from_le_bytes(take(input)?)),
            [12] => Self::Time(i64::from_le_bytes(take(input)?)),
            [13] => Self::Bytea(bytes(input)?.into()),
            [15] => Self::Jsonb(Jsonb::from_stored(std::str::from_utf8(bytes(input)?).ok()?)),
            [16] => Self::Enum(Label {
                order: i64::from_le_bytes(take(input)?),
                name: std::str::from_utf8(bytes(input)?).ok()?.into(),
            }),
            [14] => Self::Interval(Interval {
                months: i32::from_le_bytes(take(input)?),
                days: i32::from_le_bytes(take(input)?),
                micros: i64::from_le_bytes(take(input)?),
            }),
            [8] => {
                let count = u32::from_le_bytes(take(input)?);
                let items = (0..count).map(|_| {
                    // Looked at first, because arrays in arrays could need any depth of the stack.
                    (input.first() != Some(&8)).then(|| Self::load(input))?
                });
                Self::Array(items.collect::<Option<_>>()?)
            }
            _ => return None,
        })
    }
}

/// In the stored form, which keeps the decimal places of a numeric.
impl Serialize for Value {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut bytes = Vec::new();
        self.store(&mut bytes);
        crate::at_once::serialize(&bytes, serializer)
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let bytes: Vec<u8> = crate::at_once::deserialize(deserializer)?;
        let mut input = bytes.as_slice();
        let value = Self::load(&mut input).filter(|_| input.is_empty());
        value.ok_or_else(|| serde::de::Error::custom("not a stored value"))
    }
}

/// Writes the text form that Postgres uses. Timestamps are in UTC.
impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => Ok(()),
            _ if self.infinite() == Some(true) => f.write_str("infinity"),
            _ if self.infinite() == Some(false) => f.write_str("-infinity"),
            Self::Bool(b) => f.write_str(if *b { "t" } else { "f" }),
            Self::Int(n) => n.fmt(f),
            Self::Numeric(n) => f.write_str(&n.to_plain_string()),
            Self::Text(text) => f.write_str(text),
            Self::Uuid(id) => id.fmt(f),
            Self::Timestamptz(t) | Self::Timestamp(t) => {
                let Some(day) = DateTime::from_timestamp_micros(*t) else {
                    return f.write_str("out of range");
                };
                write_date(day.date_naive(), f)?;
                f.write_str(" ")?;
                write_time(t.rem_euclid(MICROS_PER_DAY), f)?;
                match self {
                    Self::Timestamptz(_) => f.write_str("+00"),
                    _ => Ok(()),
                }
            }
            Self::Time(t) => write_time(*t, f),
            Self::Real(n) => n.fmt(f),
            Self::Double(n) => n.fmt(f),
            Self::Interval(span) => span.fmt(f),
            Self::Enum(label) => f.write_str(&label.name),
            Self::Jsonb(json) => f.write_str(json.as_str()),
            Self::Bytea(bytes) => {
                f.write_str("\\x")?;
                bytes.iter().try_for_each(|b| write!(f, "{b:02x}"))
            }
            Self::Date(day) => match NaiveDate::from_epoch_days(*day) {
                Some(day) => write_date(day, f),
                None => f.write_str("out of range"),
            },
            Self::Array(items) => {
                f.write_str("{")?;
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        f.write_str(",")?;
                    }
                    if item.is_null() {
                        f.write_str("NULL")?;
                    } else {
                        write_item(&item.to_string(), f)?;
                    }
                }
                f.write_str("}")
            }
        }
    }
}

/// Writes one item of an array, in quotes if it could be read as something else without them.
fn write_item(item: &str, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let is_special = |c: char| "{},\"\\".contains(c) || is_array_space(c);
    if !item.is_empty() && !item.eq_ignore_ascii_case("null") && !item.contains(is_special) {
        return f.write_str(item);
    }
    f.write_str("\"")?;
    for c in item.chars() {
        if matches!(c, '"' | '\\') {
            f.write_str("\\")?;
        }
        f.write_char(c)?;
    }
    f.write_str("\"")
}

fn is_array_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c')
}

/// Splits the text form of an array, such as `{1,NULL,"a b"}`. A null is `None`.
fn split_array(text: &str) -> Result<Vec<Option<String>>, SqlError> {
    let malformed = || {
        let message = format!("malformed array literal: \"{text}\"");
        SqlError::new(code::INVALID_TEXT, message)
    };
    let inner = text.trim_matches(is_array_space);
    if inner.starts_with('[') {
        return Err(SqlError::unsupported("an array with its own numbering"));
    }
    let inner = inner.strip_prefix('{').ok_or_else(malformed)?;
    let mut chars = inner.chars().peekable();
    let mut items = Vec::new();
    loop {
        while chars.next_if(|c| is_array_space(*c)).is_some() {}
        let mut item = String::new();
        // The length up to the last character that isn't a space without quotes.
        let mut len = 0;
        let mut is_quoted = false;
        let mut is_escaped = false;
        let end = loop {
            match chars.next().ok_or_else(malformed)? {
                '{' => {
                    return Err(SqlError::unsupported(
                        "an array with more than one dimension",
                    ));
                }
                end @ (',' | '}') => break end,
                // Nothing but spaces can be beside the quotes.
                '"' if is_quoted || len > 0 => return Err(malformed()),
                '"' => {
                    is_quoted = true;
                    loop {
                        match chars.next().ok_or_else(malformed)? {
                            '"' => break,
                            '\\' => item.push(chars.next().ok_or_else(malformed)?),
                            c => item.push(c),
                        }
                    }
                    len = item.len();
                }
                c if is_array_space(c) => {
                    if !is_quoted {
                        item.push(c);
                    }
                }
                _ if is_quoted => return Err(malformed()),
                '\\' => {
                    is_escaped = true;
                    item.push(chars.next().ok_or_else(malformed)?);
                    len = item.len();
                }
                c => {
                    item.push(c);
                    len = item.len();
                }
            }
        };
        item.truncate(len);
        if len == 0 && !is_quoted {
            if end == '}' && items.is_empty() {
                break;
            }
            return Err(malformed());
        }
        let is_null = !is_quoted && !is_escaped && item.eq_ignore_ascii_case("null");
        items.push((!is_null).then_some(item));
        if end == '}' {
            break;
        }
    }
    if chars.next().is_some() {
        return Err(malformed());
    }
    Ok(items)
}

/// Splits the binary form of an array. A null item is `None`. The whole is `None` if it is damaged.
fn array_items(bytes: &[u8]) -> Result<Option<Vec<Option<&[u8]>>>, SqlError> {
    fn number(bytes: &mut &[u8]) -> Option<i32> {
        let (head, rest) = bytes.split_first_chunk()?;
        *bytes = rest;
        Some(i32::from_be_bytes(*head))
    }
    let mut rest = bytes;
    let Some([dimensions, _, _]) =
        (|| Some([number(&mut rest)?, number(&mut rest)?, number(&mut rest)?]))()
    else {
        return Ok(None);
    };
    match dimensions {
        0 => return Ok(rest.is_empty().then(Vec::new)),
        1 => {}
        _ => {
            let what = "an array with more than one dimension";
            return Err(SqlError::unsupported(what));
        }
    }
    let (Some(count), Some(first)) = (number(&mut rest), number(&mut rest)) else {
        return Ok(None);
    };
    if first != 1 {
        return Err(SqlError::unsupported("an array with its own numbering"));
    }
    let mut read = || {
        let count = u32::try_from(count).ok()?;
        let items = (0..count).map(|_| {
            let len = number(&mut rest)?;
            if len == -1 {
                return Some(None);
            }
            let (item, after) = rest.split_at_checked(usize::try_from(len).ok()?)?;
            rest = after;
            Some(Some(item))
        });
        let items = items.collect::<Option<Vec<_>>>()?;
        rest.is_empty().then_some(items)
    };
    Ok(read())
}

/// Reads a stored numeric whose digits are an `i128`. Returns them, their scale, and what comes after it.
fn short_numeric(input: &[u8]) -> Option<(i128, i32, &[u8])> {
    let (&[3, a, b, c, d], rest) = input.split_first_chunk::<5>()? else {
        return None;
    };
    let (value, rest) = rest.split_at_checked(u32::from_le_bytes([a, b, c, d]) as usize)?;
    let (scale, digits) = value.split_first_chunk::<4>()?;
    if digits.len() > 16 {
        return None;
    }
    // The first bits of a negative number are all ones.
    let is_negative = digits.last().is_some_and(|last| *last >= 0x80);
    let mut whole = [if is_negative { 0xff } else { 0 }; 16];
    whole[..digits.len()].copy_from_slice(digits);
    Some((i128::from_le_bytes(whole), i32::from_le_bytes(*scale), rest))
}

/// A longer text gives its memory back before the next one is read.
const MAX_KEPT_TEXT: usize = 4 << 10;

/// The most memory that an array takes.
const MAX_ARRAY: usize = 64 << 20;

/// `size` is that of all items, see [`size_of_values`].
pub(super) fn check_array_size(size: usize) -> Result<(), SqlError> {
    if size <= MAX_ARRAY {
        return Ok(());
    }
    let message = format!("an array can't take more than {} MiB", MAX_ARRAY >> 20);
    Err(SqlError::new(code::TOO_LARGE, message))
}

/// 2000-01-01, from which the binary protocol counts.
pub(super) const POSTGRES_EPOCH: i64 = POSTGRES_EPOCH_DAY as i64 * MICROS_PER_DAY;
const POSTGRES_EPOCH_DAY: i32 = 10_957;

pub(crate) const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Not with `%Y`, which puts a plus before a year with more than four digits.
fn write_date(day: NaiveDate, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{:04}-{:02}-{:02}", day.year(), day.month(), day.day())
}

fn write_time(micros: i64, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let (seconds, micros) = (micros / 1_000_000, micros % 1_000_000);
    let (minutes, seconds) = (seconds / 60, seconds % 60);
    write!(f, "{:02}:{:02}:{seconds:02}", minutes / 60, minutes % 60)?;
    if micros != 0 {
        let digits = format!("{micros:06}");
        write!(f, ".{}", digits.trim_end_matches('0'))?;
    }
    Ok(())
}

/// Checks that a day since the Unix epoch is one that can be shown and read back.
pub(crate) fn date(day: i64) -> Result<Value, SqlError> {
    let day = i32::try_from(day).ok();
    let is_known = |day: &i32| NaiveDate::from_epoch_days(*day).is_some_and(|d| d.year() >= 1);
    day.filter(is_known)
        .map(Value::Date)
        .ok_or_else(|| SqlError::new(code::DATETIME_OUT_OF_RANGE, "date out of range"))
}

pub(crate) fn out_of_range(ty: Type) -> SqlError {
    SqlError::new(code::OUT_OF_RANGE, format!("{ty} out of range"))
}

pub(crate) fn integer(n: i64, ty: Type) -> Result<Value, SqlError> {
    let (min, max) = ty.integer_range().expect("an integer type");
    if n < min || n > max {
        return Err(out_of_range(ty));
    }
    Ok(Value::Int(n))
}

/// Rounds to a whole number, and a half to the even one.
fn integer_near(n: f64, ty: Type) -> Result<Value, SqlError> {
    let n = n.round_ties_even();
    // The highest i64 is not one of these, but the number after it is.
    let fits = n >= i64::MIN as f64 && n < -(i64::MIN as f64);
    if !fits {
        return Err(out_of_range(ty));
    }
    integer(n as i64, ty)
}

/// Reads the digits that a floating point number has for sure.
fn decimal(digits: &str) -> Result<BigDecimal, SqlError> {
    let n = digits.parse::<BigDecimal>();
    let n = n.map_err(|_| {
        SqlError::unsupported(format!("{digits} as a numeric"))
            .hint("A numeric can't be NaN or infinite here.")
    })?;
    check_numeric(n.normalized())
}

/// A zero byte is followed by another one that isn't at the end, so that nothing is the start of something else.
fn store_sorted_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    for byte in bytes {
        out.push(*byte);
        if *byte == 0 {
            out.push(u8::MAX);
        }
    }
    out.extend([0, 0]);
}

/// Takes the bytes off the front of `input` that [`store_sorted_bytes`] has put there.
fn load_sorted_bytes(input: &mut &[u8]) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    loop {
        let end = input.iter().position(|b| *b == 0)?;
        bytes.extend(&input[..end]);
        let after = *input.get(end + 1)?;
        *input = &input[end + 2..];
        if after == 0 {
            return Some(bytes);
        }
        bytes.push(0);
    }
}

/// Reads `\x0aff`, or the older form with escapes.
fn parse_bytea(text: &str) -> Result<Vec<u8>, SqlError> {
    match text.strip_prefix("\\x") {
        Some(digits) => bytes_of_hex(digits),
        None => bytes_of_escapes(text),
    }
}

/// Two digits for each byte. There can be spaces between them.
pub(super) fn bytes_of_hex(digits: &str) -> Result<Vec<u8>, SqlError> {
    let invalid = |message: String| SqlError::new(code::INVALID_PARAMETER, message);
    let mut bytes = Vec::with_capacity(digits.len() / 2);
    let mut digits = digits.chars();
    while let Some(first) = digits.next() {
        if matches!(first, ' ' | '\t' | '\n' | '\r') {
            continue;
        }
        let value = |digit: char| {
            let value = digit.to_digit(16).map(|n| n as u8);
            value.ok_or_else(|| invalid(format!("invalid hexadecimal digit: \"{digit}\"")))
        };
        let first = value(first)?;
        let second = digits.next();
        let second = second
            .ok_or_else(|| invalid("invalid hexadecimal data: odd number of digits".into()))?;
        bytes.push(first << 4 | value(second)?);
    }
    Ok(bytes)
}

/// Text in which a backslash begins three octal digits or another backslash.
pub(super) fn bytes_of_escapes(text: &str) -> Result<Vec<u8>, SqlError> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((byte, after)) = rest.split_first() {
        rest = after;
        bytes.push(match (byte, after) {
            (b'\\', [b'\\', after @ ..]) => {
                rest = after;
                b'\\'
            }
            (
                b'\\',
                [
                    a @ b'0'..=b'3',
                    b @ b'0'..=b'7',
                    c @ b'0'..=b'7',
                    after @ ..,
                ],
            ) => {
                rest = after;
                (a - b'0') << 6 | (b - b'0') << 3 | (c - b'0')
            }
            (b'\\', _) => {
                let message = "invalid input syntax for type bytea";
                return Err(SqlError::new(code::INVALID_TEXT, message));
            }
            (byte, _) => *byte,
        });
    }
    Ok(bytes)
}

/// Postgres can't store a zero byte in text, and its protocol uses one to end strings.
fn checked_text(text: &str) -> Result<&str, SqlError> {
    if text.contains('\0') {
        let message = "text can't contain a zero byte";
        return Err(SqlError::new(code::INVALID_TEXT, message));
    }
    Ok(text)
}

/// A byte for the sign, the place of the first digit that isn't zero, and then the digits in pairs.
/// Each pair is one more than its number, and a zero ends them. For negative numbers, all bits after
/// the sign are the other way round.
fn store_sorted_numeric(n: &BigDecimal, out: &mut Vec<u8>) {
    let (digits, scale) = n.as_bigint_and_exponent();
    let (sign, digits) = (digits.sign(), digits.magnitude().to_string());
    out.push(match sign {
        Sign::Minus => 0,
        Sign::NoSign => 1,
        Sign::Plus => 2,
    });
    if sign == Sign::NoSign {
        return;
    }
    let start = out.len();
    // The number is 0.DIGITS times ten to the power of this.
    let exponent = digits.len() as i64 - scale;
    out.extend((exponent as u64 ^ 1 << 63).to_be_bytes());
    for pair in digits.trim_end_matches('0').as_bytes().chunks(2) {
        let digit = |i: usize| pair.get(i).map_or(0, |d| d - b'0');
        out.push(digit(0) * 10 + digit(1) + 1);
    }
    out.push(0);
    if sign == Sign::Minus {
        out[start..].iter_mut().for_each(|b| *b = !*b);
    }
}

/// The most decimal places of a numeric, as in Postgres.
pub(crate) const MAX_SCALE: i64 = 16_383;

/// The limits of Postgres: 131,072 digits before the decimal point and 16,383 after it.
///
/// Without them, a few bytes such as `1e999999999` could ask for a gigabyte of zeros.
pub(crate) fn check_numeric(n: BigDecimal) -> Result<BigDecimal, SqlError> {
    let scale = n.fractional_digit_count();
    if scale > MAX_SCALE || n.digits() as i64 - scale > 131_072 {
        return Err(out_of_range(Type::Numeric));
    }
    Ok(if scale < 0 { n.with_scale(0) } else { n })
}

fn parse_numeric(text: &str) -> Option<Result<BigDecimal, SqlError>> {
    let allowed = |b: u8| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E');
    if !text.bytes().all(allowed) || !text.bytes().any(|b| b.is_ascii_digit()) {
        return None;
    }
    // An exponent that doesn't fit would fail to parse, but its syntax is fine.
    if let Some((_, exponent)) = text.split_once(['e', 'E'])
        && exponent.trim_start_matches(['+', '-', '0']).len() > 6
        && exponent[1..].bytes().all(|b| b.is_ascii_digit())
    {
        return Some(Err(out_of_range(Type::Numeric)));
    }
    Some(check_numeric(text.parse().ok()?))
}

/// The same for the binary form of a day or moment.
fn infinity_of_bytes(bytes: &[u8], ty: Type) -> Option<bool> {
    let len = if ty == Type::Date { 4 } else { 8 };
    let (first, rest) = bytes.split_first()?;
    match (bytes.len() == len, first) {
        (true, 0x7f) if rest.iter().all(|b| *b == 0xff) => Some(true),
        (true, 0x80) if rest.iter().all(|b| *b == 0) => Some(false),
        _ => None,
    }
}

/// Whether a text is `infinity`, or with `Some(false)` `-infinity`.
fn infinity_named(text: &str) -> Option<bool> {
    let name = text.strip_prefix(['+', '-']).unwrap_or(text).trim_start();
    name.eq_ignore_ascii_case("infinity")
        .then(|| !text.starts_with('-'))
}

/// Reads a date as days since the Unix epoch. A time after it must be right, but doesn't count, and
/// neither does its offset.
fn parse_date(text: &str) -> Result<i32, ParseErrorKind> {
    let day = match text.split_once([' ', 'T', 't']) {
        Some((day, time)) => {
            // Not with the day itself, because 24:00 or an offset can lead from the last one to the
            // next, which is out of range.
            parse_timestamp(&format!("2000-01-01 {time}"), true)?;
            day
        }
        None => text,
    };
    let mut parts = day.split('-');
    let mut part = |lengths: RangeInclusive<usize>| {
        let digits = parts
            .next()
            .filter(|p| p.bytes().all(|b| b.is_ascii_digit()));
        let digits = digits
            .filter(|p| !p.is_empty())
            .ok_or(ParseErrorKind::Invalid)?;
        let is_known = lengths.contains(&digits.len());
        let number = is_known.then(|| digits.parse::<u32>().expect("a few digits"));
        number.ok_or(ParseErrorKind::OutOfRange)
    };
    // Postgres takes the first of three short numbers for a month, so this isn't taken for a year.
    let (year, month, day) = (part(3..=6), part(1..=2), part(1..=2));
    if parts.next().is_some() {
        return Err(ParseErrorKind::Invalid);
    }
    // What isn't a date at all matters more than a part that is out of range.
    let all = [year, month, day];
    if all.contains(&Err(ParseErrorKind::Invalid)) {
        return Err(ParseErrorKind::Invalid);
    }
    let [year, month, day] = all;
    let day = NaiveDate::from_ymd_opt(year? as i32, month?, day?);
    let day = day
        .filter(|d| d.year() >= 1)
        .ok_or(ParseErrorKind::OutOfRange)?;
    Ok(day.to_epoch_days())
}

/// Reads the time of a day as microseconds since it began. A date before it and an offset don't count.
fn parse_time(text: &str) -> Result<i64, ParseErrorKind> {
    let has_date = text.split(':').next().is_some_and(|t| t.contains('-'));
    if !text.contains(':') {
        return Err(ParseErrorKind::Invalid);
    }
    let text = match text.split_once([' ', 'T', 't']) {
        // The day has to exist.
        Some((_, time)) if has_date => {
            parse_timestamp(text, false)?;
            time.trim_start()
        }
        _ => text.strip_prefix(['T', 't']).unwrap_or(text),
    };
    parse_timestamp(&format!("1970-01-01 {text}"), false)
}

/// Reads a time as microseconds since the Unix epoch. An offset only counts with `has_zone`.
///
/// The error is `OutOfRange` if the text looks like a time but there is no such day, hour or minute.
fn parse_timestamp(text: &str, has_zone: bool) -> Result<i64, ParseErrorKind> {
    // `Z` and offsets without minutes, such as `+00`, need a form that chrono reads.
    let text = text.replacen(['T', 't'], " ", 1);
    // It also wants a plus before a year with more than four digits.
    let text = match text.bytes().take_while(u8::is_ascii_digit).count() {
        5.. => format!("+{text}"),
        _ => text,
    };
    let text = text
        .strip_suffix(['Z', 'z'])
        .map_or(text.clone(), |t| format!("{}+00", t.trim()));
    // The first sign after the one between the month and the day.
    let day = text
        .get(1..)
        .and_then(|text| text.match_indices('-').nth(1));
    let day = day.map_or(text.len(), |(at, _)| at + 2);
    let zone = text[day..].rfind(['+', '-']).map(|at| day + at);
    let text = match zone.map(|at| text.split_at(at)) {
        Some((time, zone)) => {
            // A day can have a zone too.
            let midnight = if time.contains(':') { "" } else { " 00:00" };
            let minutes = if zone.len() == 3 { ":00" } else { "" };
            format!("{}{midnight}{zone}{minutes}", time.trim_end())
        }
        _ => text,
    };
    // The end of a day can be written as 24:00.
    let is_midnight = |rest: &str| {
        let seconds = rest.split(['+', '-']).next().unwrap_or_default(); // Without the offset
        !seconds.contains(|c: char| ('1'..='9').contains(&c))
    };
    let (text, days) = match text.split_once(" 24:00") {
        Some((date, rest)) if is_midnight(rest) => {
            (format!("{date} 00:00{rest}"), TimeDelta::days(1))
        }
        _ => (text, TimeDelta::zero()),
    };

    let mut out_of_range = false;
    let mut note = |e: chrono::ParseError| out_of_range |= e.kind() == ParseErrorKind::OutOfRange;
    let with_offset = [
        "%Y-%m-%d %H:%M:%S%.f%#z",
        "%Y-%m-%d %H:%M:%S%.f %#z",
        "%Y-%m-%d %H:%M%#z",
        "%Y-%m-%d %H:%M %#z",
    ];
    let without = ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M"];
    let found = with_offset
        .iter()
        .find_map(|f| DateTime::parse_from_str(&text, f).map_err(&mut note).ok())
        .map(|t| match has_zone {
            true => (t.year(), t.to_utc()),
            false => (t.year(), t.naive_local().and_utc()),
        })
        .or_else(|| {
            let mut times = without.iter();
            let t = times.find_map(|f| {
                let t = NaiveDateTime::parse_from_str(&text, f);
                t.map_err(&mut note).ok()
            })?;
            Some((t.year(), t.and_utc()))
        })
        .or_else(|| {
            let date = NaiveDate::parse_from_str(&text, "%Y-%m-%d");
            let date = date.map_err(&mut note).ok()?;
            Some((date.year(), date.and_time(NaiveTime::MIN).and_utc()))
        });
    let Some((year, time)) = found else {
        return Err(if out_of_range {
            ParseErrorKind::OutOfRange
        } else {
            ParseErrorKind::Invalid
        });
    };
    // There is no year 0 in this calendar, and Postgres writes earlier ones as BC.
    if year < 1 {
        return Err(ParseErrorKind::OutOfRange);
    }
    let time = time
        .checked_add_signed(days)
        .ok_or(ParseErrorKind::OutOfRange)?;
    // Like Postgres, a half goes to the even neighbour.
    let micros = time.timestamp_micros();
    let rest = time.nanosecond() % 1_000;
    let up = rest > 500 || rest == 500 && micros % 2 != 0;
    Ok(micros + i64::from(up))
}

/// The binary form is a list of digits in base 10,000, aligned to the decimal point.
fn numeric_to_binary(n: &BigDecimal, out: &mut Vec<u8>) {
    let text = n.abs().to_plain_string();
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    // Not with a width in `format!`, which can't be more than 65,535.
    let zeros = |digits: &str| "0".repeat(digits.len().div_ceil(4) * 4 - digits.len());
    let mut digits = zeros(whole) + whole;
    let whole_groups = digits.len() / 4;
    digits += fraction;
    digits += &zeros(fraction);
    let groups: Vec<i16> = digits
        .as_bytes()
        .chunks(4)
        .map(|c| c.iter().fold(0, |n, d| n * 10 + i16::from(d - b'0')))
        .collect();
    let leading = groups.iter().take_while(|g| **g == 0).count();
    let trailing = groups.iter().rev().take_while(|g| **g == 0).count();
    let used = groups.get(leading..groups.len() - trailing).unwrap_or(&[]);
    let weight = if used.is_empty() {
        0
    } else {
        (whole_groups as i64 - leading as i64 - 1) as i16
    };
    let sign: u16 = if n.sign() == Sign::Minus { 0x4000 } else { 0 };
    out.extend((used.len() as i16).to_be_bytes());
    out.extend(weight.to_be_bytes());
    out.extend(sign.to_be_bytes());
    out.extend((fraction.len() as i16).to_be_bytes());
    for group in used {
        out.extend(group.to_be_bytes());
    }
}

fn numeric_from_binary(bytes: &[u8]) -> Option<BigDecimal> {
    let (words, rest) = bytes.as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    let mut words = words.iter().map(|b| i16::from_be_bytes(*b));
    let count = words.next()?;
    let weight = i64::from(words.next()?);
    let sign = words.next()?;
    let scale = i64::from(words.next()?);
    let groups: Vec<i16> = words.collect();
    let valid = groups.len() == usize::try_from(count).ok()?
        && groups.iter().all(|g| (0..10_000).contains(g))
        && matches!(sign, 0 | 0x4000) // NaN and infinity have other values.
        && scale >= 0;
    if !valid {
        return None;
    }
    let mut digits = String::from(if sign == 0 { "0" } else { "-0" });
    for group in &groups {
        let _ = write!(digits, "{group:04}");
    }
    let exponent = (groups.len() as i64 - 1 - weight) * 4;
    let n = BigDecimal::new(digits.parse().ok()?, exponent);
    if n.is_zero() {
        return Some(BigDecimal::new(0.into(), scale));
    }
    Some(n.with_scale(scale))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str, ty: Type) -> Value {
        Value::parse(text, ty).unwrap()
    }

    #[test]
    fn a_value_can_take_the_place_of_another() {
        let mut values = vec![Value::Null, Value::Int(-7), Value::Bool(true)];
        for text in ["", "a", "é☃", &"long ".repeat(2000)] {
            values.push(Value::Text(text.into()));
        }
        let most = i128::MAX.to_string();
        let more = format!("{most}0.5");
        for number in [
            "0",
            "0.00",
            "1",
            "-1",
            "127",
            "128",
            "-128",
            "-129",
            "4294967296",
        ]
        .into_iter()
        .chain(["-18446744073709551616.25", "1e30", "-1e-30", &most, &more])
        {
            values.push(parse(number, Type::Numeric));
            values.push(parse(
                &format!("-{}", number.trim_start_matches('-')),
                Type::Numeric,
            ));
        }
        for before in &values {
            for after in &values {
                let mut stored = Vec::new();
                after.store(&mut stored);
                stored.push(9);
                let mut input = &stored[..];
                let mut place = before.clone();
                place.load_from(&mut input).unwrap();
                assert_eq!(input, [9]);
                assert_eq!(place.to_string(), after.to_string(), "{before} {after}");
                let mut again = Vec::new();
                place.store(&mut again);
                assert_eq!(again, stored[..stored.len() - 1]);
                // It must not read past the end.
                assert!(place.load_from(&mut &stored[..stored.len() - 2]).is_none());
            }
        }
    }

    #[test]
    fn the_bytes_in_a_key_have_the_order_of_the_values() {
        let numbers = "-1e20 -1000 -100.5 -100 -99.99 -99.9 -99 -10 -9.1 -9 -1.01 -1.001 -1 -0.5 -0.05 \
                       -0.0501 -1e-9 0 1e-9 0.05 0.0501 0.051 0.5 0.55 1 1.001 1.01 1.1 2 9 9.1 10 11 99 \
                       99.9 99.99 100 100.5 101 1000 1e20 1.0000001e20";
        let texts = [
            "",
            " ",
            "a",
            "a\u{1}",
            "a b",
            "aa",
            "ab",
            "b",
            "é",
            "\u{10ffff}",
            "a\0",
            "a\0b",
        ];
        let integers = [
            i64::MIN,
            -256,
            -255,
            -1,
            0,
            1,
            127,
            128,
            255,
            256,
            65_536,
            i64::MAX,
        ];
        let ids = [0, 1, 255, 256, 1 << 64, u128::MAX];
        let of_types = [
            vec![Value::Bool(true), Value::Bool(false)],
            integers.map(Value::Int).to_vec(),
            integers.map(Value::Timestamptz).to_vec(),
            [i32::MIN, -256, -1, 0, 1, 255, 256, i32::MAX]
                .map(Value::Date)
                .to_vec(),
            integers.map(Value::Timestamp).to_vec(),
            ["-inf", "-1.5", "-0", "0", "5e-324", "2", "inf", "nan"]
                .map(|n| parse(n, Type::Double))
                .to_vec(),
            ["-inf", "-1.5", "-0", "0", "1e-45", "2", "inf", "nan"]
                .map(|n| parse(n, Type::Real))
                .to_vec(),
            [
                "", "\\x00", "\\x0000", "\\x0001", "\\x00ff", "\\x01", "\\xff", "\\xff00",
            ]
            .map(|bytes| parse(bytes, Type::Bytea))
            .to_vec(),
            texts.map(|t| Value::Text(t.into())).to_vec(),
            ids.map(|id| Value::Uuid(Uuid::from_u128(id))).to_vec(),
            numbers
                .split_whitespace()
                .map(|n| parse(n, Type::Numeric))
                .collect(),
        ];
        let bytes = |values: &[&Value]| {
            let mut out = Vec::new();
            values.iter().for_each(|v| v.store_sorted(&mut out));
            out
        };
        for values in &of_types {
            for (a, b) in values
                .iter()
                .flat_map(|a| values.iter().map(move |b| (a, b)))
            {
                assert_eq!(bytes(&[a]).cmp(&bytes(&[b])), a.order(b), "{a:?} {b:?}");
                // What follows only matters if they are equal.
                for (x, y) in [(&values[0], &values[1]), (&values[1], &values[0])] {
                    let expected = a.order(b).then(x.order(y));
                    assert_eq!(bytes(&[a, x]).cmp(&bytes(&[b, y])), expected, "{a:?} {b:?}");
                }
            }
        }
        let same = ["100", "100.00", "1e2", "0.1e3"].map(|n| bytes(&[&parse(n, Type::Numeric)]));
        assert!(same.iter().all(|n| *n == same[0]));
    }

    /// Postgres goes on for longer, so the scripts can't have this one.
    #[test]
    fn a_time_after_the_last_one_is_an_error() {
        assert!(Value::parse("+262142-12-31 23:59:59", Type::Timestamptz).is_ok());
        let error = Value::parse("+262142-12-31 24:00:00", Type::Timestamptz).unwrap_err();
        assert_eq!(error.code, code::DATETIME_OUT_OF_RANGE);
    }

    #[test]
    fn every_form_of_a_value_can_be_read_back() {
        let max = u128::MAX.to_string();
        let samples = [
            (Type::Bool, vec!["t", "f"]),
            (Type::Int2, vec!["-32768", "32767"]),
            (Type::Int4, vec!["-2147483648", "0"]),
            (
                Type::Int8,
                vec!["-9223372036854775808", "9223372036854775807"],
            ),
            (
                Type::Numeric,
                vec![
                    "0",
                    "0.00",
                    "1",
                    "-1",
                    "10000",
                    "9999",
                    "123456789",
                    "0.0001",
                    "0.00001",
                    "-12.50",
                    "100000000",
                    "10000.0001",
                    "1.10",
                    &max,
                ],
            ),
            (Type::Text, vec!["", "naïve ☃"]),
            (Type::Uuid, vec!["01941f29-7c00-7aaa-bfff-ffffffffffff"]),
            (
                Type::Timestamptz,
                vec![
                    "2026-12-28 05:55:38+00",
                    "1969-12-31 23:59:59.5+00",
                    "2026-12-28 05:55:38.000001+00",
                    "10000-01-01 00:00:00+00",
                ],
            ),
            (
                Type::Date,
                vec![
                    "2026-12-28",
                    "1969-12-31",
                    "0001-01-01",
                    "10000-01-01",
                    "262142-12-31",
                ],
            ),
            (
                Type::Real,
                vec!["-0", "0.1", "1e-45", "3.4028235e+38", "NaN"],
            ),
            (
                Type::Double,
                vec!["-0", "0.1", "5e-324", "1e+15", "-Infinity"],
            ),
            (
                Type::Timestamp,
                vec!["0001-01-01 00:00:00", "2026-12-28 05:55:38.000001"],
            ),
            (Type::Time, vec!["00:00:00", "05:55:38.5", "24:00:00"]),
            (Type::Bytea, vec!["\\x", "\\x00ff5c"]),
        ];
        for (ty, texts) in samples {
            for text in texts {
                let value = parse(text, ty);
                assert_eq!(value.to_string(), text);
                let mut binary = Vec::new();
                value.to_binary(ty, &mut binary);
                let back = Value::from_binary(&binary, ty).unwrap();
                assert_eq!(back.to_string(), text, "{binary:?}");
                let mut stored = Vec::new();
                value.store(&mut stored);
                let mut input = stored.as_slice();
                assert_eq!((Value::skip(&mut input), input.len()), (Some(()), 0));
                input = stored.as_slice();
                let back = Value::load(&mut input).unwrap();
                assert_eq!(back.to_string(), text);
                assert!(input.is_empty());
            }
        }
    }

    #[test]
    fn numeric_has_the_binary_form_of_postgres() {
        let binary = |text| {
            let mut out = Vec::new();
            parse(text, Type::Numeric).to_binary(Type::Numeric, &mut out);
            let words = out.chunks(2).map(|b| i16::from_be_bytes([b[0], b[1]]));
            words.collect::<Vec<_>>()
        };
        // Number of digits, weight, sign and scale, then the digits.
        assert_eq!(binary("0"), [0, 0, 0, 0]);
        assert_eq!(binary("12345.6"), [3, 1, 0, 1, 1, 2345, 6000]);
        assert_eq!(binary("-0.00012"), [2, -1, 0x4000, 5, 1, 2000]);
        assert_eq!(binary("50000000"), [1, 1, 0, 0, 5000]);
        assert_eq!(binary("1e131071"), [1, 32_767, 0, 0, 1000]);
    }

    /// Clients that look at the bounds use them to number the items.
    #[test]
    fn vectors_begin_at_0() {
        let of = |ty: Type, text| {
            let mut binary = Vec::new();
            parse(text, ty).to_binary(ty, &mut binary);
            binary
        };
        let numbers =
            |list: &[i32]| -> Vec<u8> { list.iter().flat_map(|n| n.to_be_bytes()).collect() };
        let vector = Type::Oid.vector().unwrap();
        // One dimension, no nulls, type 26, two items, the number of the first, and each with its length.
        let expected = numbers(&[1, 0, 26, 2, 0, 4, 7, 4, 8]);
        assert_eq!(of(vector, "7 8"), expected);
        assert_eq!(parse("7  8 ", vector).to_text(vector), "7 8");
        let expected = numbers(&[1, 0, 26, 2, 1, 4, 7, 4, 8]);
        assert_eq!(of(Type::Oid.array().unwrap(), "{7,8}"), expected);
    }

    #[test]
    fn arrays_can_be_read_back_from_each_form() {
        for (text, ty) in [
            ("{}", Type::Int4),
            ("{1,NULL,-3}", Type::Int2),
            ("{NULL}", Type::Uuid),
            (
                r#"{a,"","NULL","a b","x,y","{}","\"\\",é,null1}"#,
                Type::Text,
            ),
            ("{1.50,-0.001}", Type::Numeric),
            ("{t,f}", Type::Bool),
            (r#"{"2026-12-28 05:55:38+00"}"#, Type::Timestamptz),
            ("{2026-12-28}", Type::Date),
        ] {
            let ty = ty.array().unwrap();
            let value = parse(text, ty);
            assert_eq!(value.to_string(), text);
            let mut binary = Vec::new();
            value.to_binary(ty, &mut binary);
            assert_eq!(Value::from_binary(&binary, ty).unwrap(), value, "{text}");
            let mut stored = Vec::new();
            value.store(&mut stored);
            assert_eq!(Value::load(&mut &stored[..]), Some(value), "{text}");
            let with_more = [&stored[..], &[7, 7]].concat();
            let mut rest = &with_more[..];
            assert_eq!((Value::skip(&mut rest), rest), (Some(()), &[7, 7][..]));
            for len in 0..binary.len() {
                assert!(Value::from_binary(&binary[..len], ty).is_err(), "{text}");
            }
            for len in 0..stored.len() {
                assert_eq!(Value::load(&mut &stored[..len]), None, "{text}");
                assert_eq!(Value::skip(&mut &stored[..len]), None, "{text}");
            }
        }
    }

    /// Whoever sends an array says how large it is, which may not be true.
    #[test]
    fn wrong_sizes_of_arrays_are_refused() {
        let ints = Type::Int4.array().unwrap();
        let read = |words: &[i32]| {
            let bytes: Vec<_> = words.iter().flat_map(|n| n.to_be_bytes()).collect();
            Value::from_binary(&bytes, ints)
        };
        assert!(read(&[1, 0, 23, 1, 1, 4, 5]).is_ok());
        for bad in [
            &[1, 0, 23, i32::MAX, 1, 4, 5][..],
            &[1, 0, 23, -1, 1],
            &[1, 0, 23, 1, 1, i32::MAX, 5],
            &[1, 0, 23, 1, 1, -2],
            &[1, 0, 23, 1, 1, 4, 5, 6],
            &[2, 0, 23, 1, 1, 1, 1, 4, 5],
            &[-1, 0, 23],
            &[1, 0, 23, 1, 0, 4, 5],
        ] {
            assert!(read(bad).is_err(), "{bad:?}");
        }
        let mut stored = vec![8];
        stored.extend(u32::MAX.to_le_bytes());
        assert_eq!(Value::load(&mut &stored[..]), None);
        // An array in an array in an array …
        let nested = [8, 1, 0, 0, 0].repeat(1_000_000);
        assert_eq!(Value::load(&mut &nested[..]), None);
    }

    #[test]
    fn timestamps_are_read_in_common_forms() {
        for text in [
            "2026-12-28T05:55:38Z",
            "2026-12-28 05:55:38",
            "2026-12-28 05:55:38.000+00:00",
            "2026-12-28 11:25:38+05:30",
            "2026-12-28 07:55:38 +02",
        ] {
            let value = parse(text, Type::Timestamptz);
            assert_eq!(value.to_string(), "2026-12-28 05:55:38+00", "{text}");
        }
        let date = parse("2026-12-28", Type::Timestamptz);
        assert_eq!(date.to_string(), "2026-12-28 00:00:00+00");
    }

    #[test]
    fn bad_text_is_refused() {
        for (text, ty, code) in [
            ("1.5", Type::Int4, code::INVALID_TEXT),
            ("", Type::Int4, code::INVALID_TEXT),
            ("40000", Type::Int2, code::OUT_OF_RANGE),
            ("99999999999999999999", Type::Int8, code::OUT_OF_RANGE),
            ("abc", Type::Numeric, code::INVALID_TEXT),
            ("NaN", Type::Numeric, code::INVALID_TEXT),
            ("1e999999999", Type::Numeric, code::OUT_OF_RANGE),
            ("1e999999999999999999999", Type::Numeric, code::OUT_OF_RANGE),
            ("1e-20000", Type::Numeric, code::OUT_OF_RANGE),
            ("e", Type::Numeric, code::INVALID_TEXT),
            ("1e", Type::Numeric, code::INVALID_TEXT),
            ("maybe", Type::Bool, code::INVALID_TEXT),
            ("123", Type::Uuid, code::INVALID_TEXT),
            ("yesterday", Type::Timestamptz, code::INVALID_DATETIME),
            ("a\0b", Type::Text, code::INVALID_TEXT),
            ("262143-01-01", Type::Date, code::DATETIME_OUT_OF_RANGE),
            ("99999999999-01-01", Type::Date, code::DATETIME_OUT_OF_RANGE),
            ("2026-01-02-03", Type::Date, code::INVALID_DATETIME),
            ("+2026-01-02", Type::Date, code::INVALID_DATETIME),
            ("inf", Type::Date, code::INVALID_DATETIME),
            ("infinity", Type::Time, code::INVALID_DATETIME),
        ] {
            assert_eq!(Value::parse(text, ty).unwrap_err().code, code, "{text}");
        }
        for ty in Type::ALL {
            // Any bytes are fine for a bytea.
            if !matches!(ty, Type::Text | Type::Bytea) {
                assert!(Value::from_binary(&[1, 2, 3], ty).is_err());
            }
        }
        for ty in [Type::Date, Type::Timestamp, Type::Timestamptz] {
            for is_later in [true, false] {
                let infinity = Value::infinity(ty, is_later);
                let mut bytes = Vec::new();
                infinity.to_binary(ty, &mut bytes);
                assert_eq!(Value::from_binary(&bytes, ty).unwrap(), infinity);
                assert_eq!(bytes[0], if is_later { 0x7f } else { 0x80 });
                assert!(bytes[1..].iter().all(|b| *b == bytes[1]));
                assert_eq!(Value::parse(&infinity.to_string(), ty).unwrap(), infinity);
            }
        }
        // Those next to infinity, and one in the year before 1.
        for day in [i32::MIN + 1, i32::MAX - 1, -730_120] {
            assert!(
                Value::from_binary(&day.to_be_bytes(), Type::Date).is_err(),
                "{day}"
            );
        }
        assert!(Value::from_binary(&(-730_119i32).to_be_bytes(), Type::Date).is_ok());
    }
}
