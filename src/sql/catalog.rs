//! What tables exist, their columns, and how their rows are stored.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use bigdecimal::{BigDecimal, RoundingMode};
use serde::{Deserialize, Serialize};

use super::about::About;
use super::addition::load_row;
use super::enums::{self, Definition, ENUM_VERSION, Enum, Made, Types};
use super::error::{SqlError, code};
use super::expr::Expr;
use super::generated::Generated;
use super::interval::Interval;
use super::name::Name;
use super::needs::{self, Need};
use super::plan::{self, Computed, Derived, Operation, Reader, Windowed};
use super::rights::{Access, Common, Rights, Role};
use super::schema::{SCHEMA_VERSION, Schema, SearchPath};
use super::sequence::{FREE_SEQUENCE_VERSION, NewSequence, SEQUENCE_VERSION, Sequence};
use super::system::{SchemaTable, System};
use super::user::{self, USER_VERSIONS, User, Users};
use super::value::{POSTGRES_EPOCH, Type, Value, out_of_range};
use super::view::{self, NewView, VIEW_VERSION, View};
use crate::numbers::{RowPlace, TableNumber, Time};
use crate::state;
use crate::types::{Error, Reject, RowKey, Version};

/// Whatever a query can read from.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Relation {
    Table(Arc<Table>),
    /// Every node knows its rows itself, so it is never in a message.
    #[serde(skip)]
    Schema(Arc<SchemaTable>),
    /// The result of a query in FROM, which the node that got the statement runs.
    #[serde(skip)]
    Query(Arc<Derived>),
    /// The rows of a query in `WITH`, which it has run before.
    #[serde(skip)]
    With(Reader),
    /// What comes out of `UNION`, `INTERSECT` or `EXCEPT`. No other table is ever joined with it.
    #[serde(skip)]
    Operation(Arc<Operation>),
    /// The rows of a query with window functions. No other table is ever joined with it.
    #[serde(skip)]
    Windowed(Arc<Windowed>),
    /// `VALUES`, or a function that returns rows.
    #[serde(skip)]
    Computed(Arc<Computed>),
}

/// A table made with `CREATE TABLE`. The shards have its rows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Table {
    pub number: TableNumber,
    /// How often it was redefined. A shard that knows a later version refuses to use this one.
    pub version: Version,
    /// Whether the transaction that uses it also makes it, so that the shards have none of its rows. Its number can
    /// still go to another table, if somebody else is faster. Then the commit fails.
    #[serde(skip)]
    pub is_new: bool,
    /// The version that others have given it since the transaction that uses it made or altered a table. The transaction goes
    /// on with the older definition, and reads the rows by that, unless new columns are in the way. Its changes of the rows
    /// still have the older version, so that the shards refuse them.
    #[serde(skip)]
    pub newer: Option<Version>,
    /// Whether the last column is the posting time, see [`Self::with_time`].
    pub shows_time: bool,
    pub name: Name,
    /// Also those that were dropped, because the rows still have them.
    pub columns: Vec<Column>,
    /// The columns of the primary key.
    pub key: Vec<usize>,
    /// The columns of the key that decide the shard of a row. In such a table the bytes of the keys
    /// have the order of their values.
    ///
    /// `None` for tables from before there was such an order. All columns of their keys decide.
    pub placed_by: Option<Vec<usize>>,
    /// In the order of their names, which is the one in which Postgres looks at them.
    pub checks: Vec<Check>,
    /// The foreign keys.
    pub references: Vec<Reference>,
    /// In the order in which they were made.
    pub indexes: Vec<TableIndex>,
    /// Those of its columns. The shards don't need them.
    #[serde(skip)]
    pub sequences: Vec<Arc<Sequence>>,
    /// The shards don't need them either.
    #[serde(skip)]
    pub about: Arc<About>,
}

/// An index of a table. The shards keep it up to date, see `src/indexes.rs`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct TableIndex {
    /// Shard 0 numbers it like a table.
    pub number: TableNumber,
    pub columns: Vec<usize>,
    /// The column that says which rows are in it, for an index with `WHERE`. See `src/sql/plan/computed_index.rs`.
    pub only: Option<usize>,
    /// Not there on the shards, which don't need it.
    #[serde(skip)]
    pub unique: Option<Arc<Unique>>,
}

/// A `UNIQUE` constraint, or an index that somebody has made with `CREATE UNIQUE INDEX`. The entries of its index are where the rows are, and so on all shards. To notice that two
/// rows have the same values, there is also a table of these values, and whoever changes them in a row also
/// changes that table, in the same transaction. Nobody can read it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Unique {
    pub name: Name,
    /// Has the number of the index. The columns of the constraint are its primary key, and then come those of the
    /// table's primary key.
    pub entries: Arc<Table>,
    /// False if it was added to a table with rows, and some of these may not have their entries yet. Whoever changes
    /// such a row must look. Those that are there are always right.
    pub is_filled: bool,
    pub kind: UniqueKind,
}

/// They all keep values apart in the same way.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum UniqueKind {
    /// That of a table that got it later. Its rows keep their hidden key, see [`Column::row_id`].
    PrimaryKey,
    Constraint,
    /// `CREATE UNIQUE INDEX`, which isn't shown as a constraint.
    Index,
}

impl UniqueKind {
    /// In the order of their numbers in stored definitions.
    const ALL: [Self; 3] = [Self::PrimaryKey, Self::Constraint, Self::Index];
}

impl TableIndex {
    /// `None` if it can't be an index of this table.
    fn of(
        name: &Name,
        number: (TableNumber, Version),
        table: &Table,
        index: &NewIndex,
    ) -> Option<Self> {
        let is_there = |i: &usize| {
            let column = table.columns.get(*i);
            column.is_some_and(|c| !c.is_dropped() || c.generated().is_some())
        };
        let unique = |kind| Arc::new(Unique::new(name, number, table, index, kind));
        let mut needed = index.columns.iter().chain(&index.only);
        needed.all(is_there).then(|| Self {
            number: number.0,
            columns: index.columns.clone(),
            only: index.only,
            unique: index.unique.map(unique),
        })
    }

    /// Whether it depends on a column.
    pub fn needs(&self, column: usize) -> bool {
        self.columns.contains(&column) || self.only == Some(column)
    }

    /// Whether it is that of a constraint.
    pub fn is_constraint(&self) -> bool {
        self.unique
            .as_ref()
            .is_some_and(|unique| unique.kind != UniqueKind::Index)
    }

    /// The transaction that uses it also makes it, see [`Table::is_new`].
    fn set_new(&mut self) {
        if let Some(unique) = &mut self.unique {
            Arc::make_mut(&mut Arc::make_mut(unique).entries).is_new = true;
        }
    }

    /// The row that a row of the table has in [`Unique::entries`], and its key. There is none if one of the
    /// values is null, because null isn't the same as anything, or if the index leaves the row out.
    pub fn unique_entry(&self, table: &Table, row: &[Value]) -> Option<(RowKey, Vec<Value>)> {
        let unique = self.unique.as_ref()?;
        if self.only.is_some_and(|only| row[only] != Value::Bool(true)) {
            return None;
        }
        let columns = self.columns.iter().chain(&table.key);
        let entry: Vec<_> = columns.map(|index| row[*index].clone()).collect();
        if entry[..self.columns.len()].iter().any(Value::is_null) {
            return None;
        }
        Some((unique.entries.row_key(&entry), entry))
    }
}

impl Unique {
    fn new(
        name: &Name,
        (number, version): (TableNumber, Version),
        table: &Table,
        index: &NewIndex,
        kind: UniqueKind,
    ) -> Self {
        let columns = &index.columns;
        let all = columns.iter().chain(&table.key).map(|index| Column {
            default: None,
            not_null: true,
            missing: None,
            name: table.columns[*index].shown().into(),
            ..table.columns[*index].clone()
        });
        let key: Vec<_> = (0..columns.len()).collect();
        let entries = Table {
            number,
            version,
            is_new: false,
            newer: None,
            shows_time: false,
            name: table.name.clone(),
            columns: all.collect(),
            placed_by: Some(key.clone()),
            key,
            checks: Vec::new(),
            references: Vec::new(),
            indexes: Vec::new(),
            sequences: Vec::new(),
            about: Arc::default(),
        };
        Self {
            name: name.clone(),
            entries: Arc::new(entries),
            is_filled: index.is_filled,
            kind,
        }
    }
}

/// What is stored about an index, in the list of tables.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NewIndex {
    /// The name of the table.
    pub table: Name,
    pub columns: Vec<usize>,
    /// See [`TableIndex::only`].
    pub only: Option<usize>,
    /// Set if it keeps values apart.
    pub unique: Option<UniqueKind>,
    /// See [`Unique::is_filled`]. True for other indexes.
    pub is_filled: bool,
}

/// An entry in the list of tables.
pub(crate) enum Listing {
    Table(Table),
    Index((TableNumber, Version), Name, NewIndex),
    Sequence((TableNumber, Version), Name, NewSequence),
    User(String, User),
    Common(TableNumber, Common),
    View(Arc<View>),
    Type(Made),
    Schema(String, Schema),
}

impl Listing {
    pub fn decode(
        number: TableNumber,
        redefined: Version,
        name: &str,
        definition: &[u8],
    ) -> Option<Self> {
        let (about, mut rest) = About::decode(definition)?;
        let version = Value::load(&mut rest)?;
        if [SEQUENCE_VERSION, FREE_SEQUENCE_VERSION].contains(&match version {
            Value::Int(version) => version,
            _ => 0,
        }) {
            let sequence = NewSequence::decode(definition)?;
            return Some(Self::Sequence((number, redefined), name.into(), sequence));
        }
        if version == Value::Int(VIEW_VERSION) {
            let view = NewView::decode(definition)?;
            let view = View::new(number, redefined, name.into(), view);
            return Some(Self::View(Arc::new(view)));
        }
        if matches!(version, Value::Int(v) if USER_VERSIONS.contains(&v)) {
            let (name, user) = user::decode(number, name, definition)?;
            return Some(Self::User(name, user));
        }
        if version == Value::Int(Common::VERSION) {
            let common = Common::decode(definition).filter(|_| name == Common::ENTRY)?;
            return Some(Self::Common(number, common));
        }
        if version == Value::Int(SCHEMA_VERSION) {
            let (name, schema) = Schema::decode((number, redefined), name, definition)?;
            return Some(Self::Schema(name, schema));
        }
        if version == Value::Int(ENUM_VERSION) {
            let ty = Definition::decode(About::decode(definition)?.1)?;
            let is_named = enums::entry_name(&ty.name) == name.into();
            let entry = (number, redefined);
            let ty = ty.share();
            let about = Arc::new(about);
            return is_named.then_some(Self::Type(Made { entry, ty, about }));
        }
        let Value::Int(version) = version else {
            return None;
        };
        let is_index = [INDEX_VERSION, PARTIAL_VERSION].contains(&version)
            || UNIQUE_VERSIONS.iter().any(|v| v.0 == version);
        Some(if is_index {
            let index = NewIndex::decode(definition)?;
            Self::Index((number, redefined), name.into(), index)
        } else {
            Self::Table(Table {
                version: redefined,
                ..Table::decode(number, name, definition)?
            })
        })
    }
}

/// Says that a definition is one of an index. Those of tables have lower ones.
const INDEX_VERSION: i64 = 5;
/// The same for those with `WHERE`.
const PARTIAL_VERSION: i64 = 31;
/// The same for those that keep values apart, and whether each is filled.
const UNIQUE_VERSIONS: [(i64, UniqueKind, bool); 6] = [
    (6, UniqueKind::Constraint, true),
    (9, UniqueKind::Constraint, false),
    (16, UniqueKind::Index, true),
    (17, UniqueKind::Index, false),
    (21, UniqueKind::PrimaryKey, true),
    (22, UniqueKind::PrimaryKey, false),
];

impl NewIndex {
    /// What is stored about an index that is there.
    pub fn of(table: &Table, index: &TableIndex) -> Self {
        let unique = index.unique.as_ref();
        Self {
            table: table.name.clone(),
            columns: index.columns.clone(),
            only: index.only,
            unique: unique.map(|unique| unique.kind),
            is_filled: unique.is_none_or(|unique| unique.is_filled),
        }
    }

    pub fn encode(&self) -> Arc<[u8]> {
        if let Some(only) = self.only {
            let kind = self
                .unique
                .map_or(Value::Null, |kind| Value::Int(kind as i64));
            let start = [
                Value::Int(PARTIAL_VERSION),
                Value::Text(self.table.key().into()),
                kind,
                Value::Bool(self.is_filled),
                Value::Int(only as i64),
            ];
            let columns = self.columns.iter().map(|index| Value::Int(*index as i64));
            return encode_row(&start.into_iter().chain(columns).collect::<Vec<_>>());
        }
        let mut versions = UNIQUE_VERSIONS.iter();
        let version = match versions.find(|v| (Some(v.1), v.2) == (self.unique, self.is_filled)) {
            Some((version, ..)) => *version,
            None => INDEX_VERSION,
        };
        let start = [
            Value::Int(version),
            Value::Text(self.table.key().into()),
            Value::Int(self.columns.len() as i64),
        ];
        let columns = self.columns.iter().map(|index| Value::Int(*index as i64));
        encode_row(&start.into_iter().chain(columns).collect::<Vec<_>>())
    }

    fn decode(definition: &[u8]) -> Option<Self> {
        let values = load_row(definition)?;
        let positions = |columns: &[Value]| {
            let columns = columns.iter().map(|value| match value {
                Value::Int(index) => usize::try_from(*index).ok(),
                _ => None,
            });
            columns.collect::<Option<Vec<_>>>()
        };
        if let [
            Value::Int(PARTIAL_VERSION),
            Value::Text(table),
            kind,
            Value::Bool(is_filled),
            only @ Value::Int(_),
            columns @ ..,
        ] = &*values
        {
            let unique = match kind {
                Value::Null => None,
                Value::Int(kind) => Some(*UniqueKind::ALL.get(usize::try_from(*kind).ok()?)?),
                _ => return None,
            };
            return (!columns.is_empty()).then_some(Self {
                table: table.as_str().into(),
                columns: positions(columns)?,
                only: positions(std::slice::from_ref(only))?.pop(),
                unique,
                is_filled: *is_filled,
            });
        }
        let [
            Value::Int(version),
            Value::Text(table),
            Value::Int(count),
            columns @ ..,
        ] = &*values
        else {
            return None;
        };
        let columns = positions(columns)?;
        let mut versions = UNIQUE_VERSIONS.iter();
        let unique = versions.find(|v| v.0 == *version);
        (!columns.is_empty() && columns.len() as i64 == *count).then(|| Self {
            table: table.as_str().into(),
            columns,
            only: None,
            unique: unique.map(|v| v.1),
            is_filled: unique.is_none_or(|v| v.2),
        })
    }
}

/// Columns of a table that name a row of another one, or of the same one. If none of them is null, that row is
/// there.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Reference {
    pub name: String,
    /// One for each column of the other table's primary key or `UNIQUE` constraint, in the same order.
    pub columns: Vec<usize>,
    /// The name of the other table.
    pub table: Name,
    /// The columns of the `UNIQUE` constraint there. Without them, it is about the primary key.
    pub to: Option<Vec<usize>>,
    /// See [`Check::is_valid`].
    pub is_valid: bool,
    pub deferral: Deferral,
    pub on_delete: Action,
    pub on_update: Action,
}

impl Reference {
    /// The columns of the other table that it is about.
    pub fn referred_columns<'a>(&'a self, other: &'a Table) -> &'a [usize] {
        self.to.as_ref().unwrap_or(&other.key)
    }

    /// The table whose primary key has the values that it is about. That is the other table, or the one with the
    /// entries of the `UNIQUE` constraint. `None` if there is no such constraint.
    pub fn target<'a>(&self, other: &'a Arc<Table>) -> Option<&'a Arc<Table>> {
        let Some(to) = &self.to else {
            return Some(other);
        };
        let mut uniques = other.uniques();
        let is_it = |index: &TableIndex| index.only.is_none() && index.columns == *to;
        let (_, unique) = uniques.find(|(index, u)| u.is_filled && is_it(index))?;
        Some(&unique.entries)
    }

    pub fn on_delete(&self) -> Action {
        self.on_delete
    }

    pub fn on_update(&self) -> Action {
        self.on_update
    }
}

/// What happens to a row that refers to one that is deleted or gets another key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Action {
    /// It must be gone at the end of the statement, or later if the foreign key waits.
    Nothing,
    /// It must be gone already.
    Restrict,
    /// The same happens to it.
    Cascade,
    SetNull,
    SetDefault,
}

impl Action {
    const ALL: [Self; 5] = [
        Self::Nothing,
        Self::Restrict,
        Self::Cascade,
        Self::SetNull,
        Self::SetDefault,
    ];

    pub fn changes_rows(self) -> bool {
        !matches!(self, Self::Nothing | Self::Restrict)
    }

    /// Its name in `pg_constraint`.
    pub fn letter(self) -> &'static str {
        match self {
            Self::Nothing => "a",
            Self::Restrict => "r",
            Self::Cascade => "c",
            Self::SetNull => "n",
            Self::SetDefault => "d",
        }
    }

    /// What a definition says about it, after `ON DELETE` or `ON UPDATE`. Nothing is the default.
    pub fn sql(self) -> Option<&'static str> {
        match self {
            Self::Nothing => None,
            Self::Restrict => Some("RESTRICT"),
            Self::Cascade => Some("CASCADE"),
            Self::SetNull => Some("SET NULL"),
            Self::SetDefault => Some("SET DEFAULT"),
        }
    }
}

/// When a foreign key has to hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Deferral {
    /// After each statement.
    Never,
    /// The same, unless the transaction says `SET CONSTRAINTS … DEFERRED`.
    Possible,
    /// Only at the commit, unless the transaction says `SET CONSTRAINTS … IMMEDIATE`.
    Initially,
}

impl Deferral {
    const ALL: [Self; 3] = [Self::Never, Self::Possible, Self::Initially];

    /// What a definition says about it.
    pub fn sql(self) -> &'static str {
        match self {
            Self::Never => "",
            Self::Possible => " DEFERRABLE",
            Self::Initially => " DEFERRABLE INITIALLY DEFERRED",
        }
    }
}

/// A condition that the rows of a table meet. The result depends on nothing but the row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Check {
    pub name: String,
    /// What is stored of the condition.
    pub sql: String,
    /// The same with the columns of the table.
    pub condition: Expr,
    /// The columns that the condition names, as often as it does.
    pub reads: Vec<usize>,
    /// False if it was added to a table with rows, and nobody has looked yet whether these meet it. New ones have to.
    pub is_valid: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Column {
    pub name: String,
    pub ty: Type,
    pub limit: Limit,
    /// Whether new rows must have a value there.
    pub not_null: bool,
    /// Whether older rows can still have a null there. Nobody has looked yet.
    pub may_have_nulls: bool,
    pub default: Option<Default>,
    /// If the column was added to the table later, the value of the rows that were there before.
    pub missing: Option<Value>,
}

/// What a stored definition adds to the type of the items for an array of them.
const ARRAYS: i64 = 100;
/// What it adds to the length of a `char(n)`.
const CHARS: i64 = 1_000;
/// Comes before the position of a column that is named by it. No other name can have such a character.
const POSITION: &str = "\0#";
/// The name of all dropped columns. No other name can have such a character.
pub(super) const DROPPED: &str = "\0dropped";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Limit {
    None,
    /// `varchar(n)`, in characters.
    Length(u32),
    /// `char(n)`. The spaces at the end are gone already.
    Char(u32),
    /// `numeric(precision, scale)`.
    Digits(u32, u32),
    /// `timestamptz(n)` and the like: the decimal places of the seconds.
    Seconds(u32),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum Default {
    Constant(Value),
    Now,
    UuidV7,
    UuidV4,
    /// The next number of the sequence that the table has for this column.
    Number(Numbered),
    /// The next number of the sequence with this name. Its number is only filled in when all sequences are known. It is
    /// `None` if there is none with the name.
    Sequence(Name, Option<TableNumber>),
    /// Anything else, with its SQL, which is what is stored.
    Computed(String, Expr),
    /// It isn't one: the value always comes from other columns.
    Generated(Generated),
}

/// Why a column gets its numbers from a sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Numbered {
    /// `GENERATED BY DEFAULT AS IDENTITY`
    ByDefault,
    /// `GENERATED ALWAYS AS IDENTITY`, so an INSERT can't choose the value.
    Always,
    /// `serial`, which is only a column with a default.
    Serial,
}

impl Numbered {
    const ALL: [Self; 3] = [Self::ByDefault, Self::Always, Self::Serial];
}

/// What a definition has for a type, which is a number if it is a built-in one. `None` if no column of a table can have
/// it.
pub(super) fn to_stored(ty: Type) -> Option<Value> {
    let is_array = ty.element().is_some();
    match ty.enumeration() {
        Some(ty) => Some(ty.store(is_array)),
        None => stored_code(ty).map(Value::Int),
    }
}

/// Reads what [`to_stored`] has made.
pub(super) fn from_stored(stored: &Value) -> Option<Type> {
    match stored {
        Value::Int(code) => type_with(*code),
        Value::Array(parts) => Enum::load(parts),
        _ => None,
    }
}

fn stored_code(ty: Type) -> Option<i64> {
    if let Type::Char(length) = ty {
        return Some(CHARS + i64::from(length));
    }
    let item = match ty {
        Type::Vector(_) => return None,
        _ => ty.element(),
    };
    let place = |ty| Type::ALL.iter().position(|t| *t == ty);
    let place = place(item.unwrap_or(ty))? as i64;
    Some(if item.is_some() {
        ARRAYS + place
    } else {
        place
    })
}

/// Whether only definitions from version 14 on have it.
fn is_new_type(ty: Type) -> bool {
    ty.element().is_some() || matches!(ty, Type::Char(_))
}

/// The same for version 18.
fn is_newest_type(ty: Type) -> bool {
    ty == Type::Letter || ty.enumeration().is_some()
}

fn type_with(code: i64) -> Option<Type> {
    if code >= CHARS {
        return Some(Type::Char(u32::try_from(code - CHARS).ok()?));
    }
    let place = |code: i64| Type::ALL.get(usize::try_from(code).ok()?).copied();
    match code >= ARRAYS {
        true => place(code - ARRAYS)?.array(),
        false => place(code),
    }
}

impl Column {
    pub fn new(name: &str, ty: Type) -> Self {
        Self {
            name: name.into(),
            ty,
            limit: Limit::None,
            not_null: true,
            may_have_nulls: false,
            default: None,
            missing: None,
        }
    }

    /// Makes this a column that nobody can see any more. New rows have a null there.
    pub fn drop(&mut self) {
        self.name = DROPPED.into();
        self.not_null = false;
        self.may_have_nulls = false;
        self.default = None;
        // So that a value of any type can stay.
        self.limit = Limit::None;
    }

    pub fn is_dropped(&self) -> bool {
        self.name == DROPPED
    }

    /// One that nobody can see.
    pub fn hidden(ty: Type) -> Self {
        Self {
            not_null: false,
            ..Self::new(DROPPED, ty)
        }
    }

    /// What a table without a primary key has instead. Nobody can see it, but it tells equal rows apart. As its last bits
    /// are random, the rows spread over the shards.
    pub fn row_id() -> Self {
        Self {
            default: Some(Default::UuidV7),
            ..Self::new(DROPPED, Type::Uuid)
        }
    }

    /// Its name, or the expression of a hidden one.
    pub fn shown(&self) -> &str {
        match self.generated().filter(|_| self.is_dropped()) {
            Some(generated) => &generated.sql,
            None => &self.name,
        }
    }

    /// Whether no row has a null there.
    pub fn never_null(&self) -> bool {
        self.not_null && !self.may_have_nulls
    }

    /// How it is an identity column, if it is one.
    pub fn identity(&self) -> Option<Numbered> {
        match self.default {
            Some(Default::Number(kind)) if kind != Numbered::Serial => Some(kind),
            _ => None,
        }
    }

    /// Applies the limits of the column to a value of its type.
    pub fn check(&self, value: Value) -> Result<Value, SqlError> {
        self.limit.check(value)
    }
}

/// Gives labels that were stored the names that they have now.
fn with_names(ty: Type, value: &mut Value) {
    let Some(ty) = ty.enumeration() else {
        return;
    };
    match value {
        Value::Enum(label) => {
            if let Some(known) = ty.definition().label_at(label.order) {
                *label = known.clone();
            }
        }
        Value::Array(items) => {
            let items = items.iter().cloned().map(|mut item| {
                with_names(Type::Enum(ty), &mut item);
                item
            });
            *value = Value::Array(items.collect());
        }
        _ => {}
    }
}

impl Limit {
    /// Times have six decimal places at most. Like Postgres, a higher number is taken for that.
    pub fn of_seconds(digits: Option<u64>) -> Self {
        match digits {
            Some(digits) => Self::Seconds(digits.min(6) as u32),
            None => Self::None,
        }
    }

    /// What a cast makes of a value: it shortens a text that is too long.
    pub fn fit(self, value: Value) -> Result<Value, SqlError> {
        match (self, value) {
            (Self::Length(max), Value::Text(text)) => {
                Ok(Value::Text(text.chars().take(max as usize).collect()))
            }
            (Self::Char(max), Value::Text(text)) => {
                let text: String = text.chars().take(max as usize).collect();
                Ok(Value::Text(text.trim_end_matches(' ').into()))
            }
            (limit, Value::Array(items)) if limit != Self::None => {
                let items = items.iter().map(|item| limit.fit(item.clone()));
                Value::array(items.collect::<Result<_, _>>()?)
            }
            (limit, value) => limit.check(value),
        }
    }

    fn check(self, value: Value) -> Result<Value, SqlError> {
        Ok(match (self, value) {
            (Limit::Length(max), Value::Text(text)) if text.chars().count() > max as usize => {
                // Like Postgres, ignore spaces that are too many.
                let (kept, rest) = match text.char_indices().nth(max as usize) {
                    Some((at, _)) => text.split_at(at),
                    None => (text.as_str(), ""),
                };
                if rest.contains(|c| c != ' ') {
                    let message = format!("value too long for type character varying({max})");
                    return Err(SqlError::new(code::TOO_LONG, message));
                }
                Value::Text(kept.into())
            }
            (Limit::Char(max), Value::Text(text)) if text.chars().count() > max as usize => {
                let message = format!("value too long for type character({max})");
                return Err(SqlError::new(code::TOO_LONG, message));
            }
            (Limit::Digits(precision, scale), Value::Numeric(n)) => {
                let n = n.with_scale_round(scale.into(), RoundingMode::HalfUp);
                let limit = BigDecimal::new(1.into(), i64::from(scale) - i64::from(precision));
                if n.abs() >= limit {
                    return Err(out_of_range(Type::Numeric));
                }
                Value::Numeric(n)
            }
            (Limit::Seconds(_), value) if value.infinite().is_some() => value,
            (Limit::Seconds(digits), Value::Timestamptz(t)) => {
                round_moment(t, digits, Type::Timestamptz)?
            }
            (Limit::Seconds(digits), Value::Timestamp(t)) => {
                round_moment(t, digits, Type::Timestamp)?
            }
            (Limit::Seconds(digits), Value::Interval(span)) => Value::Interval(Interval {
                micros: round_micros(span.micros, digits),
                ..span
            }),
            (Limit::Seconds(digits), Value::Time(t)) => Value::Time(round_micros(t, digits)),
            (limit, Value::Array(items)) if limit != Limit::None => {
                let items = items.iter().map(|item| limit.check(item.clone()));
                Value::array(items.collect::<Result<_, _>>()?)?
            }
            (_, value) => value,
        })
    }
}

/// Keeps some of the six decimal places of a second. A half goes away from zero.
fn round_micros(micros: i64, digits: u32) -> i64 {
    let unit = 10_i64.pow(6 - digits.min(6));
    let up = micros.signum() * (unit / 2);
    micros.saturating_add(up) / unit * unit
}

/// Like Postgres, which counts from the year 2000, so that a half goes away from its beginning.
pub(super) fn round_moment(micros: i64, digits: u32, ty: Type) -> Result<Value, SqlError> {
    let rounded = round_micros(micros - POSTGRES_EPOCH, digits) + POSTGRES_EPOCH;
    super::functions::moment(rounded, ty)
}

impl Check {
    pub fn new(name: String, sql: String, condition: Expr) -> Self {
        Self {
            name,
            sql,
            reads: condition.columns(),
            condition,
            is_valid: true,
        }
    }
}

impl Relation {
    pub fn schema(&self) -> &str {
        match self {
            Self::Table(table) => table.name.schema(),
            Self::Query(query) if query.view.is_some() => {
                query.view.as_ref().map_or("", Name::schema)
            }
            Self::Schema(table) => table.schema,
            Self::Computed(computed) if computed.sequence.is_some() => {
                computed.sequence.as_ref().map_or("", Name::schema)
            }
            Self::Query(_)
            | Self::With(_)
            | Self::Operation(_)
            | Self::Windowed(_)
            | Self::Computed(_) => "",
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Table(table) => table.name.plain(),
            Self::Schema(table) => table.name,
            Self::Query(query) => &query.name,
            Self::With(reader) => &reader.of.name,
            Self::Computed(computed) => &computed.name,
            Self::Operation(_) | Self::Windowed(_) => "",
        }
    }

    pub fn columns(&self) -> &[Column] {
        match self {
            Self::Table(table) => &table.columns,
            Self::Schema(table) => &table.columns,
            Self::Query(query) => &query.columns,
            Self::With(reader) => &reader.of.columns,
            Self::Operation(operation) => &operation.columns,
            Self::Windowed(windowed) => &windowed.columns,
            Self::Computed(computed) => &computed.columns,
        }
    }

    /// The columns with this name, or the one that [`Self::name_of_position`] has given it to. Only a query
    /// can have several.
    pub fn positions(&self, name: &str) -> impl Iterator<Item = usize> {
        let position = name
            .strip_prefix(POSITION)
            .and_then(|n| n.parse::<usize>().ok());
        let table_oid = match self {
            Self::Schema(table) if name == "tableoid" => table.table_oid(),
            _ => None,
        };
        let columns = self.columns().iter().enumerate();
        let found = columns.filter(move |(index, c)| match position {
            Some(position) => *index == position,
            None => {
                (c.name == name && !c.is_dropped())
                    || table_oid == Some(*index)
                    || view::name_of_gone(&c.name) == Some(name)
            }
        });
        found.map(|(index, _)| index)
    }

    /// A name that only this column has.
    pub fn name_of_position(&self, index: usize) -> String {
        match self {
            Self::Table(_) | Self::Schema(_) => self.columns()[index].name.clone(),
            _ => format!("{POSITION}{index}"),
        }
    }
}

impl Table {
    /// The sequence that a column gets its numbers from. A `serial` column that has lost its default keeps its sequence,
    /// and can get another one as an identity column. Then the newest counts.
    pub fn sequence_of(&self, column: usize) -> Option<&Arc<Sequence>> {
        let of_column = self.sequences_owned_by(column).filter(|s| s.is_of_column);
        of_column.max_by_key(|sequence| sequence.number)
    }

    /// Whether the default of a column is the next number of this sequence.
    pub fn takes_numbers_from(&self, sequence: &Arc<Sequence>) -> bool {
        let mut columns = self.columns.iter().enumerate();
        columns.any(|(index, column)| match &column.default {
            Some(Default::Sequence(_, number)) => *number == Some(sequence.number),
            Some(Default::Number(_)) => self.sequence_of(index) == Some(sequence),
            _ => false,
        })
    }

    /// All that are dropped with a column.
    pub fn sequences_owned_by(&self, column: usize) -> impl Iterator<Item = &Arc<Sequence>> {
        let is_it = move |sequence: &&Arc<Sequence>| {
            let owner = sequence.owner.as_ref();
            owner.is_some_and(|owner| owner.column == column)
        };
        self.sequences.iter().filter(is_it)
    }

    /// Whether the table was made without a primary key, see [`Column::row_id`].
    pub fn has_hidden_key(&self) -> bool {
        let mut key = self.key.iter();
        key.any(|index| self.columns[*index].is_dropped())
    }

    /// The name of the primary key, or `None` if it has none that anybody can see.
    pub fn key_name(&self) -> Option<Name> {
        match self.has_hidden_key() {
            true => self.later_key().map(|(_, unique)| unique.name.clone()),
            false => Some(self.name.beside(&format!("{}_pkey", self.name))),
        }
    }

    /// The columns of the primary key, or `None` if it has none that anybody can see, or old rows may still break it.
    pub fn visible_key(&self) -> Option<&[usize]> {
        match self.has_hidden_key() {
            true => {
                let key = self.later_key().filter(|(_, unique)| unique.is_filled);
                key.map(|(index, _)| &index.columns[..])
            }
            false => Some(&self.key),
        }
    }

    /// Like [`Self::visible_key`], but also if old rows may still break it.
    pub fn promised_key(&self) -> Option<&[usize]> {
        match self.has_hidden_key() {
            true => self.later_key().map(|(index, _)| &index.columns[..]),
            false => Some(&self.key),
        }
    }

    /// The primary key that the table got after it was made.
    fn later_key(&self) -> Option<(&TableIndex, &Unique)> {
        let mut uniques = self.uniques();
        uniques.find(|(_, unique)| unique.kind == UniqueKind::PrimaryKey)
    }

    pub fn column(&self, name: &str) -> Option<usize> {
        let mut columns = self.visible_columns();
        Some(columns.find(|(_, c)| c.name == name)?.0)
    }

    /// A table with so many whole numbers in each row.
    #[cfg(test)]
    pub fn of_numbers(number: TableNumber, columns: usize) -> Self {
        let column = |i| Column::new(&format!("c{i}"), Type::Int8);
        Self {
            number,
            version: 0,
            is_new: false,
            newer: None,
            shows_time: false,
            name: "test".into(),
            columns: (0..columns).map(column).collect(),
            key: Vec::new(),
            placed_by: None,
            checks: Vec::new(),
            references: Vec::new(),
            indexes: Vec::new(),
            sequences: Vec::new(),
            about: Arc::default(),
        }
    }

    /// The columns that were not dropped, with their positions.
    pub fn visible_columns(&self) -> impl Iterator<Item = (usize, &Column)> {
        let columns = self.columns.iter().enumerate();
        columns.filter(|(_, column)| !column.is_dropped())
    }

    /// The same table with one more column that nothing can name, which has the posting times of the rows.
    pub fn with_time(&self) -> Self {
        let mut table = self.clone();
        let mut time = Column::new(DROPPED, Type::Int8);
        // The rows end before it.
        time.missing = Some(Value::Null);
        table.columns.push(time);
        table.shows_time = true;
        table
    }

    /// Reads a stored row, which can be from before some of the columns were added. `None` if it isn't one of this
    /// table.
    pub fn decode_row(&self, mut bytes: &[u8]) -> Option<Vec<Value>> {
        let mut row = Vec::with_capacity(self.columns.len());
        // Where the row ends, if that is before the last column.
        let mut end = None;
        for (index, column) in self.columns.iter().enumerate() {
            row.push(match &column.missing {
                Some(value) if bytes.is_empty() => {
                    end.get_or_insert(index);
                    value.clone()
                }
                _ => {
                    let mut value = Value::load(&mut bytes)?;
                    with_names(column.ty, &mut value);
                    value
                }
            });
        }
        if let Some(end) = end {
            self.work_out_missing(end, |_| true, &mut row);
        }
        bytes.is_empty().then_some(row)
    }

    /// Reads the first columns of a stored row like [`Self::decode_row`]. `reads` says for each whether its value goes into
    /// `row`, which keeps what it has for the others. It must have all that [`Self::mark_needed`] marks, or `row` has them
    /// already.
    pub fn decode_columns(
        &self,
        mut bytes: &[u8],
        reads: &[bool],
        row: &mut [Value],
    ) -> Option<()> {
        let mut end = None;
        let columns = self.columns.iter().zip(reads).zip(&mut *row);
        for (index, ((column, is_read), place)) in columns.enumerate() {
            match &column.missing {
                Some(value) if bytes.is_empty() => {
                    end.get_or_insert(index);
                    if *is_read {
                        *place = value.clone();
                    }
                }
                _ if *is_read => {
                    place.load_from(&mut bytes)?;
                    with_names(column.ty, place);
                }
                _ => Value::skip(&mut bytes)?,
            }
        }
        if let Some(end) = end {
            self.work_out_missing(end, |index| reads.get(index) == Some(&true), row);
        }
        Some(())
    }

    /// Whether a new value of this column means more than a new row at the same place.
    pub fn is_special(&self, column: usize) -> bool {
        let mut references = self.references.iter();
        let mut uniques = self.uniques();
        let mut generated = self.generated_from(column);
        self.key.contains(&column)
            || references.any(|r| r.columns.contains(&column))
            || uniques.any(|(index, _)| index.needs(column))
            || generated.any(|(index, _)| self.is_special(index))
    }

    /// The `UNIQUE` constraints, each with its index.
    pub fn uniques(&self) -> impl Iterator<Item = (&TableIndex, &Unique)> {
        let uniques = self.indexes.iter();
        uniques.filter_map(|index| Some((index, &**index.unique.as_ref()?)))
    }

    /// The key of the row in `other` that these values refer to, or `None` if one of them is null. `other` is what
    /// [`Reference::target`] returns.
    pub fn referred(reference: &Reference, other: &Self, values: &[Value]) -> Option<RowKey> {
        let values = reference.columns.iter().map(|index| &values[*index]);
        other.key_of(values)
    }

    /// The key of a row with these values in the columns of the primary key, or `None` if one of them is
    /// null.
    pub fn key_of<'a>(&self, of_key: impl Iterator<Item = &'a Value>) -> Option<RowKey> {
        let mut row = vec![Value::Null; self.columns.len()];
        for (index, value) in self.key.iter().zip(of_key) {
            if value.is_null() {
                return None;
            }
            row[*index] = value.clone();
        }
        Some(self.row_key(&row))
    }

    /// Checks a new value for a column, and applies the column's limits. It doesn't count for a column that is worked out.
    pub fn check(&self, column: usize, value: Value) -> Result<Value, SqlError> {
        match self.columns[column].generated() {
            Some(_) => Ok(Value::Null),
            None => self.check_generated(column, value),
        }
    }

    /// The same for a value that was worked out.
    pub(super) fn check_generated(&self, column: usize, value: Value) -> Result<Value, SqlError> {
        let column = &self.columns[column];
        let value = column.check(value)?;
        if column.not_null && value.is_null() {
            let message = format!(
                "null value in column \"{}\" of relation \"{}\" violates not-null constraint",
                column.name, self.name
            );
            return Err(SqlError::new(code::NOT_NULL, message));
        }
        Ok(value)
    }

    /// The same for all values of a row.
    pub fn check_all(&self, row: &mut [Value]) -> Result<(), SqlError> {
        for (index, value) in row.iter_mut().enumerate() {
            let column = &self.columns[index];
            if column.limit != Limit::None || column.not_null && value.is_null() {
                *value = self.check(index, std::mem::replace(value, Value::Null))?;
            }
        }
        Ok(())
    }

    /// See [`Self::finish_row`].
    pub(super) fn check_row(&self, row: &[Value]) -> Result<(), SqlError> {
        for check in &self.checks {
            // Like in Postgres, null is good enough.
            if check.condition.eval(&|index: usize| row[index].clone())? == Value::Bool(false) {
                let message = format!(
                    "new row for relation \"{}\" violates check constraint \"{}\"",
                    self.name, check.name
                );
                return Err(SqlError::new(code::CHECK, message));
            }
        }
        Ok(())
    }

    /// A row of which only the values of the primary key are known. `key` begins with them.
    pub fn with_key(&self, key: &[Value]) -> Vec<Value> {
        let mut values = vec![Value::Null; self.columns.len()];
        for (index, value) in self.key.iter().zip(key) {
            values[*index] = value.clone();
        }
        values
    }

    /// The key of a row whose values of the primary key are the first ones of `key`.
    pub fn key_among(&self, key: &[Value]) -> RowKey {
        self.row_key(&self.with_key(key))
    }

    /// Where a row with this primary key is stored.
    ///
    /// If one UUID decides, that is its last 16 bits, so that `uuidv7_beside` can choose the shard.
    /// Otherwise it is a checksum. Both rules are part of the storage format.
    pub fn row_key(&self, values: &[Value]) -> RowKey {
        let Some(placed_by) = &self.placed_by else {
            return self.unsorted_row_key(values);
        };
        let mut key = Vec::new();
        for index in &self.key {
            values[*index].store_sorted(&mut key);
        }
        RowKey {
            table: self.number,
            place: place_of(placed_by.iter().map(|index| &values[*index])),
            key: key.into(),
        }
    }

    fn unsorted_row_key(&self, values: &[Value]) -> RowKey {
        let mut key = Vec::new();
        for index in &self.key {
            match &values[*index] {
                // 1.0 and 1.00 are the same key.
                Value::Numeric(n) => Value::Numeric(n.normalized()).store(&mut key),
                value => value.store(&mut key),
            }
        }
        let place = match *self.key {
            [index] => match &values[index] {
                Value::Uuid(id) => Some(RowPlace::new(id.as_u128() as u16)),
                _ => None,
            },
            _ => None,
        };
        RowKey {
            table: self.number,
            place: place.unwrap_or_else(|| RowPlace::new(crc32fast::hash(&key) as u16)),
            key: key.into(),
        }
    }

    /// Drops the other foreign keys, with their comments.
    pub fn keep_references(&mut self, is_kept: impl Fn(&Reference) -> bool) {
        for reference in self.references.extract_if(.., |r| !is_kept(r)) {
            if self.about.has(&reference.name) {
                Arc::make_mut(&mut self.about).forget(&reference.name);
            }
        }
    }

    /// The stored form of everything except the id and the name.
    pub fn encode(&self) -> Arc<[u8]> {
        let mut out = Vec::new();
        let mut put = |value: Value| value.store(&mut out);
        let has_unchecked = self.columns.iter().any(|c| c.may_have_nulls)
            || self.checks.iter().any(|check| !check.is_valid)
            || self.references.iter().any(|r| !r.is_valid);
        let is_deferrable = |r: &Reference| r.deferral != Deferral::Never;
        let has_action =
            |r: &Reference| (r.on_delete, r.on_update) != (Action::Nothing, Action::Nothing);
        let is_to_unique = |r: &Reference| r.to.is_some();
        let has_sequence = |c: &Column| matches!(c.default, Some(Default::Sequence(..)));
        let version = match &self.placed_by {
            Some(_) if self.generated().next().is_some() => 30,
            Some(_) if self.columns.iter().any(has_sequence) => 23,
            Some(_) if self.references.iter().any(is_to_unique) => 20,
            Some(_) if self.columns.iter().any(|c| is_newest_type(c.ty)) => 18,
            Some(_) if self.columns.iter().any(|c| is_new_type(c.ty)) => 14,
            Some(_) if self.references.iter().any(has_action) => 12,
            Some(_) if self.references.iter().any(is_deferrable) => 10,
            Some(_) if has_unchecked => 8,
            Some(_) if self.columns.iter().any(|c| c.missing.is_some()) => 7,
            None => 1, // Nobody makes such tables any more, so they have none of the rest.
            Some(_) if !self.references.is_empty() => 4,
            Some(_) if !self.checks.is_empty() => 3,
            Some(_) => 2,
        };
        put(Value::Int(version));
        put(Value::Int(self.columns.len() as i64));
        for c in &self.columns {
            put(Value::Text(c.name.clone()));
            put(to_stored(c.ty).expect("all types are listed"));
            let limit = match c.limit {
                Limit::None => [0, 0, 0],
                Limit::Length(n) => [1, n, 0],
                Limit::Digits(p, s) => [2, p, s],
                Limit::Seconds(n) => [3, n, 0],
                Limit::Char(n) => [4, n, 0],
            };
            for n in limit {
                put(Value::Int(n.into()));
            }
            put(Value::Bool(c.not_null));
            let (kind, constant) = match &c.default {
                None => (0, Value::Null),
                Some(Default::Constant(value)) => (1, value.clone()),
                Some(Default::Now) => (2, Value::Null),
                Some(Default::UuidV7) => (3, Value::Null),
                Some(Default::UuidV4) => (4, Value::Null),
                Some(Default::Number(kind)) => (5, Value::Int(*kind as i64)),
                Some(Default::Computed(sql, _)) => (6, Value::Text(sql.clone())),
                Some(Default::Sequence(name, _)) => (7, Value::Text(name.key().into())),
                Some(Default::Generated(generated)) => (8, Value::Text(generated.sql.clone())),
            };
            put(Value::Int(kind));
            put(constant);
        }
        for columns in [Some(&self.key), self.placed_by.as_ref()] {
            let Some(columns) = columns else { continue };
            put(Value::Int(columns.len() as i64));
            for index in columns {
                put(Value::Int(*index as i64));
            }
        }
        if version >= 3 {
            put(Value::Int(self.checks.len() as i64));
            for check in &self.checks {
                put(Value::Text(check.name.clone()));
                put(Value::Text(check.sql.clone()));
            }
        }
        if version >= 4 {
            put(Value::Int(self.references.len() as i64));
            for reference in &self.references {
                put(Value::Text(reference.name.clone()));
                put(Value::Text(reference.table.key().into()));
                put(Value::Int(reference.columns.len() as i64));
                for index in &reference.columns {
                    put(Value::Int(*index as i64));
                }
            }
        }
        if version >= 7 {
            for column in &self.columns {
                put(Value::Bool(column.missing.is_some()));
                put(column.missing.clone().unwrap_or(Value::Null));
            }
        }
        if version >= 8 {
            let columns = self.columns.iter().map(|c| c.may_have_nulls);
            let checks = self.checks.iter().map(|check| !check.is_valid);
            let references = self.references.iter().map(|r| !r.is_valid);
            for is_unchecked in columns.chain(checks).chain(references) {
                put(Value::Bool(is_unchecked));
            }
        }
        if version >= 10 {
            for reference in &self.references {
                put(Value::Int(reference.deferral as i64));
            }
        }
        if version >= 12 {
            for reference in &self.references {
                put(Value::Int(reference.on_delete as i64));
                put(Value::Int(reference.on_update as i64));
            }
        }
        if version >= 20 {
            for reference in &self.references {
                let to = reference.to.iter().flatten();
                let to = to.map(|index| Value::Int(*index as i64));
                put(Value::Array(to.collect()));
            }
        }
        self.about.encode(out.into())
    }

    pub fn decode(number: TableNumber, name: &str, definition: &[u8]) -> Option<Self> {
        let (about, mut input) = About::decode(definition)?;
        let input = &mut input;
        fn int(input: &mut &[u8]) -> Option<i64> {
            match Value::load(input)? {
                Value::Int(n) => Some(n),
                _ => None,
            }
        }
        let version = int(input)?;
        if !matches!(version, 1..=4 | 7 | 8 | 10 | 12 | 14 | 18 | 20 | 23 | 30) {
            return None;
        }
        let mut columns = Vec::new();
        for _ in 0..int(input)? {
            let Value::Text(name) = Value::load(input)? else {
                return None;
            };
            let ty = from_stored(&Value::load(input)?)?;
            if version < 14 && is_new_type(ty) || version < 18 && is_newest_type(ty) {
                return None;
            }
            let [kind, a, b] = [int(input)?, int(input)?, int(input)?];
            let (a, b) = (u32::try_from(a).ok()?, u32::try_from(b).ok()?);
            let limit = match kind {
                0 => Limit::None,
                1 => Limit::Length(a),
                2 => Limit::Digits(a, b),
                3 => Limit::Seconds(a),
                4 => Limit::Char(a),
                _ => return None,
            };
            let not_null = Value::load(input)? == Value::Bool(true);
            let (kind, constant) = (int(input)?, Value::load(input)?);
            let computed = match &constant {
                Value::Text(sql) if kind == 6 => Some(sql.clone()),
                _ => None,
            };
            let default = match kind {
                0 => None,
                1 => Some(Default::Constant(constant)),
                2 => Some(Default::Now),
                3 => Some(Default::UuidV7),
                4 => Some(Default::UuidV4),
                5 => {
                    let Value::Int(kind) = constant else {
                        return None;
                    };
                    let kind = Numbered::ALL.get(usize::try_from(kind).ok()?)?;
                    Some(Default::Number(*kind))
                }
                6 => None,
                7 => match constant {
                    Value::Text(name) => Some(Default::Sequence(name.into(), None)),
                    _ => return None,
                },
                8 => match constant {
                    Value::Text(sql) => Some(Default::Generated(Generated::unresolved(sql))),
                    _ => return None,
                },
                _ => return None,
            };
            let mut column = Column {
                name,
                ty,
                limit,
                not_null,
                may_have_nulls: false,
                default,
                missing: None,
            };
            if let Some(Default::Constant(value)) = &mut column.default {
                with_names(ty, value);
            }
            if let Some(sql) = computed {
                column.default = plan::stored_default(&sql, &column).ok()?;
            }
            columns.push(column);
        }
        let positions = |input: &mut &[u8]| {
            let count = int(input)?;
            let positions = (0..count).map(|_| usize::try_from(int(input)?).ok());
            let positions = positions.collect::<Option<Vec<_>>>()?;
            let is_valid = !positions.is_empty() && positions.iter().all(|i| *i < columns.len());
            is_valid.then_some(positions)
        };
        let key = positions(input)?;
        let placed_by = match version {
            1 => None,
            _ => Some(positions(input)?),
        };
        let mut checks = Vec::new();
        if version >= 3 {
            for _ in 0..int(input)? {
                let (Value::Text(name), Value::Text(sql)) =
                    (Value::load(input)?, Value::load(input)?)
                else {
                    return None;
                };
                checks.push((name, sql));
            }
        }
        let mut references = Vec::new();
        if version >= 4 {
            for _ in 0..int(input)? {
                let (Value::Text(name), Value::Text(table)) =
                    (Value::load(input)?, Value::load(input)?)
                else {
                    return None;
                };
                let columns = positions(input)?;
                references.push(Reference {
                    name,
                    columns,
                    table: table.into(),
                    to: None,
                    is_valid: true,
                    deferral: Deferral::Never,
                    on_delete: Action::Nothing,
                    on_update: Action::Nothing,
                });
            }
        }
        if version >= 7 {
            for column in &mut columns {
                let has_value = Value::load(input)? == Value::Bool(true);
                let mut value = Value::load(input)?;
                with_names(column.ty, &mut value);
                column.missing = has_value.then_some(value);
            }
        }
        let mut are_checks_valid = vec![true; checks.len()];
        if version >= 8 {
            let columns = columns.iter_mut().map(|c| &mut c.may_have_nulls);
            for may_have_nulls in columns {
                *may_have_nulls = Value::load(input)? == Value::Bool(true);
            }
            let references = references.iter_mut().map(|r| &mut r.is_valid);
            for is_valid in are_checks_valid.iter_mut().chain(references) {
                *is_valid = Value::load(input)? != Value::Bool(true);
            }
        }
        if version >= 10 {
            for reference in &mut references {
                let deferral = usize::try_from(int(input)?).ok()?;
                reference.deferral = *Deferral::ALL.get(deferral)?;
            }
        }
        if version >= 12 {
            for reference in &mut references {
                for action in [&mut reference.on_delete, &mut reference.on_update] {
                    *action = *Action::ALL.get(usize::try_from(int(input)?).ok()?)?;
                }
            }
        }
        if version >= 20 {
            for reference in &mut references {
                let Value::Array(to) = Value::load(input)? else {
                    return None;
                };
                let to = to.iter().map(|index| match index {
                    Value::Int(index) => usize::try_from(*index).ok(),
                    _ => None,
                });
                let to: Vec<_> = to.collect::<Option<_>>()?;
                reference.to = (!to.is_empty()).then_some(to);
            }
        }
        let valid = input.is_empty()
            && placed_by
                .as_ref()
                .is_none_or(|p| p.iter().all(|i| key.contains(i)));
        if !valid {
            return None;
        }
        let mut table = Arc::new(Self {
            number,
            version: 0,
            is_new: false,
            newer: None,
            shows_time: false,
            name: name.into(),
            columns,
            key,
            placed_by,
            checks: Vec::new(),
            references,
            indexes: Vec::new(),
            sequences: Vec::new(),
            about: Arc::new(about),
        });
        let types = Types::of(&table.columns);
        plan::resolve_generated(&mut table, &types).ok()?;
        let checks = checks.into_iter().zip(are_checks_valid);
        let checks = checks.map(|((name, sql), is_valid)| {
            let condition = plan::check_condition(&table, &sql).ok()?;
            let check = Check::new(name, sql, condition);
            Some(Check { is_valid, ..check })
        });
        let checks = checks.collect::<Option<_>>()?;
        Arc::make_mut(&mut table).checks = checks;
        Some(Arc::unwrap_or_clone(table))
    }
}

/// The place of a row that these values decide about.
pub(crate) fn place_of<'a>(values: impl Iterator<Item = &'a Value>) -> RowPlace {
    let mut values = values.peekable();
    let first = values.next();
    if let (Some(Value::Uuid(id)), None) = (first, values.peek()) {
        return RowPlace::new(id.as_u128() as u16);
    }
    let mut bytes = Vec::new();
    for value in first.into_iter().chain(values) {
        value.store_sorted(&mut bytes);
    }
    RowPlace::new(crc32fast::hash(&bytes) as u16)
}

pub(crate) fn encode_row(values: &[Value]) -> Arc<[u8]> {
    // Most values take 9 bytes, or 5 and their text.
    let text = |value: &Value| match value {
        Value::Text(text) => text.len(),
        _ => 0,
    };
    let mut out = Vec::with_capacity(values.iter().map(|value| 9 + text(value)).sum());
    for value in values {
        value.store(&mut out);
    }
    out.into()
}

#[cfg(test)]
pub(crate) fn decode_row(mut bytes: &[u8], columns: usize) -> Option<Vec<Value>> {
    let row = (0..columns).map(|_| Value::load(&mut bytes)).collect();
    if bytes.is_empty() { row } else { None }
}

/// All tables and indexes at one moment.
#[derive(Clone, Debug)]
pub(crate) struct Catalog {
    /// What shard 0 has said. Empty in some tests.
    list: Arc<List>,
    /// Tables and indexes from this number on are new, see [`Table::is_new`]. `None` if there are none.
    first_new: Option<TableNumber>,
    tables: HashMap<Name, Arc<Table>>,
    /// The names of all indexes, with those of their tables.
    indexes: HashMap<Name, (Name, TableNumber)>,
    sequences: Sequences,
    views: BTreeMap<Name, Arc<View>>,
    pub users: Users,
    pub common: Common,
    /// Its entry in the list, if there is one.
    pub common_entry: Option<TableNumber>,
    pub types: Types,
    /// Without `public`.
    pub schemas: BTreeMap<String, Schema>,
    /// Where names without a schema are looked up.
    pub path: SearchPath,
    /// For the names in the queries of views, once somebody has asked.
    types_in_views: Lazy<Types>,
    /// What the system tables show of it, once somebody has asked.
    system: OnceLock<Arc<System>>,
    /// The same with other search paths.
    others: Others,
    /// The tables that refer to the one with this name, and which of their references do.
    referrers: HashMap<Name, Vec<(Arc<Table>, usize)>>,
    /// How often the list of tables had changed, see [`changes`](crate::state::changes).
    pub changes: u64,
    /// The same for the rights. Those of a transaction can be newer than its tables, see [`Self::with_rights_of`].
    pub rights_as_of: u64,
    pub edition: Edition,
    /// All tables with an earlier time than this one are here.
    pub as_of: Time,
}

/// The list of tables without the dropped ones, because there can be many more of those.
#[derive(Clone, Debug, std::default::Default)]
struct List {
    tables: BTreeMap<TableNumber, state::Table>,
    /// How many numbers were given out.
    len: u32,
    /// See [`changes`](crate::state::changes).
    changes: u64,
}

impl List {
    fn of(tables: &[state::Table]) -> Self {
        let numbered = (0..).map(TableNumber::new).zip(tables);
        let live = numbered.filter(|(_, table)| !table.is_dropped());
        Self {
            tables: live.map(|(number, t)| (number, t.clone())).collect(),
            len: tables.len() as u32,
            changes: state::changes(tables),
        }
    }
}

/// See [`Catalog::for_path`]. A changed copy of a catalog must not have those of the old one.
#[derive(Debug, std::default::Default)]
struct Others(Mutex<Vec<Arc<Catalog>>>);

impl Clone for Others {
    fn clone(&self) -> Self {
        Self::default()
    }
}

/// Worked out from the rest of a catalog. A changed copy has to do that again.
#[derive(Debug)]
struct Lazy<T>(OnceLock<T>);

impl<T> std::default::Default for Lazy<T> {
    fn default() -> Self {
        Self(OnceLock::new())
    }
}

impl<T> Clone for Lazy<T> {
    fn clone(&self) -> Self {
        Self::default()
    }
}

/// How many of [`Others`] are kept.
const MAX_OTHERS: usize = 16;

/// The sequences of all tables.
#[derive(Clone, Debug, std::default::Default)]
struct Sequences {
    names: HashMap<Name, TableNumber>,
    by_number: HashMap<TableNumber, Arc<Sequence>>,
}

impl Sequences {
    /// `None` if it can't be one of this table, which is that of the owner.
    fn add(
        &mut self,
        table: Option<&mut Table>,
        number: (TableNumber, Version),
        name: Name,
        new: NewSequence,
        is_new: bool,
    ) -> Option<()> {
        let column = match (&table, &new.owner) {
            (Some(table), Some(owner)) => Some(table.columns.get(owner.column)?),
            (None, None) => None,
            _ => return None,
        };
        let ty = new.ty.or(column.map(|column| column.ty))?;
        if column.is_some_and(Column::is_dropped)
            || !matches!(ty, Type::Int2 | Type::Int4 | Type::Int8)
        {
            return None;
        }
        let mut sequence = Sequence::new(name.clone(), number, ty, new);
        sequence.is_new = is_new;
        let sequence = Arc::new(sequence);
        if let Some(table) = table {
            table.sequences.push(sequence.clone());
        }
        self.names.insert(name, number.0);
        self.by_number.insert(number.0, sequence);
        Some(())
    }

    /// Fills in the numbers of the sequences that are defaults.
    fn fill_in(&self, tables: &mut HashMap<Name, Arc<Table>>) {
        for table in tables.values_mut() {
            let number_of = |column: &Column| match &column.default {
                Some(Default::Sequence(name, number)) => {
                    let new = self.names.get(name).copied();
                    (new != *number).then_some(new)
                }
                _ => None,
            };
            if !table.columns.iter().any(|c| number_of(c).is_some()) {
                continue;
            }
            for column in &mut Arc::make_mut(table).columns {
                if let Some(new) = number_of(column)
                    && let Some(Default::Sequence(_, number)) = &mut column.default
                {
                    *number = new;
                }
            }
        }
    }
}

/// What a transaction will change about the tables.
#[derive(Clone, Debug, Default)]
pub(crate) struct Pending {
    pub dropped: BTreeSet<TableNumber>,
    /// The new names and definitions.
    pub redefined: BTreeMap<TableNumber, (Arc<str>, Arc<[u8]>)>,
}

/// Two catalogs with the same one only differ in tables that are new. So what was planned with one is still right with the other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Edition {
    /// Counts whatever was dropped or redefined.
    changes: u64,
    /// Not 0 if a transaction makes tables or is about to change more.
    view: u64,
    /// Not 0 if names without a schema can mean something else than usual.
    path: u64,
}

impl Edition {
    /// Whether it is the same for everybody with this search path, and not only for one transaction.
    pub fn is_shared(self) -> bool {
        self.view == 0
    }

    /// What tells search paths apart. Empty for the usual one.
    pub fn path_key(self) -> String {
        match self.path {
            0 => String::new(),
            path => format!("{path:x}"),
        }
    }
}

impl Catalog {
    /// `changes` counts those of the list that `listings` is from, without the dropped ones. `None` if an index can't
    /// be one of its table.
    pub fn of(
        listings: impl IntoIterator<Item = Listing>,
        changes: u64,
        as_of: Time,
    ) -> Option<Self> {
        let listings: Vec<_> = listings.into_iter().collect();
        // Each one was made. What others were made doesn't matter, because they are gone.
        let edition = Edition {
            changes: changes - listings.len() as u64,
            view: 0,
            path: 0,
        };
        let mut tables = HashMap::new();
        let mut indexes = HashMap::new();
        let mut sequences = Sequences::default();
        let mut users = Users::default();
        let (mut common, mut common_entry) = (Common::default(), None);
        let mut types = Types::default();
        types.set_path(&SearchPath::default());
        let mut views = BTreeMap::new();
        let mut schemas = BTreeMap::new();
        // After TRUNCATE, a sequence can come before its table.
        let is_part =
            |listing: &Listing| matches!(listing, Listing::Index(..) | Listing::Sequence(..));
        let (parts, others) = listings.into_iter().partition::<Vec<_>, _>(is_part);
        for listing in others.into_iter().chain(parts) {
            match listing {
                Listing::Table(table) => {
                    tables.insert(table.name.clone(), table);
                }
                Listing::Index(number, name, index) => {
                    let of = tables.get_mut(&index.table)?;
                    of.indexes.push(TableIndex::of(&name, number, of, &index)?);
                    indexes.insert(name, (index.table, number.0));
                }
                Listing::Sequence(number, name, new) => {
                    let of = match &new.owner {
                        Some(owner) => Some(tables.get_mut(&owner.table)?),
                        None => None,
                    };
                    sequences.add(of, number, name, new, false)?;
                }
                Listing::User(name, user) => users.insert(name, user),
                Listing::Common(number, new) => (common, common_entry) = (new, Some(number)),
                Listing::Type(made) => types.insert(made),
                Listing::Schema(name, schema) => {
                    schemas.insert(name, schema);
                }
                Listing::View(view) => {
                    views.insert(view.name.clone(), view);
                }
            }
        }
        let mut tables: HashMap<_, _> = tables
            .into_iter()
            .map(|(name, table)| (name, Arc::new(table)))
            .collect();
        sequences.fill_in(&mut tables);
        Some(Self {
            referrers: referrers(&tables),
            tables,
            indexes,
            sequences,
            views,
            users,
            common,
            common_entry,
            types,
            types_in_views: Lazy::default(),
            schemas,
            path: SearchPath::default(),
            others: Others::default(),
            changes,
            rights_as_of: changes,
            edition,
            list: Arc::default(),
            first_new: None,
            as_of,
            system: OnceLock::new(),
        })
    }

    /// Reads the list of tables. `None` if it is damaged or from a later version.
    pub fn load(list: &[state::Table], as_of: Time) -> Result<Self, Error> {
        Self::of_list(List::of(list), as_of)
    }

    fn of_list(list: List, as_of: Time) -> Result<Self, Error> {
        let listings = list.tables.iter().map(|(number, t)| {
            let listing = Listing::decode(*number, t.version, &t.name, &t.definition);
            listing.ok_or_else(|| Error::UnknownTableFormat(t.name.to_string()))
        });
        let listings = listings.collect::<Result<Vec<_>, _>>()?;
        let catalog = Self::of(listings, list.changes, as_of);
        let catalog =
            catalog.ok_or_else(|| Error::UnknownTableFormat("of an index or a sequence".into()))?;
        Ok(Self {
            list: Arc::new(list),
            ..catalog
        })
    }

    /// The same after some changes. `view` must be a number that is only used for these.
    pub fn after(&self, pending: &Pending, view: u64) -> Result<Self, Error> {
        let mut list = (*self.list).clone();
        for (number, (name, definition)) in &pending.redefined {
            let Some(table) = list.tables.get_mut(number) else {
                continue; // Somebody else dropped it, so the commit will fail.
            };
            table.name = name.clone();
            table.definition = definition.clone();
            table.version += 1;
            list.changes += 1;
        }
        for number in &pending.dropped {
            let dropped = list.tables.remove(number);
            list.changes += u64::from(dropped.is_some());
        }
        self.with_list(list, view)
    }

    /// The same with a table or an index that a transaction makes. `view` must be a number that is only used for this.
    ///
    /// There can be thousands of tables, so this only looks at the new one.
    pub fn with(&self, name: Arc<str>, definition: Arc<[u8]>, view: u64) -> Result<Self, Error> {
        let unknown = || Error::UnknownTableFormat(name.to_string());
        // Somebody else can have dropped or altered the table since the statement looked at it.
        let changed = || Error::Rejected(Reject::TablesChanged(0));
        let number = self.next_number();
        let mut new = self.clone();
        match Listing::decode(number, 0, &name, &definition).ok_or_else(unknown)? {
            Listing::Table(mut table) => {
                table.is_new = true;
                new.tables.insert(table.name.clone(), Arc::new(table));
                new.sequences.fill_in(&mut new.tables);
            }
            Listing::Index(numbers, name, index) => {
                let table = new.tables.get_mut(&index.table).ok_or_else(changed)?;
                let made = TableIndex::of(&name, numbers, table, &index);
                let mut made = made.ok_or_else(changed)?;
                made.set_new();
                Arc::make_mut(table).indexes.push(made);
                new.indexes.insert(name, (index.table, number));
            }
            Listing::Sequence(numbers, name, sequence) => {
                let table = match &sequence.owner {
                    Some(owner) => {
                        let table = new.tables.get_mut(&owner.table).ok_or_else(changed)?;
                        Some(Arc::make_mut(table))
                    }
                    None => None,
                };
                let added = new.sequences.add(table, numbers, name, sequence, true);
                added.ok_or_else(changed)?;
                new.sequences.fill_in(&mut new.tables);
            }
            Listing::User(name, user) => new.users.insert(name, user),
            Listing::Common(number, common) => {
                (new.common, new.common_entry) = (common, Some(number));
            }
            Listing::Type(made) => new.types.insert(made),
            Listing::Schema(name, schema) => {
                new.schemas.insert(name, schema);
            }
            Listing::View(view) => {
                new.views.insert(view.name.clone(), view);
            }
        }
        new.referrers = referrers(&new.tables);
        let entry = state::Table {
            name,
            definition,
            posted_at: self.as_of,
            version: 0,
        };
        let list = Arc::make_mut(&mut new.list);
        list.tables.insert(number, entry);
        list.len += 1;
        list.changes += 1;
        new.first_new = self.first_new.or(Some(number));
        new.edition.view = view;
        new.system = OnceLock::new();
        Ok(new)
    }

    fn with_list(&self, list: List, view: u64) -> Result<Self, Error> {
        let mut new = Self::of_list(list, self.as_of)?;
        new.changes = self.changes;
        new.set_path(&self.path);
        // Those in the list are the ones from then.
        new.rights_as_of = self.changes;
        new.edition.view = view;
        new.first_new = self.first_new;
        let is_new = |number: TableNumber| self.first_new.is_some_and(|first| number >= first);
        for table in new.tables.values_mut() {
            if is_new(table.number) || table.indexes.iter().any(|i| is_new(i.number)) {
                let table = Arc::make_mut(table);
                table.is_new = is_new(table.number);
                let indexes = table.indexes.iter_mut();
                indexes
                    .filter(|index| is_new(index.number))
                    .for_each(TableIndex::set_new);
            }
            if table.sequences.iter().any(|s| is_new(s.number)) {
                for sequence in &mut Arc::make_mut(table).sequences {
                    if is_new(sequence.number) {
                        Arc::make_mut(sequence).is_new = true;
                    }
                }
            }
        }
        for (number, sequence) in &mut new.sequences.by_number {
            if is_new(*number) {
                Arc::make_mut(sequence).is_new = true;
            }
        }
        new.referrers = referrers(&new.tables);
        Ok(new)
    }

    /// The same tables with the rights that others have changed meanwhile, or `None` if nobody has changed anything. This
    /// one is of a transaction, and `newest` is the shared one.
    ///
    /// Without this, a transaction that makes a table would keep the rights from when it did. One that has changed something
    /// older can't go on when this returns something, see [`Self::is_too_old`]. `view` must be a number that is only used for this.
    pub fn with_rights_of(&self, newest: &Self, view: u64) -> Option<Self> {
        if newest.changes == self.rights_as_of {
            return None;
        }
        // Later numbers can stand for something else there.
        let is_same = |number: TableNumber| self.place_among_new(number).is_none();
        let mut new = self.clone();
        new.rights_as_of = newest.changes;
        // What was planned before doesn't know the newer versions of the tables.
        new.edition.view = view;
        new.system = OnceLock::new();
        let later = newest.users.all().filter(|(_, user)| !is_same(user.number));
        let later: BTreeSet<_> = later.map(|(_, user)| Role::of(user.number)).collect();
        new.users = Users::default();
        for (name, user) in newest.users.all().filter(|(_, user)| is_same(user.number)) {
            let mut user = user.clone();
            user.forget(&later);
            new.users.insert(name.into(), user);
        }
        for (name, user) in self.users.all().filter(|(_, user)| !is_same(user.number)) {
            new.users.insert(name.into(), user.clone());
        }
        if self.common_entry.is_none_or(is_same) {
            new.common.clone_from(&newest.common);
            new.common.forget(&later);
        }
        let tables = newest.tables.values();
        let mut rights: HashMap<_, _> = tables.map(|t| (t.number, &t.about.access)).collect();
        let views = newest.views.values();
        rights.extend(views.map(|v| (v.number, &v.new.about.access)));
        let sequences = newest.sequences.by_number.values();
        rights.extend(sequences.map(|s| (s.number, &s.about.access)));
        let schemas = newest.schemas.values();
        rights.extend(schemas.map(|s| (s.entry.0, &s.about.access)));
        let newer = |number, access: &Access| {
            let newer = rights.get(&number).filter(|_| is_same(number))?;
            if **newer == *access {
                return None;
            }
            let mut newer = Access::clone(newer);
            newer.forget(&later);
            Some(newer)
        };
        for schema in new.schemas.values_mut() {
            if let Some(access) = newer(schema.entry.0, &schema.about.access) {
                Arc::make_mut(&mut schema.about).access = access;
            }
        }
        for sequence in new.sequences.by_number.values_mut() {
            if let Some(access) = newer(sequence.number, &sequence.about.access) {
                Arc::make_mut(&mut Arc::make_mut(sequence).about).access = access;
            }
        }
        for table in new.tables.values_mut() {
            if let Some(access) = newer(table.number, &table.about.access) {
                Arc::make_mut(&mut Arc::make_mut(table).about).access = access;
            }
            if !table.sequences.is_empty() {
                for sequence in &mut Arc::make_mut(table).sequences {
                    if let Some(newer) = new.sequences.by_number.get(&sequence.number) {
                        sequence.clone_from(newer);
                    }
                }
            }
        }
        for view in new.views.values_mut() {
            if let Some(access) = newer(view.number, &view.new.about.access) {
                Arc::make_mut(&mut Arc::make_mut(view).new.about).access = access;
            }
        }
        for table in new.tables.values_mut() {
            let newest = newest.newest(table).filter(|_| is_same(table.number));
            let newer = newest.map(|t| t.version).filter(|v| *v > table.version);
            if table.newer != newer {
                Arc::make_mut(table).newer = newer;
            }
        }
        new.referrers = referrers(&new.tables);
        Some(new)
    }

    /// Whether the commit of a transaction that has changed `pending` will fail, because others have changed something as
    /// well. This one is the transaction's own.
    pub fn is_too_old(&self, newest: &Self, pending: &Pending) -> bool {
        let is_old = |number: &TableNumber| self.place_among_new(*number).is_none();
        let mut numbers = pending.dropped.iter().chain(pending.redefined.keys());
        // Or both have made the entry with the rights on the schema.
        let is_common_twice =
            self.common_entry.is_some_and(|n| !is_old(&n)) && newest.common_entry.is_some();
        newest.changes != self.changes && numbers.any(is_old) || is_common_twice
    }

    /// Which of the new tables and indexes this is, from 0, or `None` if it isn't new.
    pub fn place_among_new(&self, number: TableNumber) -> Option<usize> {
        let place = number.get().checked_sub(self.first_new?.get())?;
        Some(place as usize)
    }

    /// The number that the next table gets, if nobody else makes one before that.
    pub fn next_number(&self) -> TableNumber {
        TableNumber::new(self.list.len)
    }

    /// The number of a new table or index with this place, see [`Self::place_among_new`].
    pub fn new_number(&self, place: usize) -> Option<TableNumber> {
        Some(TableNumber::new(self.first_new?.get() + place as u32))
    }

    /// A table as it is now, or `None` if it was dropped.
    pub fn newest(&self, table: &Table) -> Option<&Arc<Table>> {
        let newest = self.table(&table.name);
        newest.filter(|newest| newest.number == table.number)
    }

    pub fn table_with(&self, number: TableNumber) -> Option<&Arc<Table>> {
        self.tables.values().find(|table| table.number == number)
    }

    /// Whether there is a table, an index, a sequence or a view with this name.
    pub fn has(&self, name: &Name) -> bool {
        self.tables.contains_key(name)
            || self.indexes.contains_key(name)
            || self.has_sequence(name)
            || self.views.contains_key(name)
    }

    /// Finds a view by its name.
    pub fn view(&self, name: &Name) -> Option<&Arc<View>> {
        self.views.get(name)
    }

    pub fn all_views(&self) -> impl Iterator<Item = &Arc<View>> {
        self.views.values()
    }

    /// Those of tables, indexes, sequences and views.
    pub fn names_of_relations(&self) -> impl Iterator<Item = &Name> {
        let sequences = self.sequences.names.keys();
        let others = self.indexes.keys().chain(self.views.keys());
        self.tables.keys().chain(sequences).chain(others)
    }

    pub fn has_sequence(&self, name: &Name) -> bool {
        self.sequences.names.contains_key(name)
    }

    pub fn sequence(&self, number: TableNumber) -> Option<&Arc<Sequence>> {
        self.sequences.by_number.get(&number)
    }

    pub fn sequence_named(&self, name: &Name) -> Option<&Arc<Sequence>> {
        self.sequence(*self.sequences.names.get(name)?)
    }

    pub fn all_sequences(&self) -> impl Iterator<Item = &Arc<Sequence>> {
        self.sequences.by_number.values()
    }

    /// All that have an owner, with what messages call them.
    pub fn owned(&self) -> impl Iterator<Item = (String, &Access)> {
        let title = |what: &str, name: &str| format!("{what} {name}");
        let tables = self.tables.values();
        let tables = tables.map(move |t| (title("table", t.name.plain()), &t.about.access));
        let views = self.views.values();
        let views = views.map(move |v| (title("view", v.name.plain()), &v.new.about.access));
        let sequences = self.sequences.by_number.values();
        let sequences =
            sequences.map(move |s| (title("sequence", s.name.plain()), &s.about.access));
        let types = self.types.all();
        let types = types.map(move |t| {
            (
                title("type", t.ty.definition().name.plain()),
                &t.about.access,
            )
        });
        let schemas = self.schemas.iter();
        let schemas = schemas.map(move |(name, s)| (title("schema", name), &s.about.access));
        let common = [("database".into(), &self.common.database)];
        let public = self.common.schema.iter();
        let public = public.map(|access| ("schema public".into(), access));
        tables
            .chain(public)
            .chain(views)
            .chain(sequences)
            .chain(types)
            .chain(schemas)
            .chain(common)
    }

    /// What keeps a role from being dropped.
    pub fn uses_of(&self, role: Role) -> Vec<String> {
        let mut found = Vec::new();
        for (title, access) in self.owned() {
            if access.owner == role {
                found.push(format!("owner of {title}"));
            } else if access.roles().contains(&role) {
                found.push(format!("privileges for {title}"));
            }
        }
        found.sort();
        let defaults = self.common.defaults.iter();
        let mut defaults = defaults.filter(|((owner, ..), acl)| {
            *owner == role || acl.0.iter().any(|g| [g.to, g.by].contains(&role))
        });
        if defaults.next().is_some() {
            found.push("default privileges".into());
        }
        found
    }

    pub fn table(&self, name: &Name) -> Option<&Arc<Table>> {
        self.tables.get(name)
    }

    pub fn index(&self, name: &Name) -> Option<(&Arc<Table>, &TableIndex)> {
        let (table, number) = self.indexes.get(name)?;
        let table = self.table(table)?;
        let index = table.indexes.iter().find(|i| i.number == *number)?;
        Some((table, index))
    }

    /// The names of the indexes of all tables.
    pub fn names_of_indexes(&self) -> HashMap<TableNumber, &Name> {
        let indexes = self.indexes.iter();
        let names = indexes.map(|(name, (_, number))| (*number, name));
        names.collect()
    }

    /// The indexes of a table, with their names.
    pub fn indexes_of(&self, table: &Table) -> Vec<(Name, TableIndex)> {
        let indexes = table.indexes.iter().filter_map(|index| {
            let mut names = self.indexes.iter();
            let (name, _) = names.find(|(_, (_, number))| *number == index.number)?;
            Some((name.clone(), index.clone()))
        });
        indexes.collect()
    }

    /// The tables that refer to this one, with their references to it.
    pub fn referrers(&self, name: &Name) -> impl Iterator<Item = (&Arc<Table>, &Reference)> {
        let referrers = self.referrers.get(name).into_iter().flatten();
        referrers.map(|(table, index)| (table, &table.references[*index]))
    }

    /// Finds what [`Reference::target`] returned, by its number.
    pub fn target_with(&self, number: TableNumber) -> Option<&Arc<Table>> {
        self.table_with(number).or_else(|| {
            let mut uniques = self.all_tables().flat_map(|table| table.uniques());
            let found = uniques.find(|(index, _)| index.number == number);
            found.map(|(_, unique)| &unique.entries)
        })
    }

    /// Finds a table by its name with an optional schema.
    pub fn find(&self, schema: Option<&str>, name: &str) -> Result<Relation, SqlError> {
        if let Some(table) = self.system_table(schema, name) {
            return Ok(Relation::Schema(table.clone()));
        }
        let resolved = self.resolve(schema, name);
        self.table_named(&resolved)
            .map(Relation::Table)
            .map_err(|error| {
                let is_missing = error.code == code::NO_TABLE;
                if is_missing {
                    // Those who may not look into the schema don't learn what is there.
                    needs::note(Need::of(&resolved, Rights::NONE));
                }
                if is_missing && (schema == Some("pg_catalog") || name.starts_with("pg_")) {
                    return error.hint("Poneglyph has only some of the system tables of Postgres.");
                }
                error
            })
    }

    /// The error says what else has this name.
    pub fn table_named(&self, name: &Name) -> Result<Arc<Table>, SqlError> {
        let is = |what: &str| {
            let message = format!("\"{name}\" is {what}, not a table");
            SqlError::new(code::WRONG_OBJECT, message)
        };
        match self.table(name) {
            Some(table) => Ok(table.clone()),
            None if self.indexes.contains_key(name) => Err(is("an index")),
            None if self.has_sequence(name) => Err(is("a sequence")),
            None if self.view(name).is_some() => Err(is("a view")),
            None => Err(SqlError::no_table(name)),
        }
    }

    pub fn all_tables(&self) -> impl Iterator<Item = &Arc<Table>> {
        self.tables.values()
    }

    /// The types as the queries of views name them, whatever the client's search path is.
    pub fn types_in_views(&self) -> &Types {
        if self.path.is_usual() {
            return &self.types;
        }
        self.types_in_views.0.get_or_init(|| {
            let mut types = self.types.clone();
            types.set_path(&SearchPath::default());
            types
        })
    }

    /// Whether a table was made after this time. Then the shards don't have its rows as of that time, not even if they were
    /// in one with the same name before a `TRUNCATE`.
    pub fn is_later(&self, table: &Table, at: Time) -> bool {
        let entry = self.list.tables.get(&table.number);
        !table.is_new && entry.is_some_and(|entry| entry.posted_at > at)
    }

    /// What the system tables show.
    pub fn system(&self) -> &Arc<System> {
        self.system.get_or_init(|| Arc::new(System::new(self)))
    }

    /// The same for a client who looks for names in these schemas.
    pub fn for_path(self: &Arc<Self>, path: &SearchPath) -> Arc<Self> {
        if self.path == *path {
            return self.clone();
        }
        let mut others = self.others.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(other) = others.iter().find(|other| other.path == *path) {
            return other.clone();
        }
        let mut new = Self::clone(self);
        new.set_path(path);
        new.system = OnceLock::new();
        let new = Arc::new(new);
        if others.len() == MAX_OTHERS {
            others.remove(0);
        }
        others.push(new.clone());
        new
    }

    fn set_path(&mut self, path: &SearchPath) {
        let mut hasher = DefaultHasher::new();
        path.hash(&mut hasher);
        // Something new can come before what a name has meant until now.
        self.changes.hash(&mut hasher);
        self.edition.path = match path.is_usual() {
            true => 0,
            false => hasher.finish().max(1),
        };
        self.path = path.clone();
        self.types.set_path(path);
    }
}

/// See [`Catalog::referrers`].
fn referrers(tables: &HashMap<Name, Arc<Table>>) -> HashMap<Name, Vec<(Arc<Table>, usize)>> {
    let mut referrers = HashMap::<_, Vec<_>>::new();
    for table in tables.values() {
        for (index, reference) in table.references.iter().enumerate() {
            let referrers = referrers.entry(reference.table.clone()).or_default();
            referrers.push((table.clone(), index));
        }
    }
    // Like in Postgres, the error is about the first one.
    for referrers in referrers.values_mut() {
        referrers.sort_by(|(a, i), (b, j)| (&a.name, i).cmp(&(&b.name, j)));
    }
    referrers
}

pub(crate) const DATABASE_NAME: &str = "poneglyph";

#[cfg(test)]
mod tests {
    use super::*;

    fn orders() -> Table {
        let columns = [
            ("id", Type::Uuid),
            ("customer", Type::Int8),
            ("note", Type::Text),
            ("made_at", Type::Timestamptz),
            ("token", Type::Uuid),
        ];
        let mut table = Table {
            is_new: false,
            newer: None,
            shows_time: false,
            number: TableNumber::new(3),
            version: 0,
            name: "orders".into(),
            columns: columns.map(|(name, ty)| Column::new(name, ty)).into(),
            key: vec![0],
            placed_by: None,
            checks: Vec::new(),
            references: Vec::new(),
            indexes: Vec::new(),
            sequences: Vec::new(),
            about: Arc::default(),
        };
        table.columns[0].default = Some(Default::UuidV7);
        table.columns[2].default = Some(Default::Constant(Value::Text("none".into())));
        table
    }

    #[test]
    fn an_index_can_be_read_back_and_fits_its_table() {
        let kinds = UNIQUE_VERSIONS.iter().map(|v| (Some(v.1), v.2));
        for (kind, is_filled) in kinds.chain([(None, true)]) {
            let number = TableNumber::new(9);
            let index = NewIndex {
                table: "orders".into(),
                columns: vec![4, 1],
                only: None,
                unique: kind,
                is_filled,
            };
            let bytes = index.encode();
            let listing = Listing::decode(number, 4, "i", &bytes);
            assert!(matches!(&listing, Some(Listing::Index(n, name, found))
            if *n == (number, 4) && *name == "i".into() && *found == index));
            for len in 0..bytes.len() {
                assert!(Listing::decode(number, 0, "i", &bytes[..len]).is_none());
            }
            let catalog = |columns: &[usize]| {
                let index = NewIndex {
                    columns: columns.into(),
                    ..index.clone()
                };
                let listings = [
                    Listing::Table(orders()),
                    Listing::Index((number, 0), "i".into(), index),
                ];
                Catalog::of(listings, 2, Time::ZERO)
            };
            let found = catalog(&[4, 1]).unwrap();
            let (table, index) = found.index(&"i".into()).unwrap();
            assert_eq!(
                (table.name.plain(), &*index.columns),
                ("orders", &[4, 1][..])
            );
            assert!(
                found.has(&"i".into()) && found.table(&"i".into()).is_none() && found.changes == 2
            );
            assert!(catalog(&[5]).is_none());
            let unique = index.unique.as_ref().map(|unique| unique.is_filled);
            assert_eq!(unique, kind.map(|_| is_filled));
            let alone = Listing::Index((number, 0), "i".into(), index_of_nothing());
            assert!(Catalog::of([alone], 1, Time::ZERO).is_none());
            // The table was dropped while a statement was making an index for it.
            let gone = index_of_nothing().encode();
            let result = found.with("j".into(), gone, 1);
            assert!(matches!(
                result,
                Err(Error::Rejected(Reject::TablesChanged(_)))
            ));
        }
    }

    fn index_of_nothing() -> NewIndex {
        NewIndex {
            only: None,
            table: "nothing".into(),
            columns: vec![0],
            unique: None,
            is_filled: true,
        }
    }

    #[test]
    fn a_definition_can_be_read_back() {
        let mut table = orders();
        table.columns[1].limit = Limit::Digits(10, 2);
        table.columns[2].limit = Limit::Length(5);
        table.columns[2].not_null = false;
        table.columns[3].default = Some(Default::Now);
        table.columns[4].default = Some(Default::UuidV4);
        table.key = vec![2, 0];
        for placed_by in [None, Some(vec![0]), Some(vec![2, 0])] {
            table.placed_by = placed_by;
            let bytes = table.encode();
            assert_eq!(
                Table::decode(TableNumber::new(3), "orders", &bytes),
                Some(table.clone())
            );
            for len in 0..bytes.len() {
                assert_eq!(
                    Table::decode(TableNumber::new(3), "orders", &bytes[..len]),
                    None
                );
            }
        }
        let conditions = ["customer > 0 OR orders.note IS NULL", "length(note) < 5"];
        let shared = Arc::new(table.clone());
        let check = |sql: &str| {
            let condition = plan::check_condition(&shared, sql).unwrap();
            Check::new(format!("{sql}?"), sql.into(), condition)
        };
        table.checks = conditions.map(check).into();
        let bytes = table.encode();
        let decode = |bytes: &[u8]| Table::decode(TableNumber::new(3), "orders", bytes);
        assert_eq!(decode(&bytes), Some(table.clone()));
        assert_eq!(table.checks[0].reads, [1, 2]);
        for len in 0..bytes.len() {
            assert_eq!(decode(&bytes[..len]), None);
        }
        // With foreign keys, also without checks.
        let mut other = table.clone();
        for (name, deferral) in [
            ("a", Deferral::Never),
            ("b", Deferral::Never),
            ("c", Deferral::Possible),
            ("d", Deferral::Initially),
        ] {
            other.references.push(Reference {
                name: name.into(),
                columns: vec![1, 0],
                table: "customers".into(),
                to: None,
                is_valid: name == "a",
                deferral,
                on_delete: Action::Nothing,
                on_update: Action::Nothing,
            });
            let bytes = other.encode();
            assert_eq!(decode(&bytes), Some(other.clone()));
            for len in 0..bytes.len() {
                assert_eq!(decode(&bytes[..len]), None);
            }
            other.checks.clear();
        }
        // With all that one can have.
        other.references[1].on_delete = Action::SetDefault;
        other.references[2].on_update = Action::Cascade;
        // Older versions took this one too.
        let sql = "current_user || set_config('application_name', 'x', false)";
        assert!(plan::stored_default(sql, &other.columns[2]).is_ok());
        let sql = "'C' || random()";
        other.columns[2].default = plan::stored_default(sql, &other.columns[2]).unwrap();
        assert!(matches!(
            other.columns[2].default,
            Some(Default::Computed(..))
        ));
        let bytes = other.encode();
        assert_eq!(decode(&bytes), Some(other.clone()));
        for len in 0..bytes.len() {
            assert_eq!(decode(&bytes[..len]), None);
        }
        other.references[0].columns = vec![table.columns.len()];
        assert_eq!(decode(&other.encode()), None);
        table.checks[1].sql = "gone < 5".into();
        assert_eq!(decode(&table.encode()), None);
        table.checks.clear();
        // Only the key can decide about the place.
        for wrong in [vec![], vec![1]] {
            table.placed_by = Some(wrong);
            assert_eq!(
                Table::decode(TableNumber::new(3), "orders", &table.encode()),
                None
            );
        }
    }

    /// The mapping is part of the storage format, so these results must never change.
    #[test]
    fn rows_from_before_a_column_was_added_can_be_read() {
        let mut table = orders();
        table.placed_by = Some(vec![0]);
        let old = vec![Value::Int(1); table.columns.len()];
        let bytes = encode_row(&old);
        assert_eq!(table.decode_row(&bytes), Some(old.clone()));
        for (name, missing) in [("a", Value::Null), ("b", Value::Int(7))] {
            table.columns.push(Column {
                missing: Some(missing),
                ..Column::new(name, Type::Int8)
            });
        }
        let last = table.columns.len() - 1;
        for _ in 0..2 {
            let row = table.decode_row(&bytes).unwrap();
            assert_eq!(row[..last - 1], old);
            assert_eq!(row[last - 1..], [Value::Null, Value::Int(7)]);
            // One that lacks a column which every row has is damaged.
            assert_eq!(table.decode_row(&encode_row(&old[1..])), None);
            let bytes = table.encode();
            let read = Table::decode(table.number, table.name.key(), &bytes);
            assert_eq!(read.as_ref(), Some(&table));
            for len in 0..bytes.len() {
                let part = Table::decode(table.number, table.name.key(), &bytes[..len]);
                assert_eq!(part, None);
            }
            table.columns[last - 1].drop();
            table.columns[last].may_have_nulls = true;
            assert_eq!(table.column("a"), None);
        }
    }

    #[test]
    fn the_place_of_a_row_is_fixed() {
        let mut table = orders();
        let id = "01941f29-7c00-7aaa-bfff-00000000fffe".parse().unwrap();
        let values = [Value::Uuid(id), Value::Int(42), Value::Text("x".into())];
        assert_eq!(table.row_key(&values).place, RowPlace::new(0xfffe));
        table.key = vec![1];
        assert_eq!(table.row_key(&values).place, RowPlace::new(17_078));
        table.key = vec![2, 1];
        assert_eq!(table.row_key(&values).place, RowPlace::new(5_254));

        table.key = vec![0];
        let key = |text| {
            let n = Value::parse(text, Type::Numeric).unwrap();
            table.row_key(&[n])
        };
        assert_eq!(key("1.0"), key("1.00"));
        assert_ne!(key("1.0"), key("10"));

        // Tables with sorted keys.
        table.key = vec![0, 1];
        table.placed_by = Some(vec![0]);
        assert_eq!(table.row_key(&values).place, RowPlace::new(0xfffe));
        table.placed_by = Some(vec![1]);
        assert_eq!(table.row_key(&values).place, RowPlace::new(37_733));
        table.placed_by = Some(vec![0, 1]);
        assert_eq!(table.row_key(&values).place, RowPlace::new(62_305));
    }
}
