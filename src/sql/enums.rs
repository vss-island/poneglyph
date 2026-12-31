//! Types that somebody has made with `CREATE TYPE … AS ENUM`. Each is an entry in the list of tables, with a name that no
//! table can have.
//!
//! What a table stores about its columns has all of their types in it, and so has every message between nodes. So nobody
//! needs the list to read a value, and a dropped column can keep its type after that is gone.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use serde::{Deserialize, Serialize};

use super::about::About;
use super::catalog::{Column, encode_row};
use super::error::{SqlError, code};
use super::name::{Name, PUBLIC};
use super::schema::{SearchPath, nowhere};
use super::value::{Type, Value};
use crate::numbers::TableNumber;
use crate::types::Version;

/// Says that an entry in the list of tables is a type, see [`Listing`](super::catalog::Listing).
pub(super) const ENUM_VERSION: i64 = 19;

/// What the name of such an entry starts with.
const PREFIX: &str = "\0type ";

/// How far apart the labels are at first, so that others fit between them.
const STEP: i64 = 1 << 16;

/// Every message about a column with this type has all of its labels.
pub(super) const MAX_LABELS: usize = 1_000;

/// In bytes, like all names in Postgres.
const MAX_LABEL: usize = 63;

/// A type with a list of labels as its values.
///
/// It is as small as the other types because all that are the same share one definition, which stays in memory for as long
/// as the program runs. Only statements that make or change a type add one.
#[derive(Clone, Copy)]
pub struct Enum(&'static Definition);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Definition {
    /// A random one, which stays the same when the type changes. The number of the entry in the list of tables wouldn't do,
    /// because it can still change until the transaction that makes the type has committed.
    pub id: Id,
    pub name: Name,
    /// In their order.
    pub labels: Vec<Label>,
    /// The name in SQL, and that of its arrays.
    #[serde(skip)]
    titles: [String; 2],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) struct Id(u32);

impl Id {
    /// The oids from here on are for these types. Tables get there after half a billion others.
    pub const FIRST_OID: u32 = 1 << 30;

    pub fn random() -> Self {
        let mut bytes = [0; 4];
        getrandom::fill(&mut bytes).expect("the system has random numbers");
        Self(u32::from_ne_bytes(bytes) >> 3)
    }

    /// The type's oid. The next one is that of its arrays.
    pub fn oid(self) -> u32 {
        Self::FIRST_OID + 2 * self.0
    }

    fn of(n: i64) -> Option<Self> {
        let id = u32::try_from(n).ok()?;
        (id <= u32::MAX >> 3).then_some(Self(id))
    }
}

/// One of the values of a type.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Label {
    /// What stays the same when the label gets another name. It is what counts in comparisons.
    pub(crate) order: i64,
    pub(crate) name: Arc<str>,
}

impl Label {
    /// As Postgres counts it: from 1, and 1.5 between that and 2.
    pub(crate) fn place(&self) -> f32 {
        (self.order as f64 / STEP as f64) as f32
    }
}

impl PartialEq for Label {
    fn eq(&self, other: &Self) -> bool {
        self.order == other.order
    }
}

impl Eq for Label {}

impl Hash for Label {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.order.hash(state);
    }
}

impl PartialOrd for Label {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Label {
    fn cmp(&self, other: &Self) -> Ordering {
        self.order.cmp(&other.order)
    }
}

/// Where a new label goes.
pub(crate) enum Place<'a> {
    Last,
    Before(&'a str),
    After(&'a str),
}

impl Definition {
    pub fn new(id: Id, name: &Name, labels: &[String]) -> Result<Self, SqlError> {
        if labels.len() > MAX_LABELS {
            return Err(too_many_labels());
        }
        let mut known = HashSet::new();
        for label in labels {
            check_label(label)?;
            if !known.insert(label) {
                let message = format!("enum label \"{label}\" used more than once");
                return Err(SqlError::new(code::UNIQUE, message));
            }
        }
        let labels = (1..).zip(labels).map(|(place, name)| Label {
            order: place * STEP,
            name: name.as_str().into(),
        });
        Ok(Self::of(id, name, labels.collect()))
    }

    fn of(id: Id, name: &Name, labels: Vec<Label>) -> Self {
        let mut title = super::system::quoted(name.plain());
        if name.schema() != PUBLIC {
            title = format!("{}.{title}", super::system::quoted(name.schema()));
        }
        let titles = [title.clone(), title + "[]"];
        Self {
            id,
            name: name.clone(),
            labels,
            titles,
        }
    }

    pub fn renamed(&self, name: &Name) -> Self {
        Self::of(self.id, name, self.labels.clone())
    }

    /// The same with one more label.
    pub fn with(&self, name: &str, place: &Place) -> Result<Self, SqlError> {
        check_label(name)?;
        if self.labels.len() >= MAX_LABELS {
            return Err(too_many_labels());
        }
        let at = match place {
            Place::Last => self.labels.len(),
            Place::Before(other) => self.place_of(other)?,
            Place::After(other) => self.place_of(other)? + 1,
        };
        let before = at.checked_sub(1).map(|at| self.labels[at].order);
        let order = match (before, self.labels.get(at).map(|label| label.order)) {
            (None, None) => STEP,
            (Some(before), None) => before + STEP,
            (None, Some(after)) => after - STEP,
            (Some(before), Some(after)) if after - before > 1 => before + (after - before) / 2,
            _ => {
                let message = format!("no more labels fit at this place of type {}", self.title());
                return Err(SqlError::new(code::TOO_LARGE, message)
                    .hint("Make a new type with all labels, and change the columns to it."));
            }
        };
        let mut new = self.clone();
        let name = name.into();
        new.labels.insert(at, Label { order, name });
        Ok(new)
    }

    /// The same with another name for a label.
    pub fn with_name(&self, from: &str, to: &str) -> Result<Self, SqlError> {
        let place = self.place_of(from)?;
        check_label(to)?;
        if self.label(to).is_some() {
            return Err(label_exists(to));
        }
        let mut new = self.clone();
        new.labels[place].name = to.into();
        Ok(new)
    }

    fn place_of(&self, name: &str) -> Result<usize, SqlError> {
        let place = self.labels.iter().position(|label| &*label.name == name);
        place.ok_or_else(|| {
            let message = format!("\"{name}\" is not an existing enum label");
            SqlError::new(code::INVALID_PARAMETER, message)
        })
    }

    pub fn label(&self, name: &str) -> Option<&Label> {
        self.labels.iter().find(|label| &*label.name == name)
    }

    /// The label with this place in the order.
    pub fn label_at(&self, order: i64) -> Option<&Label> {
        let place = self
            .labels
            .binary_search_by_key(&order, |label| label.order);
        Some(&self.labels[place.ok()?])
    }

    /// The name in SQL.
    pub fn title(&self) -> &str {
        &self.titles[0]
    }

    /// The values in one entry of a row, see [`Self::load`].
    fn store(&self) -> Vec<Value> {
        let start = [
            Value::Int(self.id.0.into()),
            Value::Text(self.name.key().into()),
        ];
        let labels = self.labels.iter().cloned().map(Value::Enum);
        start.into_iter().chain(labels).collect()
    }

    /// Takes what [`Self::store`] has made.
    fn load(values: &[Value]) -> Option<Self> {
        let [Value::Int(id), Value::Text(name), labels @ ..] = values else {
            return None;
        };
        let labels = labels.iter().map(|label| match label {
            Value::Enum(label) => Some(label.clone()),
            _ => None,
        });
        let labels = labels.collect::<Option<Vec<_>>>()?;
        let is_sorted = labels.is_sorted_by(|a, b| a.order < b.order);
        let id = Id::of(*id)?;
        is_sorted.then(|| Self::of(id, &name.as_str().into(), labels))
    }

    /// What the list of tables has about the type.
    pub fn encode(&self) -> Arc<[u8]> {
        let version = [Value::Int(ENUM_VERSION)];
        encode_row(&version.into_iter().chain(self.store()).collect::<Vec<_>>())
    }

    /// Reads what [`Self::encode`] has made.
    pub fn decode(mut definition: &[u8]) -> Option<Self> {
        let mut values = Vec::new();
        while !definition.is_empty() {
            values.push(Value::load(&mut definition)?);
        }
        let [Value::Int(ENUM_VERSION), rest @ ..] = &*values else {
            return None;
        };
        Self::load(rest)
    }

    /// Makes a type of it.
    pub fn share(self) -> Enum {
        /// By what [`Definition::encode`] makes of them.
        type Known = HashMap<Arc<[u8]>, &'static Definition>;
        static KNOWN: LazyLock<Mutex<Known>> = LazyLock::new(Mutex::default);
        let mut known = KNOWN.lock().unwrap_or_else(PoisonError::into_inner);
        let new = || &*Box::leak(Box::new(self.clone()));
        Enum(known.entry(self.encode()).or_insert_with(new))
    }
}

fn check_label(label: &str) -> Result<(), SqlError> {
    if label.len() > MAX_LABEL {
        let message = format!("invalid enum label \"{label}\"");
        let error = SqlError::new(code::INVALID_NAME, message);
        return Err(error.hint("Labels can have up to 63 bytes."));
    }
    Ok(())
}

fn too_many_labels() -> SqlError {
    let message = format!("a type can't have more than {MAX_LABELS} labels");
    SqlError::new(code::TOO_LARGE, message)
}

pub(super) fn label_exists(label: &str) -> SqlError {
    let message = format!("enum label \"{label}\" already exists");
    SqlError::new(code::DUPLICATE_OBJECT, message)
}

pub(super) fn type_exists(name: &Name) -> SqlError {
    let message = format!("type \"{name}\" already exists");
    SqlError::new(code::DUPLICATE_OBJECT, message)
}

pub(super) fn no_type(name: &Name) -> SqlError {
    let message = format!("type \"{name}\" does not exist");
    SqlError::new(code::NO_SETTING, message)
}

/// The name of the type's entry in the list of tables.
pub(super) fn entry_name(name: &Name) -> Arc<str> {
    format!("{PREFIX}{}", name.key()).into()
}

/// The type that an entry with this name is about.
pub(super) fn name_in(entry: &str) -> &str {
    entry.strip_prefix(PREFIX).unwrap_or(entry)
}

impl Enum {
    pub(crate) fn definition(self) -> &'static Definition {
        self.0
    }

    pub(crate) fn id(self) -> Id {
        self.0.id
    }

    pub(crate) fn title(self) -> &'static str {
        &self.0.titles[0]
    }

    pub(crate) fn title_of_array(self) -> &'static str {
        &self.0.titles[1]
    }

    pub(crate) fn parse(self, text: &str) -> Result<Value, SqlError> {
        let label = self.0.label(text).cloned();
        label.map(Value::Enum).ok_or_else(|| {
            let message = format!("invalid input value for enum {}: \"{text}\"", self.title());
            SqlError::new(code::INVALID_TEXT, message)
        })
    }

    /// Puts this definition of the type in the place of others.
    pub(crate) fn renew(self, columns: &mut [Column]) {
        for column in columns {
            if column.ty.enumeration() == Some(self) {
                column.ty = column.ty.with_enumeration(self);
            }
        }
    }

    /// What a column stores about its type, if it is this one or arrays of it.
    pub(super) fn store(self, is_array: bool) -> Value {
        let start = [Value::Bool(is_array)];
        Value::Array(start.into_iter().chain(self.0.store()).collect())
    }

    /// Reads what [`Self::store`] has made.
    pub(super) fn load(stored: &[Value]) -> Option<Type> {
        let [Value::Bool(is_array), rest @ ..] = stored else {
            return None;
        };
        let ty = Type::Enum(Definition::load(rest)?.share());
        if *is_array { ty.array() } else { Some(ty) }
    }
}

/// Two are the same type if one was made from the other.
impl PartialEq for Enum {
    fn eq(&self, other: &Self) -> bool {
        self.0.id == other.0.id
    }
}

impl Eq for Enum {}

impl Hash for Enum {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.id.hash(state);
    }
}

impl fmt::Debug for Enum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Enum({:?}, {:?})", self.0.id, self.0.name)
    }
}

impl Serialize for Enum {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Enum {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let new = Definition::deserialize(deserializer)?;
        Ok(Definition::of(new.id, &new.name, new.labels).share())
    }
}

/// The types that somebody has made, by their names.
#[derive(Clone, Debug, Default)]
pub(crate) struct Types {
    made: BTreeMap<Name, Made>,
    /// Where names without a schema are looked up. `None` for those of some columns, which are found by that alone.
    path: Option<SearchPath>,
}

/// A type with the number and version of its entry in the list of tables.
#[derive(Clone, Debug)]
pub(crate) struct Made {
    pub entry: (TableNumber, Version),
    pub ty: Enum,
    pub about: Arc<About>,
}

impl Types {
    /// None at all.
    pub fn none() -> &'static Self {
        static NONE: Types = Types {
            made: BTreeMap::new(),
            path: None,
        };
        &NONE
    }

    /// Those of some columns, for expressions about them. Nobody must ask for their entries.
    pub fn of<'a>(columns: impl IntoIterator<Item = &'a Column>) -> Self {
        let mut types = Self::default();
        // A dropped one can have an older type with the same name.
        for column in columns.into_iter().filter(|column| !column.is_dropped()) {
            if let Some(ty) = column.ty.enumeration() {
                types.insert(Made {
                    entry: (TableNumber::new(0), 0),
                    ty,
                    about: Arc::default(),
                });
            }
        }
        types
    }

    pub fn insert(&mut self, made: Made) {
        self.made.insert(made.ty.0.name.clone(), made);
    }

    pub fn set_path(&mut self, path: &SearchPath) {
        self.path = Some(path.clone());
    }

    /// Finds the type that a statement calls this.
    pub fn find(&self, schema: Option<&str>, name: &str) -> Option<&Made> {
        match (schema, &self.path) {
            (Some(schema), Some(path)) => self.get(&Name::new(path.meant(schema), name)),
            (Some(schema), None) => self.get(&Name::new(schema, name)),
            (None, Some(path)) => {
                let mut names = path.iter().map(|schema| Name::new(schema, name));
                names.find_map(|name| self.get(&name))
            }
            (None, None) => {
                // Stored SQL means the one in `public` if there is no schema.
                if let Some(made) = self.get(&Name::new(PUBLIC, name)) {
                    return Some(made);
                }
                let mut found = self.all().filter(|m| m.ty.0.name.plain() == name);
                found.next().filter(|_| found.next().is_none())
            }
        }
    }

    /// The same for a name in `pg_type`, where the array of `e` is called `_e`. Returns whether it is that array.
    pub fn find_listed(&self, schema: Option<&str>, name: &str) -> Option<(&Made, bool)> {
        let find = |schema: Option<&str>| {
            let own = self.find(schema, name).map(|made| (made, false));
            own.or_else(|| Some((self.find(schema, name.strip_prefix('_')?)?, true)))
        };
        match (schema, &self.path) {
            // An array in one schema comes before what has its own name in a later one.
            (None, Some(path)) => path.iter().find_map(|schema| find(Some(schema))),
            _ => find(schema),
        }
    }

    /// The name of the type that a statement calls this. If there is none, there won't be one with the result either.
    pub fn resolve(&self, schema: Option<&str>, name: &str) -> Name {
        match (self.find(schema, name), schema) {
            (Some(made), _) => made.ty.0.name.clone(),
            (None, Some(schema)) => {
                let meant = self.path.as_ref().map(|path| path.meant(schema));
                Name::new(meant.unwrap_or(schema), name)
            }
            (None, None) => nowhere(name),
        }
    }

    pub fn get(&self, name: &Name) -> Option<&Made> {
        self.made.get(name)
    }

    pub fn all(&self) -> impl Iterator<Item = &Made> {
        self.made.values()
    }

    /// As it is now, or `None` if it is gone.
    pub fn newest(&self, ty: Enum) -> Option<&Made> {
        self.all().find(|made| made.ty == ty)
    }

    /// The same type with the definition that it has now, if it is still there.
    pub fn newest_of(&self, ty: Type) -> Type {
        let made = ty.enumeration().and_then(|ty| self.newest(ty));
        made.map_or(ty, |made| ty.with_enumeration(made.ty))
    }

    /// Gives new columns the newest definitions of their types.
    pub fn renew(&self, columns: &mut [Column]) -> Result<(), SqlError> {
        let types = columns.iter().filter(|column| !column.is_dropped());
        let types: Vec<_> = types.filter_map(|column| column.ty.enumeration()).collect();
        for ty in types {
            let newest = self.newest(ty).ok_or_else(|| no_type(&ty.0.name))?;
            newest.ty.renew(columns);
        }
        Ok(())
    }

    /// The type or the arrays of one that clients know by this number.
    pub fn with_oid(&self, oid: u32) -> Option<Type> {
        let made = self.all().map(|made| Type::Enum(made.ty));
        let mut all = made.flat_map(|ty| [Some(ty), ty.array()]).flatten();
        all.find(|ty| ty.oid() == oid)
    }
}
