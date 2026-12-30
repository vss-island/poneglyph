//! The tables that describe all others: those of `information_schema`, and the system tables of Postgres, which
//! commands such as `\d` in psql and many libraries read.
//!
//! No shard has them. Their rows are made from the [`Catalog`] whenever a query reads them, so they are always right.
//! What Poneglyph doesn't have, such as triggers, has a table without rows.

mod functions;
mod shown;
mod tables;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use sqlparser::ast::Expr;

pub(crate) use functions::{CatalogFunction, Known, Privilege, split_names};

use super::USER;
use super::catalog::{
    Catalog, Check, Column, DATABASE_NAME, DROPPED, Default, Deferral, Limit, Numbered, Reference,
    Table, UniqueKind,
};
use super::comments::Part;
use super::enums::{Enum, Types};
use super::float::Real;
use super::plan::parse_expression;
use super::sequence::{Owner, Sequence};
use super::settings::{Settings, is_fixed};
use super::value::{Type, Value};
use super::view::View;
use crate::numbers::TableNumber;

/// Such a table. Nobody can change it.
///
/// Except for views, its last column is `tableoid`, which nobody sees who doesn't ask for it.
#[derive(Debug)]
pub(crate) struct SchemaTable {
    pub schema: &'static str,
    pub name: &'static str,
    oid: i64,
    is_view: bool,
    pub columns: Vec<Column>,
}

struct Definition {
    name: &'static str,
    oid: i64,
    is_view: bool,
    /// Each column with its type. A question mark means that it can be null.
    columns: &'static str,
}

/// They have no fixed oids in Postgres.
const INFORMATION_SCHEMA: [Definition; 3] = [
    Definition {
        name: "tables",
        oid: 13_001,
        is_view: true,
        columns: "table_catalog text, table_schema text, table_name text, table_type text",
    },
    Definition {
        name: "columns",
        oid: 13_002,
        is_view: true,
        columns: "table_catalog text, table_schema text, table_name text, column_name text, \
                  ordinal_position int4, column_default? text, is_nullable text, data_type text, \
                  character_maximum_length? int4, character_octet_length? int4, numeric_precision? int4, \
                  numeric_precision_radix? int4, numeric_scale? int4, datetime_precision? int4, \
                  interval_type? text, interval_precision? int4, character_set_catalog? text, \
                  character_set_schema? text, character_set_name? text, collation_catalog? text, \
                  collation_schema? text, collation_name? text, domain_catalog? text, domain_schema? text, \
                  domain_name? text, udt_catalog text, udt_schema text, udt_name text, scope_catalog? text, \
                  scope_schema? text, scope_name? text, maximum_cardinality? int4, dtd_identifier text, \
                  is_self_referencing text, is_identity text, identity_generation? text, identity_start? text, identity_increment? text, \
                  identity_maximum? text, identity_minimum? text, identity_cycle text, \
                  is_generated text, generation_expression? text, is_updatable text",
    },
    Definition {
        name: "views",
        oid: 13_003,
        is_view: true,
        columns: "table_catalog? text, table_schema? text, table_name? text, view_definition? text, \
                  check_option? text, is_updatable? text, is_insertable_into? text, \
                  is_trigger_updatable? text, is_trigger_deletable? text, is_trigger_insertable_into? text",
    },
];

static TABLES: LazyLock<Vec<Arc<SchemaTable>>> = LazyLock::new(|| {
    let system = tables::DEFINITIONS.iter().map(|d| ("pg_catalog", d));
    let information = INFORMATION_SCHEMA.iter().map(|d| ("information_schema", d));
    let all = system.chain(information);
    all.map(|(schema, d)| Arc::new(SchemaTable::new(schema, d)))
        .collect()
});

impl SchemaTable {
    fn new(schema: &'static str, definition: &Definition) -> Self {
        let columns = definition.columns.split(',').map(|column| {
            let (name, ty) = column.trim().split_once(' ').expect("a name and a type");
            let known = name.trim_end_matches('?');
            Column {
                not_null: known == name,
                ..Column::new(known, type_named(ty).expect("a known type"))
            }
        });
        let table_oid = Column {
            not_null: true,
            ..Column::new(DROPPED, Type::Oid)
        };
        let columns = columns.chain((!definition.is_view).then_some(table_oid));
        Self {
            schema,
            name: definition.name,
            oid: definition.oid,
            is_view: definition.is_view,
            columns: columns.collect(),
        }
    }

    /// Those that `*` stands for.
    fn shown_columns(&self) -> &[Column] {
        &self.columns[..self.columns.len() - usize::from(!self.is_view)]
    }

    /// Where the column is that says which table a row is from.
    pub fn table_oid(&self) -> Option<usize> {
        (!self.is_view).then(|| self.columns.len() - 1)
    }

    /// A table by its name. Those of Postgres are also found without a schema.
    pub fn find(schema: Option<&str>, name: &str) -> Option<&'static Arc<Self>> {
        let schema = schema.unwrap_or("pg_catalog");
        TABLES.iter().find(|t| t.schema == schema && t.name == name)
    }

    /// A row with these values. The other columns are null if they can be, and otherwise false, 0 or empty.
    fn row<const N: usize>(&self, values: [(&str, Value); N]) -> Vec<Value> {
        let nothing = |column: &Column| match column.ty {
            _ if !column.not_null => Value::Null,
            Type::Bool => Value::Bool(false),
            Type::Text | Type::Letter => text(""),
            Type::Numeric => Value::Numeric(0.into()),
            _ => Value::Int(0),
        };
        let mut row: Vec<_> = self.columns.iter().map(nothing).collect();
        if let Some(index) = self.table_oid() {
            row[index] = Value::Int(self.oid);
        }
        for (name, value) in values {
            let index = self.columns.iter().position(|c| c.name == name);
            row[index.unwrap_or_else(|| panic!("{} has no {name}", self.name))] = value;
        }
        row
    }
}

/// A type of Postgres. Its number is that of its place in `pg_type` there.
#[derive(Clone, Copy)]
struct TypeRow {
    oid: i64,
    /// Of arrays of it.
    array: i64,
    name: &'static str,
    /// How it is written in SQL.
    title: &'static str,
    len: i64,
    category: &'static str,
    align: &'static str,
}

const fn type_row(
    (oid, array): (i64, i64),
    (name, title): (&'static str, &'static str),
    len: i64,
    category: &'static str,
    align: &'static str,
) -> TypeRow {
    TypeRow {
        oid,
        array,
        name,
        title,
        len,
        category,
        align,
    }
}

const TYPES: &[TypeRow] = &[
    type_row((16, 1000), ("bool", "boolean"), 1, "B", "c"),
    type_row((17, 1001), ("bytea", "bytea"), -1, "U", "i"),
    type_row((18, 1002), ("char", "\"char\""), 1, "Z", "c"),
    type_row((19, 1003), ("name", "name"), 64, "S", "c"),
    type_row((20, 1016), ("int8", "bigint"), 8, "N", "d"),
    type_row((21, 1005), ("int2", "smallint"), 2, "N", "s"),
    type_row((22, 1006), ("int2vector", "int2vector"), -1, "A", "i"),
    type_row((23, 1007), ("int4", "integer"), 4, "N", "i"),
    type_row((24, 1008), ("regproc", "regproc"), 4, "N", "i"),
    type_row((25, 1009), ("text", "text"), -1, "S", "i"),
    type_row((26, 1028), ("oid", "oid"), 4, "N", "i"),
    type_row((30, 1013), ("oidvector", "oidvector"), -1, "A", "i"),
    type_row((114, 199), ("json", "json"), -1, "U", "i"),
    type_row((3802, 3807), ("jsonb", "jsonb"), -1, "U", "i"),
    type_row((700, 1021), ("float4", "real"), 4, "N", "i"),
    type_row((701, 1022), ("float8", "double precision"), 8, "N", "d"),
    type_row((1043, 1015), ("varchar", "character varying"), -1, "S", "i"),
    type_row((1042, 1014), ("bpchar", "character"), -1, "S", "i"),
    type_row((1082, 1182), ("date", "date"), 4, "D", "i"),
    type_row(
        (1083, 1183),
        ("time", "time without time zone"),
        8,
        "D",
        "d",
    ),
    type_row(
        (1114, 1115),
        ("timestamp", "timestamp without time zone"),
        8,
        "D",
        "d",
    ),
    type_row((1186, 1187), ("interval", "interval"), 16, "T", "d"),
    type_row(
        (1184, 1185),
        ("timestamptz", "timestamp with time zone"),
        8,
        "D",
        "d",
    ),
    type_row((1700, 1231), ("numeric", "numeric"), -1, "N", "i"),
    type_row((2205, 2210), ("regclass", "regclass"), 4, "N", "i"),
    type_row((2206, 2211), ("regtype", "regtype"), 4, "N", "i"),
    type_row((2950, 2951), ("uuid", "uuid"), 16, "U", "c"),
    type_row((4089, 4090), ("regnamespace", "regnamespace"), 4, "N", "i"),
];

/// The same for one that somebody has made.
fn row_of_enum(ty: Enum) -> TypeRow {
    let oid = ty.id().oid().into();
    let names = (&*ty.definition().name, ty.title());
    type_row((oid, oid + 1), names, 4, "E", "i")
}

/// The type that a name of Postgres stands for here.
pub(crate) fn type_named(name: &str) -> Option<Type> {
    if let Some(element) = name.strip_suffix("[]") {
        return type_named(element)?.array();
    }
    let row = TYPES.iter().find(|row| row.name == name)?;
    Type::from_oid(row.oid as u32)
}

/// The oids of the schemas.
const PG_CATALOG: i64 = 11;
const PUBLIC: i64 = 2200;
const INFORMATION: i64 = 13_000;
const SCHEMAS: [(i64, &str); 3] = [
    (PG_CATALOG, "pg_catalog"),
    (PUBLIC, "public"),
    (INFORMATION, "information_schema"),
];

/// Of the only user.
const OWNER: i64 = 10;
/// Of the schema `public`: the role that whoever owns the database has.
const OWNER_OF_PUBLIC: i64 = 6171;
/// Of the only database.
const DATABASE: i64 = 5;
/// The ways in which tables and indexes are stored.
const HEAP: i64 = 2;
const BTREE: i64 = 403;
/// The collations.
const DEFAULT_COLLATION: i64 = 100;
const C_COLLATION: i64 = 950;
/// The first number that Postgres itself gives to what a user makes.
const FIRST_OID: i64 = 16_384;

/// The oid of a table, an index or a sequence.
pub(crate) fn oid_of(number: TableNumber) -> i64 {
    FIRST_OID + 2 * i64::from(number.get())
}

/// The number of what has this oid. `None` if that is a table of the system or the index of a primary key.
pub(crate) fn number_of(oid: i64) -> Option<TableNumber> {
    let place = oid.checked_sub(FIRST_OID).filter(|place| place % 2 == 0)?;
    u32::try_from(place / 2).ok().map(TableNumber::new)
}

/// The oid of the index of a primary key. It exists only in these tables, because the rows themselves have that order.
fn oid_of_key(table: &Table) -> i64 {
    oid_of(table.number) + 1
}

/// The oid of the rule that makes a view.
fn oid_of_rule(view: &View) -> i64 {
    oid_of(view.number) + 1
}

/// The oid of the default of a column. A column has only one, so any number will do that no other one has.
fn oid_of_default(table: i64, column: usize) -> i64 {
    (table << 11 | column as i64) & i64::from(u32::MAX)
}

/// The defaults of a table with the places of their columns, as `pg_attrdef` shows them.
fn listed_defaults(table: &Table) -> impl Iterator<Item = (usize, &Default)> {
    table.visible_columns().filter_map(|(index, column)| {
        let default = column.default.as_ref()?;
        column.identity().is_none().then_some((index, default))
    })
}

/// Everything of the [`Catalog`] by its oid.
#[derive(Debug)]
pub(crate) struct System {
    /// In the order of their oids.
    relations: BTreeMap<i64, Listed>,
    /// The tables, indexes and views by their schemas and names.
    names: HashMap<(i64, String), i64>,
    constraints: BTreeMap<i64, Constraint>,
    /// The names of the tables that foreign keys refer to.
    referred: HashSet<String>,
    types: Types,
    /// The names of all users by their oids.
    users: BTreeMap<i64, String>,
    /// Whether names in `public` are shown with the schema.
    with_schemas: bool,
    /// By the kind of what they are on, its oid and the number of the column, or 0.
    comments: BTreeMap<(Kind, i64, usize), String>,
}

/// What a comment can be on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    /// A table, a view, an index, a sequence or a column.
    Relation,
    Constraint,
    Type,
}

impl Kind {
    const ALL: [Self; 3] = [Self::Relation, Self::Constraint, Self::Type];

    /// The system table that lists them.
    fn table(self) -> &'static str {
        match self {
            Self::Relation => "pg_class",
            Self::Constraint => "pg_constraint",
            Self::Type => "pg_type",
        }
    }
}

/// A row of `pg_class`.
#[derive(Debug)]
enum Listed {
    Table(Arc<Table>),
    Index(Index),
    Sequence(Arc<Sequence>),
    View(Arc<View>),
    Schema(Arc<SchemaTable>),
}

#[derive(Debug)]
struct Index {
    name: String,
    table: Arc<Table>,
    columns: Vec<usize>,
    is_unique: bool,
    is_primary: bool,
}

/// A row of `pg_constraint`.
#[derive(Debug)]
enum Constraint {
    /// A primary key or `UNIQUE`, with the oid of its index.
    Key(i64),
    Check(Arc<Table>, Check),
    Reference(Arc<Table>, Reference),
}

impl Listed {
    fn name(&self) -> &str {
        match self {
            Self::Table(table) => &table.name,
            Self::Index(index) => &index.name,
            Self::Sequence(sequence) => &sequence.name,
            Self::View(view) => &view.name,
            Self::Schema(table) => table.name,
        }
    }

    /// Its columns, of which an index and a sequence have none here.
    fn columns(&self) -> &[Column] {
        match self {
            Self::Table(table) => &table.columns,
            Self::View(view) => &view.new.columns,
            Self::Schema(table) => table.shown_columns(),
            Self::Index(_) | Self::Sequence(_) => &[],
        }
    }

    fn schema(&self) -> i64 {
        match self {
            Self::Table(_) | Self::Index(_) | Self::Sequence(_) | Self::View(_) => PUBLIC,
            Self::Schema(table) if table.schema == "pg_catalog" => PG_CATALOG,
            Self::Schema(_) => INFORMATION,
        }
    }
}

impl Index {
    /// The names of its columns, as in SQL.
    fn columns(&self) -> String {
        names_of(&self.table, &self.columns)
    }

    fn definition(&self, with_schema: bool) -> String {
        format!(
            "CREATE {}INDEX {} ON {}{} USING btree ({})",
            if self.is_unique { "UNIQUE " } else { "" },
            quoted(&self.name),
            if with_schema { "public." } else { "" },
            quoted(&self.table.name),
            self.columns()
        )
    }
}

fn comments(
    relations: &BTreeMap<i64, Listed>,
    constraints: &BTreeMap<i64, Constraint>,
    types: &Types,
) -> BTreeMap<(Kind, i64, usize), String> {
    let mut comments = BTreeMap::new();
    let part = |table: &Table, part: Part, name: &str| {
        let parts = &table.comments.parts;
        parts.get(&(part, name.into())).cloned()
    };
    for (oid, listed) in relations {
        let on = match listed {
            Listed::Table(table) => &table.comments,
            Listed::View(view) => &view.new.comments,
            Listed::Sequence(sequence) => &sequence.comments,
            Listed::Index(index) => {
                let text = part(&index.table, Part::Index, &index.name);
                comments.extend(text.map(|text| ((Kind::Relation, *oid, 0), text)));
                continue;
            }
            Listed::Schema(_) => continue,
        };
        let whole = on.whole.iter().map(|text| (0, text));
        let columns = on.columns.iter().map(|(column, text)| (column + 1, text));
        let all = whole.chain(columns);
        comments.extend(all.map(|(column, text)| ((Kind::Relation, *oid, column), text.clone())));
    }
    for (oid, constraint) in constraints {
        let text = match constraint {
            Constraint::Key(index) => match relations.get(index) {
                Some(Listed::Index(index)) => part(&index.table, Part::Constraint, &index.name),
                _ => None,
            },
            Constraint::Check(table, check) => part(table, Part::Constraint, &check.name),
            Constraint::Reference(table, r) => part(table, Part::Constraint, &r.name),
        };
        comments.extend(text.map(|text| ((Kind::Constraint, *oid, 0), text)));
    }
    for made in types.all() {
        let oid = made.ty.id().oid().into();
        let whole = made.comments.whole.clone();
        comments.extend(whole.map(|text| ((Kind::Type, oid, 0), text)));
    }
    comments
}

fn has_indexes(listed: &Listed) -> bool {
    matches!(listed, Listed::Table(t) if t.key_name().is_some() || !t.indexes.is_empty())
}

impl System {
    /// A default as Postgres writes it.
    fn default_sql(&self, table: &Table, index: usize, default: &Default) -> String {
        let column = &table.columns[index];
        let of_items = if column.ty.element().is_some() {
            "[]"
        } else {
            ""
        };
        let schema = match column.ty.enumeration() {
            Some(_) => self.prefix(),
            None => "",
        };
        let ty = format!("{schema}{}{of_items}", type_of(column).title);
        let literal = |value: &Value| format!("'{}'::{ty}", value.to_string().replace('\'', "''"));
        match default {
            Default::Now => "now()".into(),
            Default::UuidV4 => "gen_random_uuid()".into(),
            Default::UuidV7 => "uuidv7()".into(),
            // One from a dump has the parentheses already.
            Default::Computed(sql, _) => match parse_expression(sql) {
                Ok(Expr::Nested(_)) => self.expression(sql),
                _ => format!("({})", self.expression(sql)),
            },
            Default::Number(_) | Default::Sequence(..) => {
                let name = match default {
                    Default::Sequence(name, _) => name,
                    _ => table.sequence_of(index).map_or("", |s| &s.name),
                };
                let name = quoted(name).replace('\'', "''");
                format!("nextval('{}{name}'::regclass)", self.prefix())
            }
            Default::Constant(value) => match value {
                Value::Null => format!("NULL::{ty}"),
                Value::Bool(b) => b.to_string(),
                // A whole number is a constant of its own type, whatever the column has.
                Value::Real(n) if !n.0.is_finite() => literal(value),
                Value::Double(n) if !n.0.is_finite() => literal(value),
                Value::Int(_) | Value::Numeric(_) | Value::Real(_) | Value::Double(_) => {
                    match value.to_string() {
                        number if !number.starts_with('-') => number,
                        number if number.parse::<i32>().is_ok() => format!("'{number}'::integer"),
                        number if number.parse::<i64>().is_ok() => format!("'{number}'::bigint"),
                        number => format!("'{number}'::numeric"),
                    }
                }
                value => literal(value),
            },
        }
    }

    /// What is in front of the name of something in `public`.
    fn prefix(&self) -> &'static str {
        match self.with_schemas {
            true => "public.",
            false => "",
        }
    }

    /// A table or a view that a user made.
    fn relation(&self, name: &str) -> Option<&Listed> {
        let listed = self
            .relations
            .get(self.names.get(&(PUBLIC, name.into()))?)?;
        matches!(listed, Listed::Table(_) | Listed::View(_)).then_some(listed)
    }

    pub fn new(catalog: &Catalog, with_schemas: bool) -> Self {
        let others = catalog.users.others();
        let mut users: BTreeMap<_, _> = others
            .map(|(name, user)| (oid_of(user.number), name.to_string()))
            .collect();
        users.insert(OWNER, USER.into());
        users.insert(OWNER_OF_PUBLIC, "pg_database_owner".into());
        let mut relations = BTreeMap::new();
        let mut constraints = BTreeMap::new();
        for table in TABLES.iter() {
            relations.insert(table.oid, Listed::Schema(table.clone()));
        }
        for sequence in catalog.all_sequences() {
            relations.insert(sequence.oid(), Listed::Sequence(sequence.clone()));
        }
        for view in catalog.all_views() {
            relations.insert(oid_of(view.number), Listed::View(view.clone()));
        }
        let mut tables: Vec<_> = catalog.all_tables().collect();
        tables.sort_by_key(|table| table.number);
        let names_of_indexes = catalog.names_of_indexes();
        let mut others = Vec::new();
        let mut referred = HashSet::new();
        for table in tables {
            relations.insert(oid_of(table.number), Listed::Table(table.clone()));
            if let Some(name) = table.key_name().filter(|_| !table.has_hidden_key()) {
                let key = Index {
                    name,
                    table: table.clone(),
                    columns: table.key.clone(),
                    is_unique: true,
                    is_primary: true,
                };
                relations.insert(oid_of_key(table), Listed::Index(key));
                constraints.insert(oid_of_key(table), Constraint::Key(oid_of_key(table)));
            }
            for index in &table.indexes {
                let Some(name) = names_of_indexes.get(&index.number) else {
                    continue;
                };
                let oid = oid_of(index.number);
                let kind = index.unique.as_ref().map(|unique| unique.kind);
                if index.is_constraint() {
                    constraints.insert(oid, Constraint::Key(oid));
                }
                let index = Index {
                    name: name.to_string(),
                    table: table.clone(),
                    columns: index.columns.clone(),
                    is_unique: kind.is_some(),
                    is_primary: kind == Some(UniqueKind::PrimaryKey),
                };
                relations.insert(oid, Listed::Index(index));
            }
            for check in &table.checks {
                let constraint = Constraint::Check(table.clone(), check.clone());
                others.push((&check.name, table.number, constraint));
            }
            for reference in &table.references {
                let constraint = Constraint::Reference(table.clone(), reference.clone());
                referred.insert(reference.table.clone());
                others.push((&reference.name, table.number, constraint));
            }
        }
        // Nothing has a number for these, so it is made from the name. It stays the same as long as the constraint
        // is there, except in the rare case that two of them would have the same.
        let mut taken = HashSet::new();
        for (name, number, constraint) in others {
            let mut hash = 0x811c_9dc5_u32;
            for byte in number.get().to_le_bytes().into_iter().chain(name.bytes()) {
                hash = (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193);
            }
            let mut oid = i64::from(hash | 1 << 31);
            while !taken.insert(oid) {
                oid = if oid == i64::from(u32::MAX) {
                    1 << 31
                } else {
                    oid + 1
                };
            }
            constraints.insert(oid, constraint);
        }
        // The name of a primary key's index isn't reserved, so something else can have it too. That one wins.
        let is_key = |r: &Listed| matches!(r, Listed::Index(index) if index.is_primary);
        let (keys, rest): (Vec<_>, Vec<_>) = relations.iter().partition(|(_, r)| is_key(r));
        let names = keys.into_iter().chain(rest);
        let names = names.map(|(oid, r)| ((r.schema(), r.name().into()), *oid));
        let comments = comments(&relations, &constraints, &catalog.types);
        Self {
            with_schemas,
            comments,
            names: names.collect(),
            relations,
            constraints,
            referred,
            types: catalog.types.clone(),
            users,
        }
    }

    /// The comment on something, whose kind can be unknown.
    fn comment(&self, kind: Option<&str>, oid: i64, column: usize) -> Option<&String> {
        let mut kinds = Kind::ALL.into_iter();
        kinds.find_map(|known| {
            let is_asked = kind.is_none_or(|kind| kind == known.table());
            self.comments
                .get(&(known, oid, column))
                .filter(|_| is_asked)
        })
    }

    fn descriptions(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.comments.iter().map(|((kind, oid, column), comment)| {
            let class = SchemaTable::find(None, kind.table()).map_or(0, |class| class.oid);
            table.row([
                ("objoid", Value::Int(*oid)),
                ("classoid", Value::Int(class)),
                ("objsubid", number(*column)),
                ("description", text(comment)),
            ])
        });
        // Every database of Postgres has this one, and pg_dump looks whether somebody has changed it.
        let class = SchemaTable::find(None, "pg_namespace").map_or(0, |class| class.oid);
        let public = table.row([
            ("objoid", Value::Int(PUBLIC)),
            ("classoid", Value::Int(class)),
            ("description", text("standard public schema")),
        ]);
        rows.chain([public]).collect()
    }

    /// The indexes, in the order of their oids.
    fn indexes(&self) -> impl Iterator<Item = (i64, &Index)> {
        self.relations.iter().filter_map(|(oid, r)| match r {
            Listed::Index(index) => Some((*oid, index)),
            _ => None,
        })
    }

    fn sequences(&self) -> impl Iterator<Item = &Arc<Sequence>> {
        self.relations.values().filter_map(|r| match r {
            Listed::Sequence(sequence) => Some(sequence),
            _ => None,
        })
    }

    /// The tables that a user made, with their oids.
    fn tables(&self) -> impl Iterator<Item = (i64, &Arc<Table>)> {
        self.relations.iter().filter_map(|(oid, r)| match r {
            Listed::Table(table) => Some((*oid, table)),
            _ => None,
        })
    }

    /// All rows of such a table.
    pub fn rows(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        match (table.schema, table.name) {
            ("information_schema", "tables") => self.information_tables(table),
            ("information_schema", "views") => self.information_views(table),
            ("information_schema", _) => self.information_columns(table),
            (_, "pg_class") => self.classes(table),
            (_, "pg_attribute") => self.attributes(table),
            (_, "pg_index") => self.index_rows(table),
            (_, "pg_constraint") => self.constraint_rows(table),
            (_, "pg_attrdef") => self.defaults(table),
            (_, "pg_tables") => self.tables_view(table),
            (_, "pg_views") => self.views_view(table),
            (_, "pg_indexes") => self.indexes_view(table),
            (_, "pg_sequence") => self.sequence_rows(table),
            (_, "pg_sequences") => self.sequences_view(table),
            (_, "pg_description") => self.descriptions(table),
            (_, "pg_depend") => self.dependencies(table),
            (_, "pg_type") => type_rows(table, &self.types),
            (_, "pg_rewrite") => self.rules(table),
            (_, "pg_enum") => label_rows(table, &self.types),
            (_, "pg_namespace") => {
                let rows = SCHEMAS.map(|(oid, name)| {
                    table.row([
                        ("oid", Value::Int(oid)),
                        ("nspname", text(name)),
                        (
                            "nspowner",
                            Value::Int(match oid {
                                PUBLIC => OWNER_OF_PUBLIC,
                                _ => OWNER,
                            }),
                        ),
                        (
                            "nspacl",
                            match oid {
                                PUBLIC => {
                                    let owner = "pg_database_owner";
                                    let all =
                                        [format!("{owner}=UC/{owner}"), format!("=U/{owner}")];
                                    Value::Array(all.map(Value::Text).into_iter().collect())
                                }
                                _ => Value::Null,
                            },
                        ),
                    ])
                });
                rows.into()
            }
            (_, "pg_am") => {
                let rows = [(HEAP, "heap", "t"), (BTREE, "btree", "i")];
                let rows = rows.map(|(oid, name, ty)| {
                    table.row([
                        ("oid", Value::Int(oid)),
                        ("amname", text(name)),
                        ("amtype", text(ty)),
                    ])
                });
                rows.into()
            }
            (_, "pg_opclass") => {
                let rows = CLASSES.iter().map(|(name, oid, family)| {
                    let ty = TYPES.iter().find(|ty| ty.name == *name);
                    table.row([
                        ("oid", Value::Int(*oid)),
                        (
                            "opcname",
                            text(&format!("{}_ops", name.trim_start_matches("any"))),
                        ),
                        ("opcmethod", Value::Int(BTREE)),
                        ("opcnamespace", Value::Int(PG_CATALOG)),
                        ("opcowner", Value::Int(OWNER)),
                        ("opcfamily", Value::Int(*family)),
                        ("opcintype", Value::Int(ty.map_or(ANY_ENUM, |ty| ty.oid))),
                        ("opcdefault", Value::Bool(true)),
                    ])
                });
                rows.collect()
            }
            (_, "pg_collation") => {
                let rows = [(DEFAULT_COLLATION, "default", "d"), (C_COLLATION, "C", "c")];
                let rows = rows.map(|(oid, name, provider)| {
                    table.row([
                        ("oid", Value::Int(oid)),
                        ("collname", text(name)),
                        ("collnamespace", Value::Int(PG_CATALOG)),
                        ("collowner", Value::Int(OWNER)),
                        ("collprovider", text(provider)),
                        ("collisdeterministic", Value::Bool(true)),
                        ("collencoding", Value::Int(-1)),
                        ("collcollate", text("C")),
                        ("collctype", text("C.UTF-8")),
                    ])
                });
                rows.into()
            }
            (_, "pg_database") => vec![table.row([
                ("oid", Value::Int(DATABASE)),
                ("datname", text(DATABASE_NAME)),
                ("datdba", Value::Int(OWNER)),
                ("encoding", Value::Int(functions::UTF8)),
                ("datlocprovider", text("c")),
                ("datallowconn", Value::Bool(true)),
                ("datconnlimit", Value::Int(-1)),
                // Text is sorted by its bytes.
                ("datcollate", text("C")),
                ("datctype", text("C.UTF-8")),
            ])],
            (_, "pg_roles") => {
                let rows = self.users.iter().map(|(oid, name)| {
                    // Nobody can be the owner of `public`, it is only a name.
                    let is_user = *oid != OWNER_OF_PUBLIC;
                    table.row([
                        ("oid", Value::Int(*oid)),
                        ("rolname", text(name)),
                        ("rolsuper", Value::Bool(is_user)),
                        ("rolinherit", Value::Bool(true)),
                        ("rolcreaterole", Value::Bool(is_user)),
                        ("rolcreatedb", Value::Bool(false)),
                        ("rolcanlogin", Value::Bool(is_user)),
                        ("rolreplication", Value::Bool(false)),
                        ("rolconnlimit", Value::Int(-1)),
                        ("rolpassword", text("********")),
                        ("rolbypassrls", Value::Bool(is_user)),
                    ])
                });
                rows.collect()
            }
            (_, "pg_user") => {
                let users = self.users.iter();
                let rows = users.filter(|(oid, _)| **oid != OWNER_OF_PUBLIC);
                let rows = rows.map(|(oid, name)| {
                    table.row([
                        ("usename", text(name)),
                        ("usesysid", Value::Int(*oid)),
                        ("usecreatedb", Value::Bool(false)),
                        ("usesuper", Value::Bool(true)),
                        ("userepl", Value::Bool(false)),
                        ("usebypassrls", Value::Bool(true)),
                        ("passwd", text("********")),
                    ])
                });
                rows.collect()
            }
            _ => Vec::new(),
        }
    }

    /// The tables and views that a user made, in the order of their names.
    fn tables_by_name(&self) -> Vec<&Listed> {
        let all = self.relations.values();
        let made = all.filter(|listed| matches!(listed, Listed::Table(_) | Listed::View(_)));
        let mut made: Vec<_> = made.collect();
        made.sort_by(|a, b| a.name().cmp(b.name()));
        made
    }

    /// The views that a user made.
    fn views(&self) -> impl Iterator<Item = &Arc<View>> {
        self.relations.values().filter_map(|r| match r {
            Listed::View(view) => Some(view),
            _ => None,
        })
    }

    fn views_view(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.views().map(|view| {
            table.row([
                ("schemaname", text("public")),
                ("viewname", text(&view.name)),
                ("viewowner", text(USER)),
                ("definition", text(&self.definition(view))),
            ])
        });
        rows.collect()
    }

    fn information_views(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.views().map(|view| {
            table.row([
                ("table_catalog", text(DATABASE_NAME)),
                ("table_schema", text("public")),
                ("table_name", text(&view.name)),
                ("view_definition", text(&self.definition(view))),
                ("check_option", text("NONE")),
                ("is_updatable", text("NO")),
                ("is_insertable_into", text("NO")),
                ("is_trigger_updatable", text("NO")),
                ("is_trigger_deletable", text("NO")),
                ("is_trigger_insertable_into", text("NO")),
            ])
        });
        rows.collect()
    }

    fn information_tables(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.tables_by_name().into_iter().map(|listed| {
            table.row([
                ("table_catalog", text(DATABASE_NAME)),
                ("table_schema", text("public")),
                ("table_name", text(listed.name())),
                (
                    "table_type",
                    text(match listed {
                        Listed::View(_) => "VIEW",
                        _ => "BASE TABLE",
                    }),
                ),
            ])
        });
        rows.collect()
    }

    fn information_columns(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for listed in self.tables_by_name() {
            let (name, columns, of) = match listed {
                Listed::Table(of) => (&of.name, &of.columns, Some(of)),
                Listed::View(view) => (&view.name, &view.new.columns, None),
                _ => continue,
            };
            let columns = columns.iter().enumerate();
            for (index, column) in columns.filter(|(_, column)| !column.is_dropped()) {
                let nullable = if column.never_null() { "NO" } else { "YES" };
                let mut row = table.row([
                    ("table_catalog", text(DATABASE_NAME)),
                    ("table_schema", text("public")),
                    ("table_name", text(name)),
                    ("column_name", text(&column.name)),
                    ("ordinal_position", number(index + 1)),
                    ("is_nullable", text(nullable)),
                    (
                        "data_type",
                        text(match column.ty.element() {
                            Some(_) => "ARRAY",
                            None if column.ty.enumeration().is_some() => "USER-DEFINED",
                            None => type_of(column).title,
                        }),
                    ),
                    (
                        "udt_name",
                        text(&match column.ty.element() {
                            Some(_) => format!("_{}", type_of(column).name),
                            None => type_of(column).name.into(),
                        }),
                    ),
                    ("udt_catalog", text(DATABASE_NAME)),
                    (
                        "udt_schema",
                        text(match column.ty.enumeration() {
                            Some(_) => "public",
                            None => "pg_catalog",
                        }),
                    ),
                    ("dtd_identifier", text(&(index + 1).to_string())),
                    ("is_self_referencing", text("NO")),
                    ("is_identity", text("NO")),
                    ("identity_cycle", text("NO")),
                    ("is_generated", text("NEVER")),
                    (
                        "is_updatable",
                        text(if of.is_some() { "YES" } else { "NO" }),
                    ),
                ]);
                for (name, value) in sizes(column) {
                    table.set(&mut row, name, Value::Int(value));
                }
                let Some(of) = of else {
                    rows.push(row);
                    continue;
                };
                let sequence = of.sequence_of(index);
                if let (Some(kind), Some(sequence)) = (column.identity(), sequence) {
                    let (min, max) = sequence.options.bounds(sequence.ty);
                    let (start, increment) = (sequence.options.start, sequence.options.increment);
                    let kind = match kind {
                        Numbered::Always => "ALWAYS",
                        _ => "BY DEFAULT",
                    };
                    let numbers = [start, increment, max, min].map(|n| text(&n.to_string()));
                    let [start, increment, max, min] = numbers;
                    table.set(&mut row, "is_identity", text("YES"));
                    table.set(&mut row, "identity_generation", text(kind));
                    table.set(&mut row, "identity_start", start);
                    table.set(&mut row, "identity_increment", increment);
                    table.set(&mut row, "identity_maximum", max);
                    table.set(&mut row, "identity_minimum", min);
                    if sequence.options.cycles {
                        table.set(&mut row, "identity_cycle", text("YES"));
                    }
                } else if let Some(default) = &column.default {
                    let sql = self.default_sql(of, index, default);
                    table.set(&mut row, "column_default", text(&sql));
                }
                rows.push(row);
            }
        }
        rows
    }

    fn classes(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.relations.iter().map(|(oid, listed)| {
            let (kind, columns, checks, method) = match listed {
                Listed::Table(table) => ("r", table.columns.len(), table.checks.len(), HEAP),
                Listed::Index(index) => ("i", index.columns.len(), 0, BTREE),
                Listed::Sequence(_) => ("S", 3, 0, 0),
                Listed::View(view) => ("v", view.new.columns.len(), 0, 0),
                Listed::Schema(table) if table.is_view => ("v", table.shown_columns().len(), 0, 0),
                Listed::Schema(table) => ("r", table.shown_columns().len(), 0, HEAP),
            };
            table.row([
                ("oid", Value::Int(*oid)),
                ("relname", text(listed.name())),
                ("relnamespace", Value::Int(listed.schema())),
                ("relowner", Value::Int(OWNER)),
                ("relam", Value::Int(method)),
                (
                    "relfilenode",
                    Value::Int(if kind == "v" { 0 } else { *oid }),
                ),
                // Nobody has counted the rows.
                ("reltuples", Value::Numeric((-1).into())),
                ("relhasindex", Value::Bool(has_indexes(listed))),
                ("relpersistence", text("p")),
                ("relkind", text(kind)),
                ("relnatts", number(columns)),
                ("relchecks", number(checks)),
                // In Postgres, a view is a rule that says what to read instead.
                ("relhasrules", Value::Bool(kind == "v")),
                // Postgres checks foreign keys with triggers, and psql only looks for foreign keys if there are any.
                ("relhastriggers", Value::Bool(self.has_references(listed))),
                ("relispopulated", Value::Bool(true)),
                // psql says something about it if it isn't this for a table of the system.
                (
                    "relreplident",
                    text(match listed {
                        Listed::Table(_) => "d",
                        _ => "n",
                    }),
                ),
            ])
        });
        rows.collect()
    }

    /// Whether a table refers to another one, or another one to it.
    fn has_references(&self, listed: &Listed) -> bool {
        let Listed::Table(table) = listed else {
            return false;
        };
        !table.references.is_empty() || self.referred.contains(&table.name)
    }

    fn attributes(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for (oid, listed) in &self.relations {
            let (columns, is_index): (Vec<&Column>, _) = match listed {
                Listed::Table(table) => (table.columns.iter().collect(), false),
                Listed::Schema(table) => (table.shown_columns().iter().collect(), false),
                Listed::View(view) => (view.new.columns.iter().collect(), false),
                Listed::Index(index) => {
                    let columns = index.columns.iter();
                    let columns = columns.map(|column| &index.table.columns[*column]);
                    (columns.collect(), true)
                }
                // Nobody can read them.
                Listed::Sequence(_) => continue,
            };
            for (index, column) in columns.into_iter().enumerate() {
                let dropped = format!("........pg.dropped.{}........", index + 1);
                let name = match column.is_dropped() {
                    true => &dropped,
                    false => &column.name,
                };
                let (ty, type_oid) = (type_of(column), oid_of_type(column));
                let is_array = matches!(column.ty, Type::Array(_));
                let identity = column.identity().filter(|_| !is_index);
                let has_default = !is_index && column.default.is_some() && identity.is_none();
                rows.push(table.row([
                    ("attrelid", Value::Int(*oid)),
                    ("attname", text(name)),
                    (
                        "atttypid",
                        Value::Int(if column.is_dropped() { 0 } else { type_oid }),
                    ),
                    ("attlen", Value::Int(if is_array { -1 } else { ty.len })),
                    ("attnum", number(index + 1)),
                    ("attcacheoff", Value::Int(-1)),
                    ("atttypmod", Value::Int(modifier(column.ty, column.limit))),
                    ("attndims", Value::Int(column.ty.element().is_some().into())),
                    ("attbyval", Value::Bool(!is_array && is_by_value(&ty))),
                    ("attalign", text(if is_array { "i" } else { ty.align })),
                    (
                        "attstorage",
                        text(if is_array { "x" } else { storage(&ty) }),
                    ),
                    ("attnotnull", Value::Bool(!is_index && column.never_null())),
                    ("atthasdef", Value::Bool(has_default)),
                    (
                        "attidentity",
                        text(match identity {
                            None => "",
                            Some(Numbered::Always) => "a",
                            Some(_) => "d",
                        }),
                    ),
                    ("attisdropped", Value::Bool(column.is_dropped())),
                    ("attislocal", Value::Bool(true)),
                    ("attstattarget", Value::Int(-1)),
                    ("attcollation", Value::Int(collation(&ty))),
                ]));
            }
        }
        rows
    }

    fn index_rows(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.indexes().map(|(oid, index)| {
            let list = |of: &dyn Fn(&Column) -> i64| {
                let columns = index.columns.iter();
                let of = columns.map(|c| Value::Int(of(&index.table.columns[*c])));
                Value::Array(of.collect())
            };
            table.row([
                ("indexrelid", Value::Int(oid)),
                ("indrelid", Value::Int(oid_of(index.table.number))),
                ("indnatts", number(index.columns.len())),
                ("indnkeyatts", number(index.columns.len())),
                ("indisunique", Value::Bool(index.is_unique)),
                ("indisprimary", Value::Bool(index.is_primary)),
                ("indimmediate", Value::Bool(true)),
                ("indisvalid", Value::Bool(true)),
                ("indisready", Value::Bool(true)),
                ("indislive", Value::Bool(true)),
                ("indkey", numbers(&index.columns)),
                (
                    "indclass",
                    list(&|c| class_of(&type_of(c)).unwrap_or_default()),
                ),
                ("indcollation", list(&|c| collation(&type_of(c)))),
                // Everything ascends, with nulls last.
                ("indoption", list(&|_| 0)),
            ])
        });
        rows.collect()
    }

    fn constraint_rows(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.constraints.iter().filter_map(|(oid, constraint)| {
            let common = |of: &Table, name: &str, kind, columns: &[usize], is_valid, index| {
                table.row([
                    ("oid", Value::Int(*oid)),
                    ("conname", text(name)),
                    ("connamespace", Value::Int(PUBLIC)),
                    ("contype", text(kind)),
                    ("convalidated", Value::Bool(is_valid)),
                    ("conrelid", Value::Int(oid_of(of.number))),
                    ("conindid", Value::Int(index)),
                    ("confupdtype", text(" ")),
                    ("confdeltype", text(" ")),
                    ("confmatchtype", text(if kind == "f" { "s" } else { " " })),
                    ("conislocal", Value::Bool(true)),
                    ("connoinherit", Value::Bool(kind != "c")),
                    ("conkey", numbers(columns)),
                ])
            };
            Some(match constraint {
                Constraint::Key(index) => {
                    let index = self.index(*index)?;
                    let kind = if index.is_primary { "p" } else { "u" };
                    common(&index.table, &index.name, kind, &index.columns, true, *oid)
                }
                Constraint::Check(of, check) => {
                    let mut columns = check.reads.clone();
                    columns.sort_unstable();
                    columns.dedup();
                    let mut row = common(of, &check.name, "c", &columns, check.is_valid, 0);
                    table.set(&mut row, "conbin", text(&check.sql));
                    row
                }
                Constraint::Reference(of, reference) => {
                    let (other, key) = self.table(&reference.table)?;
                    let columns = &reference.columns;
                    let referred = reference.referred_columns(key);
                    let index = match reference.target(key) {
                        Some(target) if reference.to.is_some() => oid_of(target.number),
                        _ => oid_of_key(key),
                    };
                    let mut row =
                        common(of, &reference.name, "f", columns, reference.is_valid, index);
                    table.set(&mut row, "confrelid", Value::Int(other));
                    table.set(&mut row, "confkey", numbers(referred));
                    let deferral = reference.deferral;
                    let is_deferrable = Value::Bool(deferral != Deferral::Never);
                    table.set(&mut row, "condeferrable", is_deferrable);
                    let is_deferred = Value::Bool(deferral == Deferral::Initially);
                    table.set(&mut row, "condeferred", is_deferred);
                    table.set(&mut row, "confdeltype", text(reference.on_delete.letter()));
                    table.set(&mut row, "confupdtype", text(reference.on_update.letter()));
                    row
                }
            })
        });
        rows.collect()
    }

    fn defaults(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for (oid, listed) in self.tables() {
            for (index, default) in listed_defaults(listed) {
                rows.push(table.row([
                    ("oid", Value::Int(oid_of_default(oid, index))),
                    ("adrelid", Value::Int(oid)),
                    ("adnum", number(index + 1)),
                    ("adbin", text(&self.default_sql(listed, index, default))),
                ]));
            }
        }
        rows
    }

    fn tables_view(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let all = self.relations.values();
        let tables = all.filter(|listed| match listed {
            Listed::Table(_) => true,
            Listed::Schema(table) => !table.is_view,
            Listed::Index(_) | Listed::Sequence(_) | Listed::View(_) => false,
        });
        let rows = tables.map(|listed| {
            table.row([
                ("schemaname", text(schema_name(listed.schema()))),
                ("tablename", text(listed.name())),
                ("tableowner", text(USER)),
                ("hasindexes", Value::Bool(has_indexes(listed))),
                ("hasrules", Value::Bool(false)),
                ("hastriggers", Value::Bool(self.has_references(listed))),
                ("rowsecurity", Value::Bool(false)),
            ])
        });
        rows.collect()
    }

    fn indexes_view(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.indexes().map(|(_, index)| {
            table.row([
                ("schemaname", text("public")),
                ("tablename", text(&index.table.name)),
                ("indexname", text(&index.name)),
                ("indexdef", text(&index.definition(true))),
            ])
        });
        rows.collect()
    }

    fn sequence_rows(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.sequences().map(|sequence| {
            let (min, max) = sequence.options.bounds(sequence.ty);
            table.row([
                ("seqrelid", Value::Int(sequence.oid())),
                ("seqtypid", Value::Int(sequence.ty.oid().into())),
                ("seqstart", Value::Int(sequence.options.start)),
                ("seqincrement", Value::Int(sequence.options.increment)),
                ("seqmax", Value::Int(max)),
                ("seqmin", Value::Int(min)),
                ("seqcache", Value::Int(1)),
                ("seqcycle", Value::Bool(sequence.options.cycles)),
            ])
        });
        rows.collect()
    }

    /// The last number isn't known here.
    fn sequences_view(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.sequences().map(|sequence| {
            let (min, max) = sequence.options.bounds(sequence.ty);
            table.row([
                ("schemaname", text("public")),
                ("sequencename", text(&sequence.name)),
                ("sequenceowner", text(USER)),
                ("data_type", text(sequence.ty.name())),
                ("start_value", Value::Int(sequence.options.start)),
                ("min_value", Value::Int(min)),
                ("max_value", Value::Int(max)),
                ("increment_by", Value::Int(sequence.options.increment)),
                ("cycle", Value::Bool(sequence.options.cycles)),
                ("cache_size", Value::Int(1)),
            ])
        });
        rows.collect()
    }

    /// In Postgres, a view is a rule that says what to read instead.
    fn rules(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.views().map(|view| {
            table.row([
                ("oid", Value::Int(oid_of_rule(view))),
                ("rulename", text("_RETURN")),
                ("ev_class", Value::Int(oid_of(view.number))),
                ("ev_type", text("1")),
                ("ev_enabled", text("O")),
                ("is_instead", Value::Bool(true)),
            ])
        });
        rows.collect()
    }

    /// What needs what: sequences the columns that they are made for, defaults their sequences, and views what they
    /// read. Constraints and indexes aren't here.
    fn dependencies(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let class = |name: &str| SchemaTable::find(None, name).map_or(0, |class| class.oid);
        let relations = class("pg_class");
        let mut rows = Vec::new();
        let mut add = |of: (&str, i64), (oid, column): (i64, usize), kind| {
            rows.push(table.row([
                ("classid", Value::Int(class(of.0))),
                ("objid", Value::Int(of.1)),
                ("refclassid", Value::Int(relations)),
                ("refobjid", Value::Int(oid)),
                ("refobjsubid", number(column)),
                ("deptype", text(kind)),
            ]));
        };
        for (oid, listed) in self.tables() {
            for sequence in &listed.sequences {
                let Some(Owner { column, .. }) = sequence.owner else {
                    continue;
                };
                let is_identity = listed.columns[column].identity().is_some()
                    && listed.sequence_of(column) == Some(sequence);
                let kind = if is_identity { "i" } else { "a" };
                add(("pg_class", sequence.oid()), (oid, column + 1), kind);
            }
            for (index, default) in listed_defaults(listed) {
                let of = ("pg_attrdef", oid_of_default(oid, index));
                add(of, (oid, index + 1), "a");
                let sequence = match default {
                    Default::Sequence(name, _) => {
                        let sequence = self.sequences().find(|s| s.name == *name);
                        sequence.map(|sequence| sequence.oid())
                    }
                    _ => listed.sequence_of(index).map(|sequence| sequence.oid()),
                };
                if let Some(sequence) = sequence {
                    add(of, (sequence, 0), "n");
                }
            }
        }
        for view in self.views() {
            let of = ("pg_rewrite", oid_of_rule(view));
            add(of, (oid_of(view.number), 0), "i");
            for read in &view.new.reads {
                if let Some(oid) = self.names.get(&(PUBLIC, read.table.clone())) {
                    add(of, (*oid, 0), "n");
                }
            }
        }
        rows
    }

    fn index(&self, oid: i64) -> Option<&Index> {
        match self.relations.get(&oid)? {
            Listed::Index(index) => Some(index),
            _ => None,
        }
    }

    /// A table that a user made, with its oid.
    fn table(&self, name: &str) -> Option<(i64, &Arc<Table>)> {
        let oid = self.names.get(&(PUBLIC, name.into()))?;
        match self.relations.get(oid)? {
            Listed::Table(table) => Some((*oid, table)),
            _ => None,
        }
    }
}

impl SchemaTable {
    /// The rows of `pg_settings`.
    pub fn setting_rows(&self, settings: &Settings, at_first: &Settings) -> Vec<Vec<Value>> {
        let rows = super::settings::all().map(|(name, first)| {
            let own = settings.get_set(name);
            self.row([
                ("name", text(name)),
                ("setting", text(settings.get(name).unwrap_or(first))),
                (
                    "context",
                    text(if is_fixed(name) { "internal" } else { "user" }),
                ),
                ("vartype", text("string")),
                (
                    "source",
                    text(if own.is_some() { "session" } else { "default" }),
                ),
                ("boot_val", text(first)),
                ("reset_val", text(at_first.get(name).unwrap_or(first))),
                ("pending_restart", Value::Bool(false)),
            ])
        });
        rows.collect()
    }

    fn set(&self, row: &mut [Value], name: &str, value: Value) {
        let index = self.columns.iter().position(|c| c.name == name);
        row[index.expect("it has this column")] = value;
    }
}

fn label_rows(table: &SchemaTable, types: &Types) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    for made in types.all() {
        let oid = i64::from(made.ty.id().oid());
        for (place, label) in (0..).zip(&made.ty.definition().labels) {
            rows.push(table.row([
                // Nothing refers to it.
                ("oid", Value::Int(oid + place)),
                ("enumtypid", Value::Int(oid)),
                ("enumsortorder", Value::Real(Real(label.place()))),
                ("enumlabel", text(&label.name)),
            ]));
        }
    }
    rows
}

fn type_rows(table: &SchemaTable, types: &Types) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    let made = types.all().map(|made| row_of_enum(made.ty));
    for ty in TYPES.iter().copied().chain(made) {
        let ty = &ty;
        let is_enum = ty.category == "E";
        let of_both = |oid, name: &str, len, category, element, array| {
            let is_array = array == 0;
            table.row([
                ("oid", Value::Int(oid)),
                ("typname", text(name)),
                (
                    "typnamespace",
                    Value::Int(if is_enum { PUBLIC } else { PG_CATALOG }),
                ),
                ("typowner", Value::Int(OWNER)),
                ("typlen", Value::Int(len)),
                ("typbyval", Value::Bool(!is_array && is_by_value(ty))),
                (
                    "typtype",
                    text(if is_enum && !is_array { "e" } else { "b" }),
                ),
                ("typcategory", text(category)),
                (
                    "typispreferred",
                    Value::Bool(
                        !is_array && ["bool", "text", "oid", "timestamptz"].contains(&name),
                    ),
                ),
                ("typisdefined", Value::Bool(true)),
                ("typdelim", text(",")),
                ("typelem", Value::Int(element)),
                ("typarray", Value::Int(array)),
                (
                    "typalign",
                    text(if is_array && ty.align != "d" {
                        "i"
                    } else {
                        ty.align
                    }),
                ),
                ("typstorage", text(if is_array { "x" } else { storage(ty) })),
                ("typtypmod", Value::Int(-1)),
                ("typcollation", Value::Int(collation(ty))),
            ])
        };
        // Postgres says that a name consists of `"char"`.
        let element = match ty.name {
            "name" => 18,
            "int2vector" => 21,
            "oidvector" => 26,
            _ => 0,
        };
        rows.push(of_both(
            ty.oid,
            ty.name,
            ty.len,
            ty.category,
            element,
            ty.array,
        ));
        let array = format!("_{}", ty.name);
        rows.push(of_both(ty.array, &array, -1, "A", ty.oid, 0));
    }
    rows
}

fn text(text: &str) -> Value {
    Value::Text(text.into())
}

fn number(n: usize) -> Value {
    Value::Int(n as i64)
}

/// Numbers of columns, as in `pg_constraint`.
fn numbers(columns: &[usize]) -> Value {
    Value::Array(columns.iter().map(|index| number(index + 1)).collect())
}

fn schema_name(oid: i64) -> &'static str {
    let schema = SCHEMAS.iter().find(|(known, _)| *known == oid);
    schema.map_or("", |(_, name)| name)
}

/// The type of a column, or that of its items.
fn type_of(column: &Column) -> TypeRow {
    if let Some(ty) = column.ty.enumeration() {
        return row_of_enum(ty);
    }
    let own = match column.ty {
        Type::Array(element) => element.ty(),
        ty => ty,
    };
    let oid = match (own, column.limit) {
        (Type::Text, Limit::Length(_)) => 1043,
        (ty, _) => i64::from(ty.oid()),
    };
    let row = TYPES.iter().find(|row| row.oid == oid);
    *row.expect("every type is there")
}

fn oid_of_type(column: &Column) -> i64 {
    let ty = type_of(column);
    match column.ty {
        Type::Array(_) => ty.array,
        _ => ty.oid,
    }
}

/// What Postgres calls the type modifier.
fn modifier(ty: Type, limit: Limit) -> i64 {
    match limit {
        // The bits above stand for years, seconds and all that is between them.
        Limit::Seconds(digits) if ty.element().unwrap_or(ty) == Type::Interval => {
            0x7fff << 16 | i64::from(digits)
        }
        Limit::None => -1,
        Limit::Length(n) | Limit::Char(n) => i64::from(n) + 4,
        Limit::Digits(precision, scale) => i64::from(precision << 16 | scale) + 4,
        Limit::Seconds(digits) => digits.into(),
    }
}

/// What `information_schema.columns` says about how much fits into a column.
fn sizes(column: &Column) -> Vec<(&'static str, i64)> {
    let binary = |digits| {
        vec![
            ("numeric_precision", digits),
            ("numeric_precision_radix", 2),
        ]
    };
    let whole = |digits| [binary(digits), vec![("numeric_scale", 0)]].concat();
    match (column.ty, column.limit) {
        (Type::Int2, _) => whole(16),
        (Type::Int4, _) => whole(32),
        (Type::Int8, _) => whole(64),
        (Type::Real, _) => binary(24),
        (Type::Double, _) => binary(53),
        (Type::Numeric, Limit::Digits(precision, scale)) => vec![
            ("numeric_precision", precision.into()),
            ("numeric_precision_radix", 10),
            ("numeric_scale", scale.into()),
        ],
        (Type::Numeric, _) => vec![("numeric_precision_radix", 10)],
        // A character has up to four bytes.
        (_, Limit::Length(n) | Limit::Char(n)) => vec![
            ("character_maximum_length", n.into()),
            ("character_octet_length", 4 * i64::from(n)),
        ],
        (Type::Text | Type::Char(_), _) => vec![("character_octet_length", 1 << 30)],
        (Type::Date, _) => vec![("datetime_precision", 0)],
        (Type::Time | Type::Timestamp | Type::Timestamptz | Type::Interval, limit) => {
            let digits = match limit {
                Limit::Seconds(digits) => digits.into(),
                _ => 6,
            };
            vec![("datetime_precision", digits)]
        }
        _ => Vec::new(),
    }
}

fn is_by_value(ty: &TypeRow) -> bool {
    (1..=8).contains(&ty.len)
}

/// How indexes compare this type, as in `pg_opclass`. Each has its name, its number and that of its family.
const ANY_ENUM: i64 = 3500;

const CLASSES: [(&str, i64, i64); 16] = [
    ("anyenum", 10_069, 3522),
    ("int4", 1978, 1976),
    ("int2", 1979, 1976),
    ("date", 3122, 434),
    ("int8", 3124, 1976),
    ("numeric", 3125, 1988),
    ("text", 3126, 1994),
    ("timestamptz", 3127, 434),
    ("float8", 3123, 1970),
    ("timestamp", 3128, 434),
    ("bool", 10003, 424),
    ("bytea", 10006, 428),
    ("float4", 10012, 1970),
    ("interval", 10022, 1982),
    ("time", 10038, 1996),
    ("uuid", 10065, 2968),
];

fn class_of(ty: &TypeRow) -> Option<i64> {
    let name = match ty.name {
        _ if ty.category == "E" => "anyenum",
        "varchar" => "text",
        name => name,
    };
    let class = CLASSES.iter().find(|(known, _, _)| *known == name);
    class.map(|(_, oid, _)| *oid)
}

fn storage(ty: &TypeRow) -> &'static str {
    match ty.name {
        "numeric" => "m",
        "int2vector" | "oidvector" => "p",
        _ if ty.len == -1 => "x",
        _ => "p",
    }
}

fn collation(ty: &TypeRow) -> i64 {
    match ty.name {
        "text" | "varchar" => DEFAULT_COLLATION,
        "name" => C_COLLATION,
        _ => 0,
    }
}

/// The names of some columns, as in SQL.
fn names_of(table: &Table, columns: &[usize]) -> String {
    let names = columns
        .iter()
        .map(|index| quoted(&table.columns[*index].name));
    names.collect::<Vec<_>>().join(", ")
}

/// A name as it has to be written in SQL.
pub(super) fn quoted(name: &str) -> String {
    let is_plain = name
        .chars()
        .all(|c| matches!(c, 'a'..='z' | '0'..='9' | '_'))
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && !name.is_empty()
        && !is_reserved(name);
    match is_plain {
        true => name.into(),
        false => format!("\"{}\"", name.replace('"', "\"\"")),
    }
}

/// Whether Postgres puts the name in quotes because it is a key word.
fn is_reserved(name: &str) -> bool {
    RESERVED.split_ascii_whitespace().any(|word| word == name)
}

/// The key words of Postgres 16 that it puts in quotes when it writes a name.
const RESERVED: &str = "\
    all analyse analyze and any array as asc asymmetric authorization between bigint \
    binary bit boolean both case cast char character check coalesce collate collation \
    column concurrently constraint create cross current_catalog current_date \
    current_role current_schema current_time current_timestamp current_user dec decimal \
    default deferrable desc distinct do else end except exists extract false fetch \
    float for foreign freeze from full grant greatest group grouping having ilike in \
    initially inner inout int integer intersect interval into is isnull join json_array \
    json_arrayagg json_object json_objectagg lateral leading least left like limit \
    localtime localtimestamp national natural nchar none normalize not notnull null \
    nullif numeric offset on only or order out outer overlaps overlay placing position \
    precision primary real references returning right row select session_user setof \
    similar smallint some substring symmetric system_user table tablesample then time \
    timestamp to trailing treat trim true union unique user using values varchar \
    variadic verbose when where window with xmlattributes xmlconcat xmlelement \
    xmlexists xmlforest xmlnamespaces xmlparse xmlpi xmlroot xmlserialize xmltable";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::plan::parse;
    use crate::sql::testing;

    fn text_of(table: &str, column: &str, system: &System) -> Vec<String> {
        let table = SchemaTable::find(None, table).unwrap();
        let index = table.columns.iter().position(|c| c.name == column).unwrap();
        let rows = system.rows(table);
        rows.iter().map(|row| row[index].to_string()).collect()
    }

    #[test]
    fn every_table_has_rows_that_fit_its_columns() {
        let catalog = testing::shop();
        let mut oids = HashSet::new();
        for table in TABLES.iter() {
            for row in catalog.system().rows(table) {
                assert_eq!(row.len(), table.columns.len(), "{}", table.name);
                for (value, column) in row.iter().zip(&table.columns) {
                    let name = format!("{}.{}", table.name, column.name);
                    let fits = match column.ty {
                        _ if value.is_null() => !column.not_null,
                        Type::Bool => matches!(value, Value::Bool(_)),
                        Type::Text | Type::Letter => matches!(value, Value::Text(_)),
                        Type::Array(_) | Type::Vector(_) => matches!(value, Value::Array(_)),
                        Type::Numeric => matches!(value, Value::Numeric(_)),
                        _ => matches!(value, Value::Int(_)),
                    };
                    assert!(fits, "{name}: {value}");
                }
            }
            assert!(oids.insert((table.schema, table.oid)), "{}", table.name);
        }
    }

    #[test]
    fn definitions_of_indexes_can_be_run_again() {
        let catalog = testing::catalog(&[
            r#"CREATE TABLE "order" (id int PRIMARY KEY, "a""b" int, "Aä" text)"#,
            r#"CREATE INDEX "1st" ON "order" ("a""b", id)"#,
            r#"CREATE INDEX "Select" ON "order" ("Aä")"#,
        ]);
        let sql = text_of("pg_indexes", "indexdef", catalog.system());
        assert_eq!(sql.len(), 3);
        for sql in sql {
            parse(&sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        }
    }

    #[test]
    fn names_are_quoted_only_if_they_must_be() {
        for name in ["a", "_a1", "name", "key", "type"] {
            assert_eq!(quoted(name), name);
        }
        for name in ["A", "1a", "a b", "ä", "", "order", "user", "select"] {
            assert_eq!(quoted(name), format!("\"{name}\""));
        }
        assert_eq!(quoted("a\"b"), "\"a\"\"b\"");
    }
}
