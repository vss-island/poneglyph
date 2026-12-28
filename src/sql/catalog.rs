//! What tables exist, their columns, and how their rows are stored.

use std::collections::HashMap;
use std::sync::Arc;

use bigdecimal::{BigDecimal, RoundingMode};
use serde::{Deserialize, Serialize};

use super::error::{SqlError, code};
use super::value::{Type, Value, out_of_range};
use crate::types::RowKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) enum TableId {
    Accounts,
    Transfers,
    /// `accounts_at(…)`: the accounts as they were at a time.
    AccountsAt,
    /// A table made with `CREATE TABLE`.
    User(u32),
    /// `information_schema.tables` and `information_schema.columns`.
    SchemaTables,
    SchemaColumns,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Table {
    pub id: TableId,
    pub name: String,
    pub columns: Vec<Column>,
    /// The columns of the primary key.
    pub key: Vec<usize>,
    /// The columns of the key that decide the shard of a row. In such a table the bytes of the keys
    /// have the order of their values.
    ///
    /// `None` for tables from before there was such an order. All columns of their keys decide.
    pub placed_by: Option<Vec<usize>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Column {
    pub name: String,
    pub ty: Type,
    pub limit: Limit,
    pub not_null: bool,
    pub default: Option<Default>,
    /// The database fills it in, so it can't be inserted.
    pub generated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum Limit {
    None,
    /// `varchar(n)`, in characters.
    Length(u32),
    /// `numeric(precision, scale)`.
    Digits(u32, u32),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum Default {
    Constant(Value),
    Now,
    UuidV7,
    UuidV4,
}

impl Column {
    pub fn new(name: &str, ty: Type) -> Self {
        Self {
            name: name.into(),
            ty,
            limit: Limit::None,
            not_null: true,
            default: None,
            generated: false,
        }
    }

    fn generated(name: &str, ty: Type) -> Self {
        Self {
            generated: true,
            ..Self::new(name, ty)
        }
    }

    /// Applies the limits of the column to a value of its type.
    pub fn check(&self, value: Value) -> Result<Value, SqlError> {
        Ok(match (self.limit, value) {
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
            (Limit::Digits(precision, scale), Value::Numeric(n)) => {
                let n = n.with_scale_round(scale.into(), RoundingMode::HalfUp);
                let limit = BigDecimal::new(1.into(), i64::from(scale) - i64::from(precision));
                if n.abs() >= limit {
                    return Err(out_of_range(Type::Numeric));
                }
                Value::Numeric(n)
            }
            (_, value) => value,
        })
    }
}

impl Table {
    pub fn column(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// Checks a new value for a column, and applies the column's limits.
    pub fn check(&self, column: usize, value: Value) -> Result<Value, SqlError> {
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

    pub fn schema(&self) -> &'static str {
        match self.id {
            TableId::SchemaTables | TableId::SchemaColumns => "information_schema",
            TableId::Accounts | TableId::AccountsAt | TableId::Transfers | TableId::User(_) => {
                "public"
            }
        }
    }

    fn accounts() -> Self {
        Self {
            id: TableId::Accounts,
            name: "accounts".into(),
            columns: vec![
                Column {
                    default: Some(Default::UuidV7),
                    ..Column::new("id", Type::Uuid)
                },
                Column::new("ledger", Type::Int8),
                Column {
                    default: Some(Default::Constant(Value::Text("none".into()))),
                    ..Column::new("balance_limit", Type::Text)
                },
                Column::generated("balance", Type::Numeric),
                Column::generated("debits_posted", Type::Numeric),
                Column::generated("credits_posted", Type::Numeric),
                Column::generated("debits_pending", Type::Numeric),
                Column::generated("credits_pending", Type::Numeric),
                Column::generated("opened_at", Type::Timestamptz),
            ],
            key: vec![0],
            placed_by: None,
        }
    }

    /// Without the pending amounts, because those of the past aren't kept.
    fn accounts_at() -> Self {
        let mut columns = Self::accounts().columns;
        columns.retain(|c| !c.name.ends_with("_pending"));
        Self {
            id: TableId::AccountsAt,
            name: "accounts_at".into(),
            columns,
            key: vec![0],
            placed_by: None,
        }
    }

    fn transfers() -> Self {
        Self {
            id: TableId::Transfers,
            name: "transfers".into(),
            columns: vec![
                Column::new("id", Type::Uuid),
                Column::new("debit_account", Type::Uuid),
                Column::new("credit_account", Type::Uuid),
                Column::new("amount", Type::Numeric),
                Column::generated("posted_at", Type::Timestamptz),
            ],
            key: vec![0],
            placed_by: None,
        }
    }

    fn schema_table(id: TableId, name: &str, columns: &[(&str, Type)]) -> Self {
        Self {
            id,
            name: name.into(),
            columns: columns
                .iter()
                .map(|(name, ty)| Column::generated(name, *ty))
                .collect(),
            key: Vec::new(),
            placed_by: None,
        }
    }

    /// Where a row with this primary key is stored.
    ///
    /// If one UUID decides, it follows the rule for account and transfer ids, so a row can share a
    /// shard with them. Otherwise it is a checksum. Both rules are part of the storage format.
    pub fn row_key(&self, table: u32, values: &[Value]) -> RowKey {
        let Some(placed_by) = &self.placed_by else {
            return self.unsorted_row_key(table, values);
        };
        let mut key = Vec::new();
        for index in &self.key {
            values[*index].store_sorted(&mut key);
        }
        RowKey {
            table,
            place: place_of(placed_by.iter().map(|index| &values[*index])),
            key: key.into(),
        }
    }

    fn unsorted_row_key(&self, table: u32, values: &[Value]) -> RowKey {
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
                Value::Uuid(id) => Some(id.as_u128() as u16),
                _ => None,
            },
            _ => None,
        };
        RowKey {
            table,
            place: place.unwrap_or_else(|| crc32fast::hash(&key) as u16),
            key: key.into(),
        }
    }

    /// The stored form of everything except the id and the name.
    pub fn encode(&self) -> Arc<[u8]> {
        let mut out = Vec::new();
        let mut put = |value: Value| value.store(&mut out);
        put(Value::Int(if self.placed_by.is_some() { 2 } else { 1 }));
        put(Value::Int(self.columns.len() as i64));
        for c in &self.columns {
            put(Value::Text(c.name.clone()));
            let ty = Type::ALL.iter().position(|t| *t == c.ty);
            put(Value::Int(ty.expect("all types are listed") as i64));
            let limit = match c.limit {
                Limit::None => [0, 0, 0],
                Limit::Length(n) => [1, n, 0],
                Limit::Digits(p, s) => [2, p, s],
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
        out.into()
    }

    pub fn decode(number: u32, name: &str, mut input: &[u8]) -> Option<Self> {
        let input = &mut input;
        fn int(input: &mut &[u8]) -> Option<i64> {
            match Value::load(input)? {
                Value::Int(n) => Some(n),
                _ => None,
            }
        }
        let version = int(input)?;
        if !matches!(version, 1 | 2) {
            return None;
        }
        let mut columns = Vec::new();
        for _ in 0..int(input)? {
            let Value::Text(name) = Value::load(input)? else {
                return None;
            };
            let ty = *Type::ALL.get(usize::try_from(int(input)?).ok()?)?;
            let [kind, a, b] = [int(input)?, int(input)?, int(input)?];
            let (a, b) = (u32::try_from(a).ok()?, u32::try_from(b).ok()?);
            let limit = match kind {
                0 => Limit::None,
                1 => Limit::Length(a),
                2 => Limit::Digits(a, b),
                _ => return None,
            };
            let not_null = Value::load(input)? == Value::Bool(true);
            let (kind, constant) = (int(input)?, Value::load(input)?);
            let default = match kind {
                0 => None,
                1 => Some(Default::Constant(constant)),
                2 => Some(Default::Now),
                3 => Some(Default::UuidV7),
                4 => Some(Default::UuidV4),
                _ => return None,
            };
            columns.push(Column {
                name,
                ty,
                limit,
                not_null,
                default,
                generated: false,
            });
        }
        let mut positions = || {
            let count = int(input)?;
            let positions = (0..count).map(|_| usize::try_from(int(input)?).ok());
            positions.collect::<Option<Vec<_>>>()
        };
        let key = positions()?;
        let placed_by = match version {
            1 => None,
            _ => Some(positions()?),
        };
        let valid = input.is_empty()
            && !key.is_empty()
            && key.iter().all(|i| *i < columns.len())
            && placed_by
                .as_ref()
                .is_none_or(|p| !p.is_empty() && p.iter().all(|i| key.contains(i)));
        valid.then(|| Self {
            id: TableId::User(number),
            name: name.into(),
            columns,
            key,
            placed_by,
        })
    }
}

/// The place of a row that these values decide about.
pub(crate) fn place_of<'a>(values: impl Iterator<Item = &'a Value>) -> u16 {
    let mut values = values.peekable();
    let first = values.next();
    if let (Some(Value::Uuid(id)), None) = (first, values.peek()) {
        return id.as_u128() as u16;
    }
    let mut bytes = Vec::new();
    for value in first.into_iter().chain(values) {
        value.store_sorted(&mut bytes);
    }
    crc32fast::hash(&bytes) as u16
}

pub(crate) fn encode_row(values: &[Value]) -> Arc<[u8]> {
    let mut out = Vec::new();
    for value in values {
        value.store(&mut out);
    }
    out.into()
}

pub(crate) fn decode_row(mut bytes: &[u8], columns: usize) -> Option<Vec<Value>> {
    let row = (0..columns).map(|_| Value::load(&mut bytes)).collect();
    if bytes.is_empty() { row } else { None }
}

/// All tables at one moment. Tables are only ever added.
#[derive(Clone, Debug)]
pub(crate) struct Catalog {
    tables: HashMap<String, Arc<Table>>,
    accounts_at: Arc<Table>,
    schema_tables: Arc<Table>,
    schema_columns: Arc<Table>,
}

impl Catalog {
    pub fn new(user_tables: impl IntoIterator<Item = Table>) -> Self {
        let tables = [Table::accounts(), Table::transfers()]
            .into_iter()
            .chain(user_tables)
            .map(|t| (t.name.clone(), Arc::new(t)))
            .collect();
        let text = |name| (name, Type::Text);
        Self {
            tables,
            accounts_at: Arc::new(Table::accounts_at()),
            schema_tables: Arc::new(Table::schema_table(
                TableId::SchemaTables,
                "tables",
                &[
                    text("table_catalog"),
                    text("table_schema"),
                    text("table_name"),
                    text("table_type"),
                ],
            )),
            schema_columns: Arc::new(Table::schema_table(
                TableId::SchemaColumns,
                "columns",
                &[
                    text("table_catalog"),
                    text("table_schema"),
                    text("table_name"),
                    text("column_name"),
                    ("ordinal_position", Type::Int4),
                    text("is_nullable"),
                    text("data_type"),
                ],
            )),
        }
    }

    pub fn len(&self) -> usize {
        self.tables.len()
    }

    pub fn table(&self, name: &str) -> Option<&Arc<Table>> {
        self.tables.get(name)
    }

    /// Finds a table by its name with an optional schema.
    pub fn find(&self, schema: Option<&str>, name: &str) -> Result<Arc<Table>, SqlError> {
        let found = match (schema, name) {
            (None | Some("public"), name) => self.table(name),
            (Some("information_schema"), "tables") => Some(&self.schema_tables),
            (Some("information_schema"), "columns") => Some(&self.schema_columns),
            _ => None,
        };
        let schema_prefix = schema.map(|s| format!("{s}.")).unwrap_or_default();
        found.cloned().ok_or_else(|| {
            let message = format!("relation \"{schema_prefix}{name}\" does not exist");
            let error = SqlError::new(code::NO_TABLE, message);
            if schema == Some("pg_catalog") || name.starts_with("pg_") {
                return error.hint(
                    "Poneglyph has no Postgres system tables, which commands such as \\d use. \
                     Query information_schema.tables or information_schema.columns instead.",
                );
            }
            error
        })
    }

    /// Finds a function that is used like a table.
    pub fn function(&self, schema: Option<&str>, name: &str) -> Option<Arc<Table>> {
        let found = matches!((schema, name), (None | Some("public"), "accounts_at"));
        found.then(|| self.accounts_at.clone())
    }

    /// The rows of `information_schema.tables` or `information_schema.columns`.
    pub fn schema_rows(&self, id: TableId) -> Vec<Vec<Value>> {
        let text = |s: &str| Value::Text(s.into());
        let mut tables: Vec<_> = self.tables.values().collect();
        tables.sort_by(|a, b| a.name.cmp(&b.name));
        let mut rows = Vec::new();
        for table in tables {
            let start = [text(DATABASE_NAME), text("public"), text(&table.name)];
            if id == TableId::SchemaTables {
                rows.push(start.into_iter().chain([text("BASE TABLE")]).collect());
                continue;
            }
            for (i, c) in table.columns.iter().enumerate() {
                let nullable = text(if c.not_null { "NO" } else { "YES" });
                let rest = [
                    text(&c.name),
                    Value::Int(i as i64 + 1),
                    nullable,
                    text(c.ty.name()),
                ];
                rows.push(start.iter().cloned().chain(rest).collect());
            }
        }
        rows
    }
}

pub(crate) const DATABASE_NAME: &str = "poneglyph";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_definition_can_be_read_back() {
        let mut table = Table::accounts();
        table.id = TableId::User(3);
        for c in &mut table.columns {
            c.generated = false;
        }
        table.columns[1].limit = Limit::Digits(10, 2);
        table.columns[2].limit = Limit::Length(5);
        table.columns[3].default = Some(Default::Now);
        table.columns[4].default = Some(Default::UuidV4);
        table.key = vec![2, 0];
        for placed_by in [None, Some(vec![0]), Some(vec![2, 0])] {
            table.placed_by = placed_by;
            let bytes = table.encode();
            assert_eq!(Table::decode(3, "accounts", &bytes), Some(table.clone()));
            for len in 0..bytes.len() {
                assert_eq!(Table::decode(3, "accounts", &bytes[..len]), None);
            }
        }
        // Only the key can decide about the place.
        for wrong in [vec![], vec![1]] {
            table.placed_by = Some(wrong);
            assert_eq!(Table::decode(3, "accounts", &table.encode()), None);
        }
    }

    /// The mapping is part of the storage format, so these results must never change.
    #[test]
    fn the_place_of_a_row_is_fixed() {
        let mut table = Table::accounts();
        let id = "01941f29-7c00-7aaa-bfff-00000000fffe".parse().unwrap();
        let values = [Value::Uuid(id), Value::Int(42), Value::Text("x".into())];
        assert_eq!(table.row_key(0, &values).place, 0xfffe);
        table.key = vec![1];
        assert_eq!(table.row_key(0, &values).place, 17_078);
        table.key = vec![2, 1];
        assert_eq!(table.row_key(0, &values).place, 5_254);

        table.key = vec![0];
        let key = |text| {
            let n = Value::parse(text, Type::Numeric).unwrap();
            table.row_key(0, &[n])
        };
        assert_eq!(key("1.0"), key("1.00"));
        assert_ne!(key("1.0"), key("10"));

        // Tables with sorted keys.
        table.key = vec![0, 1];
        table.placed_by = Some(vec![0]);
        assert_eq!(table.row_key(0, &values).place, 0xfffe);
        table.placed_by = Some(vec![1]);
        assert_eq!(table.row_key(0, &values).place, 37_733);
        table.placed_by = Some(vec![0, 1]);
        assert_eq!(table.row_key(0, &values).place, 62_305);
    }
}
