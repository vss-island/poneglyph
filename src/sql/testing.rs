//! What the unit tests of SQL share: tables that exist only in a catalog, without any shard.

use super::catalog::{Catalog, Listing, Table};
use super::error::SqlError;
use super::plan::{self, Insert, Plan, Select};
use super::value::{Type, Value};
use crate::numbers::{TableNumber, Time};

/// A catalog with the tables and indexes of these `CREATE` statements, numbered from 0.
pub(super) fn catalog(definitions: &[&str]) -> Catalog {
    let mut tables = Vec::<Table>::new();
    let mut listings = Vec::new();
    let mut sequences = Vec::new();
    for (sql, number) in definitions.iter().zip((0..).map(TableNumber::new)) {
        match plan(sql, &no_tables()) {
            Ok(Plan::CreateTable {
                table,
                sequences: new,
                ..
            }) => {
                let table = Table {
                    number,
                    ..Table::clone(&table)
                };
                let named = new.into_iter().map(|s| (s.name(&table, |_| false), s));
                sequences.extend(named);
                tables.push(table.clone());
                listings.push(Listing::Table(table));
            }
            Ok(Plan::CreateIndex(index)) => {
                let table = tables
                    .iter()
                    .find(|t| t.name.plain() == index.table.plain())
                    .unwrap();
                let (name, index) = index.resolve(table, |_| false).unwrap();
                listings.push(Listing::Index((number, 0), name, index));
            }
            other => panic!("{sql} makes nothing: {other:?}"),
        }
    }
    // They come last, so that the others have the numbers of their statements.
    for (name, sequence) in sequences {
        let number = TableNumber::new(listings.len() as u32);
        listings.push(Listing::Sequence((number, 0), name, sequence));
    }
    let changes = listings.len() as u64;
    Catalog::of(listings, changes, Time::ZERO).unwrap()
}

pub(super) fn no_tables() -> Catalog {
    Catalog::of([], 0, Time::ZERO).unwrap()
}

/// The tables that most tests use.
pub(super) fn shop() -> Catalog {
    catalog(&[
        "CREATE TABLE items (id int PRIMARY KEY, name text, price numeric, stock bigint NOT NULL)",
        "CREATE TABLE sales (shop int, day int, id int, item int, count smallint, \
         PRIMARY KEY (shop, day, id))",
        "CREATE TABLE people (id uuid PRIMARY KEY DEFAULT uuidv7(), name varchar(5) NOT NULL, \
         born timestamptz DEFAULT now(), is_member bool DEFAULT false)",
    ])
}

pub(super) fn plan(sql: &str, catalog: &Catalog) -> Result<Plan, SqlError> {
    plan_with(sql, catalog, &mut Vec::new())
}

/// `params` gets the types of the parameters.
pub(super) fn plan_with(
    sql: &str,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    let statements = plan::parse(sql)?;
    assert_eq!(statements.len(), 1, "{sql}");
    plan::plan(&statements[0], catalog, params)
}

pub(super) fn select(sql: &str, catalog: &Catalog) -> Select {
    match plan(sql, catalog) {
        Ok(Plan::Select(select)) => Select::clone(&select),
        other => panic!("{sql}: {other:?}"),
    }
}

pub(super) fn insert(sql: &str, catalog: &Catalog) -> Insert {
    match plan(sql, catalog) {
        Ok(Plan::Insert(insert)) => Insert::clone(&insert),
        other => panic!("{sql}: {other:?}"),
    }
}

/// The code and message of a statement that can't be planned.
pub(super) fn refusal(sql: &str, catalog: &Catalog) -> (String, String) {
    match plan(sql, catalog) {
        Err(e) => (e.code.into(), e.message),
        Ok(plan) => panic!("{sql} is accepted: {plan:?}"),
    }
}

pub(super) fn text(text: &str) -> Value {
    Value::Text(text.into())
}

/// A row as text, with a space between the values.
pub(super) fn line(row: &[Value]) -> String {
    let values = row.iter().map(|value| match value {
        Value::Null => "NULL".into(),
        value => value.to_string(),
    });
    values.collect::<Vec<_>>().join(" ")
}
