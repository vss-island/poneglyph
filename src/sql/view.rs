//! Views: queries with a name, which are read like tables. One is an entry in the list of tables, with the text of its
//! query.
//!
//! A view goes by the places of the columns that it reads and not by their names, as in Postgres. So it remembers what
//! they were called when it was made: renaming a table or a column changes nothing for it, and `*` never stands for a
//! column that was added later. See [`Read::fit`].

use std::sync::{Arc, OnceLock};

use sqlparser::ast;

use super::about::About;
use super::addition::load_row;
use super::catalog::{
    Catalog, Column, DROPPED, Relation, Table, encode_row, from_stored, to_stored,
};
use super::error::{SqlError, code};
use super::name::{Name, PUBLIC};
use super::plan::parse_view;
use super::value::{Type, Value};
use crate::numbers::TableNumber;
use crate::types::Version;

/// Says that a definition is one of a view, see [`Listing`](super::catalog::Listing).
pub(super) const VIEW_VERSION: i64 = 15;

/// What the name of a column begins with that a view knows and that is gone, or that the view may not use. The rest is
/// the name that the view knows.
const GONE: &str = "\0gone ";

/// What a view is, without its name.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NewView {
    /// Only their names and types matter.
    pub columns: Vec<Column>,
    pub reads: Vec<Read>,
    /// Its query, which was planned once.
    pub sql: String,
    pub about: Arc<About>,
}

/// A table or another view that a view reads.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Read {
    /// What the query calls it, see [`Self::written`].
    pub name: String,
    /// What it is called now.
    pub table: Name,
    /// The names that its columns had when the view was made. There can be more columns now.
    pub columns: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct View {
    pub number: TableNumber,
    pub version: Version,
    pub name: Name,
    pub new: NewView,
    parsed: OnceLock<Result<ParsedView, SqlError>>,
}

/// The query of a view.
#[derive(Clone, Debug)]
pub(crate) struct ParsedView {
    pub query: ast::Query,
    /// How many parts are within each other at most.
    pub depth: usize,
    /// How many queries it has.
    pub selects: usize,
}

/// Some columns of a table that no view may use, for finding out whether one does.
#[derive(Clone, Debug)]
pub(crate) struct Forbidden {
    pub table: TableNumber,
    pub columns: Vec<usize>,
}

/// A column of a view. Like Postgres, nobody says that it has no nulls.
pub(super) fn column(name: &str, ty: Type) -> Column {
    Column {
        not_null: false,
        ..Column::new(name, ty)
    }
}

impl NewView {
    /// Fails if a column has a type that no table can have.
    pub fn encode(&self) -> Result<Arc<[u8]>, SqlError> {
        let mut values = vec![Value::Int(VIEW_VERSION), Value::Text(self.sql.clone())];
        values.push(Value::Int(self.columns.len() as i64));
        for column in &self.columns {
            let ty = to_stored(column.ty).ok_or_else(|| {
                let what = format!("a view with a column of type {}", column.ty);
                SqlError::unsupported(what).hint("Convert it, for example with ::text.")
            })?;
            values.extend([Value::Text(column.name.clone()), ty]);
        }
        values.push(Value::Int(self.reads.len() as i64));
        for read in &self.reads {
            values.push(Value::Text(read.name.clone()));
            values.push(Value::Text(read.table.key().into()));
            values.push(Value::Int(read.columns.len() as i64));
            values.extend(read.columns.iter().cloned().map(Value::Text));
        }
        Ok(self.about.encode(encode_row(&values)))
    }

    pub fn decode(definition: &[u8]) -> Option<Self> {
        let (about, definition) = About::decode(definition)?;
        let about = Arc::new(about);
        let mut values = load_row(definition)?.into_iter();
        let mut next = || values.next();
        let text = |value| match value {
            Some(Value::Text(text)) => Some(text),
            _ => None,
        };
        let int = |value| match value {
            Some(Value::Int(n)) => Some(n),
            _ => None,
        };
        if int(next())? != VIEW_VERSION {
            return None;
        }
        let sql = text(next())?;
        let mut columns = Vec::new();
        for _ in 0..int(next())? {
            let name = text(next())?;
            columns.push(column(&name, from_stored(&next()?)?));
        }
        let mut reads = Vec::new();
        for _ in 0..int(next())? {
            let (name, table) = (text(next())?, text(next())?);
            let count = int(next())?;
            let columns = (0..count).map(|_| text(next())).collect::<Option<_>>()?;
            reads.push(Read {
                name,
                table: table.into(),
                columns,
            });
        }
        next().is_none().then_some(Self {
            columns,
            reads,
            sql,
            about,
        })
    }

    pub fn reads(&self, table: &Name) -> bool {
        self.reads.iter().any(|read| read.table == *table)
    }

    /// Where the query names this table or view.
    pub fn read(&self, schema: Option<&str>, name: &str) -> Option<&Read> {
        let find = |name: &str| self.reads.iter().find(|read| read.name == name);
        let found = find(&Read::written(schema, name));
        // Older views don't say that it was there.
        found.or_else(|| find(name).filter(|_| schema == Some(PUBLIC)))
    }

    /// The same after something that it may read has got another name. `None` if it doesn't read that.
    pub fn renamed(&self, old: &Name, new: &Name) -> Option<Self> {
        let mut view = self.clone();
        for read in view.reads.iter_mut().filter(|read| read.table == *old) {
            read.table = new.clone();
        }
        (view != *self).then_some(view)
    }
}

impl View {
    pub fn new(number: TableNumber, version: Version, name: Name, new: NewView) -> Self {
        Self {
            number,
            version,
            name,
            new,
            parsed: OnceLock::new(),
        }
    }

    pub fn parsed(&self) -> Result<&ParsedView, SqlError> {
        let parsed = self.parsed.get_or_init(|| parse_view(&self.new.sql));
        parsed.as_ref().map_err(SqlError::clone)
    }
}

impl Read {
    /// How [`Self::name`] stores what the query says.
    pub fn written(schema: Option<&str>, name: &str) -> String {
        match schema {
            Some(schema) => format!("{schema}\0{name}"),
            None => name.into(),
        }
    }

    /// The table as the view knows it. Other columns can't be seen.
    pub fn fit(&self, relation: Relation, forbidden: Option<&Forbidden>) -> Relation {
        let fit = |columns: &[Column], forbidden: &[usize]| {
            let mut new = columns.to_vec();
            for (index, column) in new.iter_mut().enumerate() {
                let Some(known) = self.columns.get(index) else {
                    column.drop();
                    continue;
                };
                if known != DROPPED && (column.is_dropped() || forbidden.contains(&index)) {
                    column.name = format!("{GONE}{known}");
                } else {
                    column.name.clone_from(known);
                }
            }
            new
        };
        match relation {
            Relation::Table(table) => {
                let forbidden = forbidden.filter(|f| f.table == table.number);
                let forbidden = forbidden.map_or(&[][..], |f| &f.columns);
                let names = table.columns.iter().map(|c| &c.name);
                if forbidden.is_empty() && names.eq(&self.columns) {
                    return Relation::Table(table);
                }
                let columns = fit(&table.columns, forbidden);
                Relation::Table(Arc::new(Table {
                    columns,
                    ..Table::clone(&table)
                }))
            }
            Relation::Query(mut query) => {
                if !query.columns.iter().map(|c| &c.name).eq(&self.columns) {
                    let columns = fit(&query.columns, &[]);
                    Arc::make_mut(&mut query).columns = columns;
                }
                Relation::Query(query)
            }
            other => other,
        }
    }
}

/// The name that a view knows for a column that is gone.
pub(super) fn name_of_gone(column: &str) -> Option<&str> {
    column.strip_prefix(GONE)
}

impl Catalog {
    /// The tables that a view reads, also through other views.
    pub fn tables_of_view(&self, view: &View) -> Vec<&Arc<Table>> {
        let mut tables = Vec::new();
        let mut names: Vec<_> = view.new.reads.iter().map(|read| &read.table).collect();
        let mut index = 0;
        while let Some(name) = names.get(index) {
            index += 1;
            tables.extend(self.table(name));
            let others = self.view(name).into_iter();
            let others = others.flat_map(|view| &view.new.reads);
            let others: Vec<_> = others.map(|read| &read.table).collect();
            for other in others {
                if !names.contains(&other) {
                    names.push(other);
                }
            }
        }
        tables
    }

    /// The views that read something with one of these names, also through others. In the order of their names.
    pub fn views_of(&self, names: &[&Name]) -> Vec<&Arc<View>> {
        let mut found: Vec<&Arc<View>> = Vec::new();
        loop {
            let is_known = |view: &View| found.iter().any(|f| f.number == view.number);
            let reads = |view: &View| {
                let mut others = found.iter().map(|view| &view.name);
                names.iter().any(|name| view.new.reads(name))
                    || others.any(|name| view.new.reads(name))
            };
            let more = self.all_views().filter(|v| !is_known(v) && reads(v));
            let more: Vec<_> = more.collect();
            if more.is_empty() {
                break;
            }
            found.extend(more);
        }
        found.sort_by(|a, b| a.name.cmp(&b.name));
        found
    }
}

pub(super) fn view_needed(what: &str, view: &View) -> SqlError {
    let message = format!("cannot drop {what} because other objects depend on it");
    SqlError::new(code::NEEDED, message)
        .hint(format!("The view {} depends on it.", view.name.full()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_definition_can_be_read_back() {
        let view = NewView {
            about: Arc::default(),
            columns: vec![
                column("a", Type::Int4),
                column("b c", Type::Text.array().unwrap()),
            ],
            reads: vec![Read {
                name: "t".into(),
                table: "u".into(),
                columns: vec!["x".into(), "y".into()],
            }],
            sql: "SELECT 1".into(),
        };
        let bytes = view.encode().unwrap();
        assert_eq!(NewView::decode(&bytes).as_ref(), Some(&view));
        assert_eq!(NewView::decode(&bytes[..bytes.len() - 1]), None);
        let [t, u, v] = ["t", "u", "v"].map(Name::from);
        assert_eq!(view.renamed(&t, &v), None);
        assert!(view.renamed(&u, &v).unwrap().reads(&v));
    }
}
