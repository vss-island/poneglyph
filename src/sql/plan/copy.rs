//! `COPY` between a table and the client.

use std::sync::Arc;

use sqlparser::ast::{
    self, CopyLegacyCsvOption, CopyLegacyOption, CopyOption, CopySource, CopyTarget, Ident,
    Statement as Sql,
};

use super::{Insert, Plan, parse, plan};
use crate::sql::bind::{name_of, split_name};
use crate::sql::catalog::Catalog;
use crate::sql::copy::{CopyFormat, CsvFormat, TextFormat};
use crate::sql::error::{SqlError, code};
use crate::sql::system::quoted;
use crate::sql::value::Type;

#[derive(Debug)]
pub(crate) struct CopyTo {
    /// It has rows.
    pub rows: Plan,
    pub format: Arc<CopyFormat>,
}

#[derive(Debug)]
pub(crate) struct CopyFrom {
    /// Inserts one row, whose values are the parameters.
    pub insert: Arc<Insert>,
    /// The columns that the data has.
    pub columns: Vec<(String, Type)>,
    pub format: Arc<CopyFormat>,
}

pub(super) fn plan_copy(
    sql: &Sql,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    let Sql::Copy {
        source,
        to,
        target,
        options,
        legacy_options,
        payload: None,
    } = sql
    else {
        return Err(SqlError::unsupported("this COPY"));
    };
    let options = Options::read(options, legacy_options)?;
    match target {
        CopyTarget::Stdin | CopyTarget::Stdout if *to == (*target == CopyTarget::Stdout) => {}
        // Postgres doesn't look at which of the two it is.
        CopyTarget::Stdin | CopyTarget::Stdout => {}
        CopyTarget::File { .. } | CopyTarget::Program { .. } => {
            let message = "COPY with a file or a program on the server";
            return Err(SqlError::unsupported(message).hint(
                "Use STDIN or STDOUT. \\copy in psql reads and writes files of the client.",
            ));
        }
    }
    let before = params.len();
    if *to {
        let query = match source {
            CopySource::Table {
                table_name,
                columns,
            } => {
                let table = Named::find(table_name, columns, catalog, "from")?;
                let columns = table.columns.join(", ");
                format!("SELECT {columns} FROM {table_name}")
            }
            CopySource::Query(query) => {
                let rows = plan(&query_statement(query), catalog, params)?;
                return copy_to(rows, &options, params.len() - before);
            }
        };
        let rows = plan(&one(&query)?, catalog, params)?;
        return copy_to(rows, &options, 0);
    }
    let CopySource::Table {
        table_name,
        columns,
    } = source
    else {
        return Err(SqlError::unsupported("this COPY"));
    };
    let table = Named::find(table_name, columns, catalog, "to")?;
    let values = (1..=table.columns.len()).map(|n| format!("${n}"));
    let values = values.collect::<Vec<_>>().join(", ");
    let columns = table.columns.join(", ");
    let insert = match table.columns.is_empty() {
        true => format!("INSERT INTO {table_name} DEFAULT VALUES"),
        // Like in Postgres, numbers for a column that is GENERATED ALWAYS are fine here.
        false => format!(
            "INSERT INTO {table_name} ({columns}) OVERRIDING SYSTEM VALUE VALUES ({values})"
        ),
    };
    let mut types = Vec::new();
    let Plan::Insert(insert) = plan(&one(&insert)?, catalog, &mut types)? else {
        return Err(SqlError::unsupported("this COPY"));
    };
    let types = types.into_iter().map(|ty| ty.unwrap_or(Type::Text));
    let format = options.format(&table.names, false)?;
    Ok(Plan::CopyFrom(Arc::new(CopyFrom {
        insert,
        columns: table.names.into_iter().zip(types).collect(),
        format: Arc::new(format),
    })))
}

fn copy_to(rows: Plan, options: &Options, params: usize) -> Result<Plan, SqlError> {
    if params > 0 {
        let message = "there is no parameter $1";
        return Err(SqlError::new(code::NO_PARAMETER, message));
    }
    let Some(columns) = rows.columns() else {
        let message = "COPY query must have a RETURNING clause";
        return Err(SqlError::new(code::UNSUPPORTED, message));
    };
    let names: Vec<_> = columns.into_iter().map(|c| c.name).collect();
    let format = options.format(&names, true)?;
    Ok(Plan::CopyTo(Arc::new(CopyTo {
        rows,
        format: Arc::new(format),
    })))
}

fn query_statement(query: &ast::Query) -> Sql {
    Sql::Query(Box::new(query.clone()))
}

fn one(sql: &str) -> Result<Sql, SqlError> {
    let statement = parse(sql)?.pop();
    statement.ok_or_else(|| SqlError::unsupported("this COPY"))
}

/// The table of a `COPY` and its columns, as text for SQL and as they are.
struct Named {
    columns: Vec<String>,
    names: Vec<String>,
}

impl Named {
    fn find(
        name: &ast::ObjectName,
        columns: &[Ident],
        catalog: &Catalog,
        direction: &str,
    ) -> Result<Self, SqlError> {
        let (schema, table_name) = split_name(name)?;
        let resolved = catalog.resolve(schema.as_deref(), &table_name);
        if catalog.view(&resolved).is_some() {
            let message = format!("cannot copy {direction} view \"{table_name}\"");
            let error = SqlError::new(code::WRONG_OBJECT, message);
            return Err(match direction {
                "from" => error.hint("Try the COPY (SELECT ...) TO variant."),
                _ => error,
            });
        }
        let table = catalog.find(schema.as_deref(), &table_name)?;
        let known = table.columns().iter().filter(|c| !c.is_dropped());
        let of_table = table.columns().iter();
        let generated: Vec<_> = of_table.filter(|c| c.generated().is_some()).collect();
        let mut known: Vec<_> = known.map(|c| c.name.to_string()).collect();
        let mut names = Vec::new();
        for column in columns {
            let name = name_of(column);
            if !known.contains(&name) {
                let message =
                    format!("column \"{name}\" of relation \"{table_name}\" does not exist");
                return Err(SqlError::new(code::NO_COLUMN, message));
            }
            if generated.iter().any(|column| column.name == name) {
                let message = format!("column \"{name}\" is a generated column");
                return Err(SqlError::new(code::BAD_REFERENCE, message)
                    .hint("Generated columns cannot be used in COPY."));
            }
            if names.contains(&name) {
                let message = format!("column \"{name}\" specified more than once");
                return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
            }
            names.push(name);
        }
        if columns.is_empty() {
            known.retain(|name| !generated.iter().any(|column| column.name == *name));
            names = known;
        }
        Ok(Self {
            columns: names.iter().map(|name| quoted(name)).collect(),
            names,
        })
    }
}

/// The options that the statement has.
#[derive(Default)]
struct Options {
    kind: Option<Kind>,
    delimiter: Option<char>,
    null: Option<String>,
    header: Option<bool>,
    quote: Option<char>,
    escape: Option<char>,
    force_quote: Option<Vec<Ident>>,
    force_not_null: Option<Vec<Ident>>,
    force_null: Option<Vec<Ident>>,
    encoding: Option<String>,
    freeze: Option<bool>,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Text,
    Csv,
    Binary,
}

fn set<T: Clone>(option: &mut Option<T>, value: &T) -> Result<(), SqlError> {
    match option.replace(value.clone()) {
        Some(_) => Err(SqlError::new(
            code::SYNTAX,
            "conflicting or redundant options",
        )),
        None => Ok(()),
    }
}

fn parameter(message: impl Into<String>) -> SqlError {
    SqlError::new(code::INVALID_PARAMETER, message)
}

impl Options {
    fn read(options: &[CopyOption], legacy: &[CopyLegacyOption]) -> Result<Self, SqlError> {
        let mut all = Self::default();
        for option in options {
            match option {
                CopyOption::Format(name) => {
                    let kind = match name_of(name).as_str() {
                        "text" => Kind::Text,
                        "csv" => Kind::Csv,
                        "binary" => Kind::Binary,
                        name => {
                            let message = format!("COPY format \"{name}\" not recognized");
                            return Err(parameter(message));
                        }
                    };
                    set(&mut all.kind, &kind)?;
                }
                CopyOption::Freeze(freeze) => set(&mut all.freeze, freeze)?,
                CopyOption::Delimiter(byte) => set(&mut all.delimiter, byte)?,
                CopyOption::Null(text) => set(&mut all.null, text)?,
                CopyOption::Header(header) => set(&mut all.header, header)?,
                CopyOption::Quote(byte) => set(&mut all.quote, byte)?,
                CopyOption::Escape(byte) => set(&mut all.escape, byte)?,
                CopyOption::ForceQuote(columns) => set(&mut all.force_quote, columns)?,
                CopyOption::ForceNotNull(columns) => set(&mut all.force_not_null, columns)?,
                CopyOption::ForceNull(columns) => set(&mut all.force_null, columns)?,
                CopyOption::Encoding(name) => set(&mut all.encoding, name)?,
            }
        }
        for option in legacy {
            match option {
                CopyLegacyOption::Binary => set(&mut all.kind, &Kind::Binary)?,
                CopyLegacyOption::Csv(options) => {
                    set(&mut all.kind, &Kind::Csv)?;
                    for option in options {
                        match option {
                            CopyLegacyCsvOption::Header => set(&mut all.header, &true)?,
                            CopyLegacyCsvOption::Quote(byte) => set(&mut all.quote, byte)?,
                            CopyLegacyCsvOption::Escape(byte) => set(&mut all.escape, byte)?,
                            CopyLegacyCsvOption::ForceQuote(columns) => {
                                set(&mut all.force_quote, columns)?;
                            }
                            CopyLegacyCsvOption::ForceNotNull(columns) => {
                                set(&mut all.force_not_null, columns)?;
                            }
                        }
                    }
                }
                CopyLegacyOption::Header => set(&mut all.header, &true)?,
                CopyLegacyOption::Delimiter(byte) => set(&mut all.delimiter, byte)?,
                CopyLegacyOption::Null(text) => set(&mut all.null, text)?,
                // Those of another database.
                option => return Err(SqlError::unsupported(format!("COPY with {option}"))),
            }
        }
        Ok(all)
    }

    /// `names` are those of the columns. The checks are in the order of Postgres.
    fn format(&self, names: &[String], is_to: bool) -> Result<CopyFormat, SqlError> {
        let unsupported = |message: &str| Err(SqlError::new(code::UNSUPPORTED, message));
        let kind = self.kind.unwrap_or(Kind::Text);
        if kind == Kind::Binary {
            let syntax = |what| {
                let message = format!("cannot specify {what} in BINARY mode");
                Err(SqlError::new(code::SYNTAX, message))
            };
            if self.delimiter.is_some() {
                return syntax("DELIMITER");
            }
            if self.null.is_some() {
                return syntax("NULL");
            }
        }
        if let Some(encoding) = &self.encoding
            && !["utf8", "utf-8", "unicode"].contains(&encoding.to_lowercase().as_str())
        {
            let message = format!("the encoding \"{encoding}\"");
            return Err(SqlError::unsupported(message).hint("Only UTF8 is available."));
        }
        let is_csv = kind == Kind::Csv;
        let delimiter = self.delimiter.unwrap_or(if is_csv { ',' } else { '\t' });
        let null = match &self.null {
            Some(null) => null.clone(),
            None if is_csv => String::new(),
            None => "\\N".into(),
        };
        let quote = self.quote.unwrap_or('"');
        let escape = self.escape.unwrap_or(quote);
        if ['\r', '\n'].contains(&delimiter) {
            return Err(parameter(
                "COPY delimiter cannot be newline or carriage return",
            ));
        }
        if null.contains(['\r', '\n']) {
            return Err(parameter(
                "COPY null representation cannot use newline or carriage return",
            ));
        }
        let is_letter = |c| matches!(c, '\\' | '.' | 'a'..='z' | '0'..='9');
        if !is_csv && is_letter(delimiter) {
            let message = format!("COPY delimiter cannot be \"{delimiter}\"");
            return Err(parameter(message));
        }
        let header = self.header == Some(true);
        if kind == Kind::Binary && header {
            return unsupported("cannot specify HEADER in BINARY mode");
        }
        if !is_csv && self.quote.is_some() {
            return unsupported("COPY quote available only in CSV mode");
        }
        if is_csv && delimiter == quote {
            return Err(parameter("COPY delimiter and quote must be different"));
        }
        if !is_csv && self.escape.is_some() {
            return unsupported("COPY escape available only in CSV mode");
        }
        for (list, name, is_for_to) in [
            (&self.force_quote, "force quote", true),
            (&self.force_not_null, "force not null", false),
            (&self.force_null, "force null", false),
        ] {
            if list.is_none() {
                continue;
            }
            if !is_csv {
                return unsupported(&format!("COPY {name} available only in CSV mode"));
            }
            if is_to != is_for_to {
                let direction = if is_for_to { "TO" } else { "FROM" };
                return unsupported(&format!(
                    "COPY {name} only available using COPY {direction}"
                ));
            }
        }
        if null.contains(delimiter) {
            return unsupported("COPY delimiter must not appear in the NULL specification");
        }
        if is_csv && null.contains(quote) {
            return unsupported("CSV quote character must not appear in the NULL specification");
        }
        let format = TextFormat {
            delimiter: byte(delimiter)?,
            null,
            header,
            csv: match is_csv {
                true => Some(CsvFormat {
                    quote: byte(quote)?,
                    escape: byte(escape)?,
                    force_quote: columns(self.force_quote.as_deref(), names)?,
                    force_not_null: columns(self.force_not_null.as_deref(), names)?,
                    force_null: columns(self.force_null.as_deref(), names)?,
                }),
                false => None,
            },
        };
        Ok(match kind {
            Kind::Binary => CopyFormat::Binary,
            Kind::Text | Kind::Csv => CopyFormat::Text(format),
        })
    }
}

/// The parser only passes characters with a single byte.
fn byte(c: char) -> Result<u8, SqlError> {
    u8::try_from(c)
        .ok()
        .filter(u8::is_ascii)
        .ok_or_else(|| SqlError::unsupported("a character of several bytes in the options of COPY"))
}

/// Which columns are in a list of an option. A column of the name `*` stands for all.
fn columns(list: Option<&[Ident]>, names: &[String]) -> Result<Vec<bool>, SqlError> {
    let mut chosen = vec![false; names.len()];
    for name in list.unwrap_or_default() {
        let name = name_of(name);
        if name == "*" {
            chosen.fill(true);
            continue;
        }
        let Some(index) = names.iter().position(|known| *known == name) else {
            let message = format!("column \"{name}\" does not exist");
            return Err(SqlError::new(code::NO_COLUMN, message));
        };
        chosen[index] = true;
    }
    Ok(chosen)
}
