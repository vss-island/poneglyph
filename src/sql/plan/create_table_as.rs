//! `CREATE TABLE … AS SELECT …`.

use std::sync::Arc;

use sqlparser::ast::{self, DataType, Statement as Sql};
use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Token, TokenWithSpan};

use super::create_table::{OnCommit, check_column_count, check_name, plan_create_table};
use super::parse::parse;
use super::query::{Untyped, plan_query};
use super::schema::with_all_schemas;
use super::with::Tables;
use super::with_changes::has_changes;
use super::{Plan, Relation, Select, plan};
use crate::sql::bind::name_of;
use crate::sql::catalog::{Catalog, Column, Limit, Table, to_stored};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::{Expr, Function};
use crate::sql::value::Type;

/// The type of a column that only has a name. No other type can have such a character.
const NO_TYPE: &str = "\0none";

#[derive(Clone, Debug)]
pub(crate) struct CreateTableAs {
    pub table: Arc<Table>,
    pub if_not_exists: bool,
    /// Only for a temporary table.
    pub on_commit: Option<OnCommit>,
    /// The `INSERT` that fills the table, unless it stays empty. It can only be planned once the table is there.
    fill: Option<Box<Sql>>,
}

impl CreateTableAs {
    /// How to fill the table, which the catalog has now. `None` if it stays empty.
    pub fn plan_to_fill(&self, catalog: &Catalog) -> Result<Option<Plan>, SqlError> {
        let fill = self.fill.as_ref();
        fill.map(|sql| plan(sql, catalog, &mut Vec::new()))
            .transpose()
    }
}

pub(super) fn plan_create_table_as(
    create: &ast::CreateTable,
    query: &ast::Query,
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    if has_changes(query) {
        let what = "CREATE TABLE AS with changes in WITH";
        return Err(SqlError::unsupported(what).hint("Create the table first, and use INSERT."));
    }
    let mut params = Vec::new();
    if !query.locks.is_empty() {
        return Err(SqlError::unsupported("CREATE TABLE AS with FOR UPDATE"));
    }
    let tables = Tables::new(catalog);
    let no_types = Untyped::Gets(&[]);
    let select = plan_query(query, &tables, &mut params, &mut Vec::new(), no_types)?;
    if !params.is_empty() {
        let message = "CREATE TABLE AS can't have parameters such as $1";
        return Err(SqlError::new(code::NO_PARAMETER, message));
    }
    // Everything about the table but its columns.
    let mut plain = create.clone();
    plain.query = None;
    // See [`with_table_queries`].
    plain.transient = false;
    plain.columns.clear();
    let Plan::CreateTable {
        mut table,
        on_commit,
        ..
    } = plan_create_table(&plain, catalog)?
    else {
        unreachable!("it makes a table");
    };
    let has_no_type = |c: &ast::ColumnDef| matches!(&c.data_type, DataType::Custom(name, _) if name.to_string().contains(NO_TYPE));
    let is_name = |c: &ast::ColumnDef| has_no_type(c) && c.options.is_empty();
    if !create.columns.iter().all(is_name) || !create.constraints.is_empty() {
        let message = "CREATE TABLE AS takes the types of its columns from the query";
        return Err(SqlError::new(code::SYNTAX, message));
    }
    if create.columns.len() > select.columns.len() {
        let message = "too many column names were specified";
        return Err(SqlError::new(code::SYNTAX, message));
    }
    check_column_count(select.columns.len())?;
    let mut columns: Vec<Column> = Vec::new();
    for (index, column) in select.columns.iter().enumerate() {
        let given = create.columns.get(index).map(|c| name_of(&c.name));
        let name = given.unwrap_or_else(|| column.name.clone());
        check_name(&name)?;
        if columns.iter().any(|c| c.name == name) {
            let message = format!("column \"{name}\" specified more than once");
            return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
        }
        if to_stored(column.ty).is_none() {
            let what = format!("a column of the type {}", column.ty.name());
            return Err(SqlError::unsupported(what).hint("Convert it to another type."));
        }
        columns.push(Column {
            limit: limit_of(&select, index),
            not_null: false,
            ..Column::new(&name, column.ty)
        });
    }
    let row_id = columns.len();
    columns.push(Column::row_id());
    let new = Arc::make_mut(&mut table);
    new.columns = columns;
    new.key = vec![row_id];
    new.placed_by = Some(vec![row_id]);

    let Ok(Some(Sql::Insert(mut fill))) = parse("INSERT INTO t SELECT 1").map(|mut s| s.pop())
    else {
        unreachable!("it is an INSERT");
    };
    fill.table = ast::TableObject::TableName(table.name.written());
    fill.source = Some(Box::new(with_all_schemas(query.clone(), catalog)));
    Ok(Plan::CreateTableAs(Arc::new(CreateTableAs {
        table,
        if_not_exists: create.if_not_exists,
        on_commit,
        fill: (!create.transient).then(|| Box::new(Sql::Insert(fill))),
    })))
}

/// Writes what the parser doesn't know of `CREATE TABLE … AS` as something that it does: names of columns get
/// [`NO_TYPE`], and a table that begins `WITH NO DATA` is a `TRANSIENT` one, which Postgres doesn't have.
pub(super) fn with_table_queries(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let is = |token: &Token, word: Keyword| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.keyword == word);
    if !tokens.iter().any(|t| is(&t.token, Keyword::TABLE)) {
        return tokens;
    }
    let mut result = Vec::with_capacity(tokens.len());
    for statement in tokens.split_inclusive(|t| t.token == Token::SemiColon) {
        let start = result.len();
        result.extend_from_slice(statement);
        let words = statement.iter().enumerate();
        let words =
            words.filter(|(_, t)| !matches!(t.token, Token::Whitespace(_) | Token::SemiColon));
        let words: Vec<_> = words.map(|(place, t)| (place, &t.token)).collect();
        let is_at = |i: usize, word| words.get(i).is_some_and(|(_, token)| is(token, word));
        if !is_at(0, Keyword::CREATE) {
            continue;
        }
        let is_any = |i: usize, all: [Keyword; 2]| all.into_iter().any(|word| is_at(i, word));
        let after_create = 1 + usize::from(is_any(1, [Keyword::GLOBAL, Keyword::LOCAL]));
        if is_at(after_create, Keyword::TRANSIENT) {
            // So that it is a mistake, as in Postgres.
            if let Token::Word(word) = &mut result[start + words[after_create].0].token {
                word.quote_style = Some('"');
                word.keyword = Keyword::NoKeyword;
            }
            continue;
        }
        let table =
            after_create + usize::from(is_any(after_create, [Keyword::TEMP, Keyword::TEMPORARY]));
        if !is_at(table, Keyword::TABLE) {
            continue;
        }
        let mut name = table + if is_at(table + 1, Keyword::IF) { 4 } else { 1 };
        while words
            .get(name + 1)
            .is_some_and(|(_, token)| **token == Token::Period)
        {
            name += 2;
        }
        // The places in the statement after which something comes, from the first to the last.
        let mut new = Vec::new();
        let mut next = name + 1;
        if words
            .get(next)
            .is_some_and(|(_, token)| **token == Token::LParen)
        {
            let list = words[next + 1..].iter();
            let list = list.take_while(|(_, token)| matches!(token, Token::Word(_) | Token::Comma));
            let list: Vec<_> = list.collect();
            next += list.len() + 2;
            let is_name = |(i, (_, token)): (usize, &&(usize, &Token))| {
                (i % 2 == 0) == matches!(token, Token::Word(_))
            };
            if !list.iter().enumerate().all(is_name) {
                continue;
            }
            let names = list.iter().step_by(2);
            new.extend(names.map(|(place, _)| (*place, Token::make_word(NO_TYPE, Some('"')))));
        }
        if is_at(next, Keyword::ON) && is_at(next + 1, Keyword::COMMIT) {
            next += if is_at(next + 2, Keyword::DROP) { 3 } else { 4 };
        }
        if !is_at(next, Keyword::AS) {
            continue;
        }
        let count = words.len();
        let mut end = None;
        if count > next + 2 && is_at(count - 1, Keyword::DATA) {
            let is_empty = is_at(count - 2, Keyword::NO);
            let with = count - if is_empty { 3 } else { 2 };
            if is_at(with, Keyword::WITH) {
                end = Some(words[with].0..words[count - 1].0 + 1);
                if is_empty {
                    new.insert(
                        0,
                        (words[after_create - 1].0, Token::make_keyword("TRANSIENT")),
                    );
                }
            }
        }
        // One pass, because there can be very many names.
        result.truncate(start);
        let mut new = new.into_iter().peekable();
        for (place, old) in statement.iter().enumerate() {
            if !end.as_ref().is_some_and(|end| end.contains(&place)) {
                result.push(old.clone());
            }
            while let Some((_, token)) = new.next_if(|(after, _)| *after == place) {
                result.push(TokenWithSpan::new(token, old.span));
            }
        }
    }
    result
}

/// The limit of a column of the query. It has one if it shows a column of a table as it is, or converts to a type with one.
pub(super) fn limit_of(select: &Select, index: usize) -> Limit {
    let column = &select.columns[index];
    if column.ty == Type::Text && !column.is_varchar {
        // Also if it is a `varchar` that was made a `text`, which leaves the expression as it is.
        return Limit::None;
    }
    limit_shown(select, index)
}

/// The same, but a `varchar` that was made a `text` still has its limit.
fn limit_shown(select: &Select, index: usize) -> Limit {
    if let Type::Char(length @ 1..) = select.columns[index].ty {
        return Limit::Char(length);
    }
    let mut shown = &select.output[index];
    if let (Some(grouping), Expr::Column(position)) = (&select.grouping, shown) {
        // After the keys come the aggregates.
        let Some(key) = grouping.keys.get(*position) else {
            return Limit::None;
        };
        shown = key;
    }
    if let Expr::Call(Function::Fit(limit), _) = shown {
        return *limit;
    }
    let Expr::Column(mut position) = *shown else {
        return Limit::None;
    };
    for table in &select.tables {
        if let Some(column) = table.columns().get(position) {
            return match table {
                Relation::Windowed(windowed) => {
                    if let Some((select, index)) = windowed.shown_by_query(position) {
                        return limit_shown(select, index);
                    }
                    let results = windowed.calls.len() + windowed.sets.len();
                    let of_row = position.checked_sub(results);
                    of_row.map_or(Limit::None, |index| limit_shown(&windowed.rows, index))
                }
                _ => column.limit,
            };
        }
        position -= table.columns().len();
    }
    Limit::None
}
