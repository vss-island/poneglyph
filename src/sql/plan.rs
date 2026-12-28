//! Turns the text of a statement into a plan, with every name and type resolved.
//!
//! The parser accepts far more SQL than Poneglyph runs, and a clause that was silently ignored would
//! give wrong results. So each statement is rebuilt from only the parts that are understood, and
//! compared with the original.

use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlparser::ast::{
    self, ColumnOption, Expr as Ast, Ident, SelectItem, SetExpr, Statement as Sql, TableConstraint,
    TableFactor, TransactionAccessMode, TransactionIsolationLevel, TransactionMode,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use super::bind::{
    Aggregate, Binder, Found, Grouping, Item, Merged, NamedTable, Scope, aggregate_kind,
    column_type, name_of, split_name,
};
use super::catalog::{Catalog, Column, Default, Table, TableId};
use super::error::{SqlError, code};
use super::expr::{CompareOp, Expr, Function};
use super::value::{Type, Value};
use crate::shard::MAX_TRANSACTION;

#[derive(Clone, Debug)]
pub(crate) enum Plan {
    Select(Arc<Select>),
    Insert(Arc<Insert>),
    Change(Arc<Change>),
    CreateTable {
        table: Arc<Table>,
        if_not_exists: bool,
    },
    Begin {
        read_only: bool,
    },
    Commit,
    Rollback,
    /// Commands such as `SET` that are accepted and change nothing. Holds the command's name.
    Accepted(&'static str),
    SetTransaction {
        read_only: Option<bool>,
    },
    Show {
        name: String,
        value: String,
    },
    /// Makes a backup in this folder of the server.
    Backup(PathBuf),
}

/// The text without the spaces and comments at the beginning. This runs for every statement, so it
/// doesn't split all of it into tokens.
fn after_comments(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    loop {
        if let Some(comment) = rest.strip_prefix("--") {
            rest = comment.split_once('\n').map_or("", |(_, next)| next);
        } else if rest.starts_with("/*") {
            // They can be nested.
            let mut depth = 0;
            loop {
                if let Some(inner) = rest.strip_prefix("/*") {
                    (depth, rest) = (depth + 1, inner);
                } else if let Some(outer) = rest.strip_prefix("*/") {
                    (depth, rest) = (depth - 1, outer);
                } else {
                    let mut chars = rest.chars();
                    if chars.next().is_none() {
                        return rest;
                    }
                    rest = chars.as_str();
                }
                if depth == 0 {
                    break;
                }
            }
        } else {
            return rest;
        }
        rest = rest.trim_start();
    }
}

/// Reads `BACKUP TO '<folder>'`, which only Poneglyph has. `None` if the text is anything else.
pub(crate) fn backup(sql: &str) -> Option<Result<Plan, SqlError>> {
    let is_backup = after_comments(sql).get(..6)?.eq_ignore_ascii_case("backup");
    if !is_backup {
        return None;
    }
    // If the parser of all other statements can't read it, that has the better message.
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize().ok()?;
    let mut tokens: Vec<_> = tokens
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    while tokens.last() == Some(&Token::SemiColon) {
        tokens.pop();
    }
    let is_word = |token: &Token, word: &str| matches!(token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word));
    Some(match &tokens[..] {
        [first, to, Token::SingleQuotedString(folder)]
            if is_word(first, "backup") && is_word(to, "to") =>
        {
            match PathBuf::from(folder) {
                folder if folder.is_absolute() => Ok(Plan::Backup(folder)),
                _ => Err(SqlError::new(
                    code::INVALID_PARAMETER,
                    "the folder for a backup must be an absolute path, such as '/backups/ledger'",
                )),
            }
        }
        _ => Err(SqlError::new(
            code::SYNTAX,
            "a backup is made with BACKUP TO '/a/folder', without other statements",
        )),
    })
}

/// A column of a result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputColumn {
    pub name: String,
    pub ty: Type,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Select {
    /// The tables in FROM. Their columns are numbered one after another.
    pub tables: Vec<Source>,
    /// How the tables are joined, if there are several.
    pub joined: Option<Joined>,
    pub filter: Option<Expr>,
    /// With a grouping, the expressions below see its rows instead of the table's.
    pub grouping: Option<GroupPlan>,
    pub having: Option<Expr>,
    pub output: Vec<Expr>,
    pub columns: Vec<OutputColumn>,
    pub order: Vec<Order>,
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
}

/// A table in FROM.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Source {
    pub table: Arc<Table>,
    /// The time in `accounts_at(…)`.
    pub at: Option<Expr>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Joined {
    /// The index of a table.
    Table(usize),
    Join {
        kind: JoinKind,
        left: Box<Joined>,
        right: Box<Joined>,
        on: Option<Expr>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GroupPlan {
    pub keys: Vec<Expr>,
    pub aggregates: Vec<Aggregate>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Order {
    pub by: SortKey,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum SortKey {
    /// A column of the result. It isn't computed again, because `uuidv7()` would differ.
    Output(usize),
    Expr(Expr),
}

#[derive(Clone, Debug)]
pub(crate) struct Insert {
    pub table: Arc<Table>,
    /// One expression for each column of the table, or `None` for a generated column.
    pub rows: Vec<Vec<Option<Expr>>>,
    /// `ON CONFLICT DO NOTHING`
    pub skip_existing: bool,
    pub returning: Option<Returning>,
}

/// More rows than a transaction has room for if it changes or deletes them. Each one takes at least 13
/// bytes and its key, see `Write::encoded_len`.
pub(crate) const MAX_CHANGED: usize = MAX_TRANSACTION / 14;

/// An UPDATE or DELETE.
#[derive(Clone, Debug)]
pub(crate) struct Change {
    pub table: Arc<Table>,
    /// Finds the rows. Its output has all columns, the posting time, and the new values of the
    /// columns in `set`.
    pub rows: Select,
    /// The columns that UPDATE sets, or `None` for DELETE.
    pub set: Option<Vec<usize>>,
    pub returning: Option<Returning>,
}

impl Change {
    pub fn command(&self) -> &'static str {
        match self.set {
            Some(_) => "UPDATE",
            None => "DELETE",
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Returning {
    pub output: Vec<Expr>,
    pub columns: Vec<OutputColumn>,
}

/// Parses SQL text into statements.
pub(crate) fn parse(sql: &str) -> Result<Vec<Sql>, SqlError> {
    let syntax = |message: String| SqlError::new(code::SYNTAX, message);
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| syntax(e.to_string()))?;
    check_depth(tokens.iter().map(|t| &t.token))?;
    Parser::new(&dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map_err(|e| syntax(e.to_string().replacen("sql parser error: ", "", 1)))
}

/// Refuses expressions such as `1+1+1+…` with thousands of terms.
///
/// The parser nests each term in the next. Handling one takes stack space for every level, and
/// running out would end the whole process. It limits parentheses itself, but not this.
fn check_depth<'a>(tokens: impl Iterator<Item = &'a Token>) -> Result<(), SqlError> {
    const MAX_DEPTH: usize = 2_000;
    // One level of these takes far more stack space, and none of them can run yet anyway.
    // `SELECT 1, 1 UNION SELECT 1, 1 UNION …` nests too, and commas don't end that.
    const MAX_SELECTS: usize = 100;

    /// How deep a list in parentheses can be nested. One token adds at most one level.
    #[derive(Default)]
    struct List {
        /// Of the item that is being read, including what is in parentheses in it.
        item: usize,
        /// Of the deepest item before it.
        deepest: usize,
    }
    let mut open = vec![List::default()];
    let mut depth = 0; // The sum of the items that are being read.
    let mut selects = 0;
    for token in tokens {
        let mut levels = 1;
        match token {
            Token::Whitespace(_) => continue,
            Token::LParen | Token::LBracket => open.push(List::default()),
            Token::RParen | Token::RBracket if open.len() > 1 => {
                // In `(1+1)+1`, what was in the parentheses is nested in what follows.
                let list = open.pop().expect("just checked");
                depth -= list.item;
                levels += list.item.max(list.deepest);
            }
            Token::Comma => {
                let list = open.last_mut().expect("never empty");
                depth -= list.item;
                list.deepest = list.deepest.max(std::mem::take(&mut list.item));
            }
            Token::SemiColon => {
                open = vec![List::default()];
                (depth, selects) = (0, 0);
            }
            Token::Word(word) if word.keyword == Keyword::SELECT => selects += 1,
            _ => {}
        }
        open.last_mut().expect("never empty").item += levels;
        depth += levels;
        if depth > MAX_DEPTH || selects > MAX_SELECTS {
            let message = format!("an expression has more than {MAX_DEPTH} parts");
            return Err(SqlError::new(code::TOO_COMPLEX, message)
                .hint("Use IN with a list instead of many conditions with OR."));
        }
    }
    Ok(())
}

/// Resolves one statement. `params` starts with the types that the client gave, and gets the rest.
pub(crate) fn plan(
    sql: &Sql,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Plan, SqlError> {
    // Accounts and transfers will never support this.
    let check_ledger = |command: &str| {
        let ledger = ast::visit_relations(sql, |name| match split_name(name) {
            Ok((_, name)) if name == "accounts" || name == "transfers" => ControlFlow::Break(name),
            _ => ControlFlow::Continue(()),
        });
        match ledger {
            ControlFlow::Break(table) => {
                let message = format!("{command} is not possible on \"{table}\"");
                Err(SqlError::new(code::UNSUPPORTED, message).hint(
                    "The ledger only ever grows. Correct a mistake with a new transfer in the \
                     other direction.",
                ))
            }
            ControlFlow::Continue(()) => Ok(()),
        }
    };
    // Commands of psql such as \d ask for tables of Postgres itself, in complicated queries. Tell
    // the user about the tables instead of the first clause that isn't supported.
    let system_table = ast::visit_relations(sql, |name| match split_name(name) {
        Ok((schema, name))
            if schema.as_deref() == Some("pg_catalog") || name.starts_with("pg_") =>
        {
            match catalog.find(schema.as_deref(), &name) {
                Ok(_) => ControlFlow::Continue(()),
                Err(e) => ControlFlow::Break(e),
            }
        }
        _ => ControlFlow::Continue(()),
    });
    if let ControlFlow::Break(e) = system_table {
        return Err(e);
    }
    match sql {
        Sql::Query(query) => Ok(Plan::Select(Arc::new(plan_query(query, catalog, params)?))),
        Sql::Insert(insert) => Ok(Plan::Insert(Arc::new(plan_insert(
            insert, catalog, params,
        )?))),
        Sql::CreateTable(create) => plan_create_table(create),
        Sql::Update(update) => {
            check_ledger("UPDATE")?;
            Ok(Plan::Change(Arc::new(plan_update(
                update, catalog, params,
            )?)))
        }
        Sql::Delete(delete) => {
            check_ledger("DELETE")?;
            Ok(Plan::Change(Arc::new(plan_delete(
                delete, catalog, params,
            )?)))
        }
        Sql::Truncate { .. } => {
            check_ledger("TRUNCATE")?;
            Err(SqlError::unsupported("TRUNCATE").hint("Use DELETE."))
        }
        Sql::Drop { .. } => Err(SqlError::unsupported("DROP")),
        Sql::StartTransaction {
            modes,
            modifier: None,
            statements,
            exception: None,
            has_end_keyword: false,
            ..
        } if statements.is_empty() => Ok(Plan::Begin {
            read_only: transaction_modes(modes)?.unwrap_or(false),
        }),
        Sql::Commit {
            chain: false,
            modifier: None,
            ..
        } => Ok(Plan::Commit),
        Sql::Rollback {
            chain: false,
            savepoint: None,
        } => Ok(Plan::Rollback),
        Sql::Savepoint { .. }
        | Sql::ReleaseSavepoint { .. }
        | Sql::Rollback {
            savepoint: Some(_), ..
        } => Err(SqlError::unsupported("SAVEPOINT")),
        Sql::Set(set) => plan_set(set),
        // Settings never change. Prepared statements stay, which does no harm, because preparing
        // one with the same name replaces it.
        Sql::Reset(_) => Ok(Plan::Accepted("RESET")),
        Sql::Discard { .. } => Ok(Plan::Accepted("DISCARD ALL")),
        Sql::Deallocate { .. } => Ok(Plan::Accepted("DEALLOCATE")),
        Sql::ShowVariable { variable } => {
            let name: Vec<_> = variable.iter().map(name_of).collect();
            let name = match name.join("_").as_str() {
                "time_zone" => "timezone".into(),
                name => name.to_string(),
            };
            match setting(&name) {
                Some(value) => Ok(Plan::Show {
                    name,
                    value: value.into(),
                }),
                None => Err(no_setting(&name)),
            }
        }
        _ => {
            let text = sql.to_string();
            let words = text.split_whitespace().take(2).collect::<Vec<_>>();
            Err(SqlError::unsupported(words.join(" ")))
        }
    }
}

/// Settings with their only value, except for those that just describe the client.
const SETTINGS: [(&str, &str); 10] = [
    ("client_encoding", "UTF8"),
    ("server_encoding", "UTF8"),
    ("datestyle", "ISO, MDY"),
    ("intervalstyle", "postgres"),
    ("timezone", "UTC"),
    ("standard_conforming_strings", "on"),
    ("integer_datetimes", "on"),
    ("transaction_isolation", "read committed"),
    ("default_transaction_isolation", "read committed"),
    ("server_version", super::SERVER_VERSION),
];

fn setting(name: &str) -> Option<&'static str> {
    match name {
        "transaction_isolation_level" => setting("transaction_isolation"),
        "search_path" => Some("public"),
        "application_name" => Some(""),
        "extra_float_digits" => Some("1"),
        _ => SETTINGS.iter().find(|(n, _)| *n == name).map(|(_, v)| *v),
    }
}

fn no_setting(name: &str) -> SqlError {
    let message = format!("unrecognized configuration parameter \"{name}\"");
    SqlError::new(code::NO_SETTING, message)
}

fn plan_set(set: &ast::Set) -> Result<Plan, SqlError> {
    let (name, values) = match set {
        ast::Set::SingleAssignment {
            hivevar: false,
            variable,
            values,
            ..
        } => match split_name(variable)? {
            (None, name) => (name, values.as_slice()),
            (Some(_), _) => return Err(no_setting(&variable.to_string())),
        },
        ast::Set::SetTimeZone { value, .. } => ("timezone".into(), std::slice::from_ref(value)),
        ast::Set::SetNames {
            charset_name,
            collation_name: None,
        } => {
            let known = ["utf8", "utf-8"].contains(&charset_name.value.to_lowercase().as_str());
            return if known {
                Ok(Plan::Accepted("SET"))
            } else {
                Err(SqlError::unsupported(set))
            };
        }
        ast::Set::SetTransaction {
            modes,
            snapshot: None,
            session,
        } => {
            let read_only = transaction_modes(modes)?;
            return match (session, read_only) {
                (false, read_only) => Ok(Plan::SetTransaction { read_only }),
                (true, None | Some(false)) => Ok(Plan::Accepted("SET")),
                (true, Some(true)) => Err(SqlError::unsupported(set)),
            };
        }
        _ => return Err(SqlError::unsupported(set)),
    };
    let values: Vec<String> = values
        .iter()
        .map(|v| match v {
            Ast::Value(v) => v.value.clone().into_string().unwrap_or(v.to_string()),
            v => v.to_string(),
        })
        .collect();
    let value = values.join(", ").to_lowercase();
    let known = setting(&name)
        .ok_or_else(|| no_setting(&name))?
        .to_lowercase();
    let accepted = match name.as_str() {
        // These say something about the client, or can't change any result.
        "application_name" | "extra_float_digits" => true,
        // Names without a schema are only looked for in `public`.
        "search_path" => {
            let mut schemas = value.split(',').map(|s| s.trim().trim_matches('"'));
            value == "default"
                || value.contains("public")
                    && schemas.all(|s| ["public", "$user", "pg_catalog"].contains(&s))
        }
        "client_encoding" => ["utf8", "utf-8", "unicode"].contains(&value.as_str()),
        "timezone" => ["utc", "etc/utc", "gmt", "0", "+00:00"].contains(&value.as_str()),
        "datestyle" => value.starts_with("iso"),
        "standard_conforming_strings" => ["on", "true"].contains(&value.as_str()),
        _ => value == known || value == "default",
    };
    if !accepted {
        let message = format!("{name} can only be {}", setting(&name).unwrap_or_default());
        return Err(SqlError::new(code::UNSUPPORTED, message));
    }
    Ok(Plan::Accepted("SET"))
}

/// Checks the modes of a transaction. Returns whether it is read-only, if they say so.
fn transaction_modes(modes: &[TransactionMode]) -> Result<Option<bool>, SqlError> {
    let mut read_only = None;
    for mode in modes {
        match mode {
            TransactionMode::AccessMode(mode) => {
                read_only = Some(*mode == TransactionAccessMode::ReadOnly);
            }
            TransactionMode::IsolationLevel(
                TransactionIsolationLevel::ReadUncommitted
                | TransactionIsolationLevel::ReadCommitted,
            ) => {}
            TransactionMode::IsolationLevel(level) => {
                let level = format!("the isolation level {level}");
                return Err(
                    SqlError::unsupported(level).hint("Only READ COMMITTED is available so far.")
                );
            }
        }
    }
    Ok(read_only)
}

/// Parses a statement to fill with the parts that are understood.
fn blank_query(sql: &str) -> ast::Query {
    match parse(sql).map(|mut s| s.pop()) {
        Ok(Some(Sql::Query(query))) => *query,
        other => unreachable!("{other:?}"),
    }
}

fn unsupported_clause(statement: &impl std::fmt::Display) -> SqlError {
    let text: String = statement.to_string().chars().take(200).collect();
    SqlError::unsupported(format!("a clause in this statement: {text}"))
}

fn plan_query(
    query: &ast::Query,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Select, SqlError> {
    let select = match &*query.body {
        SetExpr::Select(select) => select,
        SetExpr::Values(_) => return Err(SqlError::unsupported("VALUES outside INSERT")),
        SetExpr::SetOperation { op, .. } => return Err(SqlError::unsupported(op)),
        _ => return Err(unsupported_clause(query)),
    };
    if query.with.is_some() {
        return Err(SqlError::unsupported("WITH"));
    }
    if let Some(lock) = query.locks.first() {
        return Err(SqlError::unsupported(format!("SELECT {lock}"))
            .hint("Balance limits are checked when a transfer posts, so no lock is needed."));
    }
    // ALL is what happens without DISTINCT.
    if !matches!(select.distinct, None | Some(ast::Distinct::All)) {
        return Err(SqlError::unsupported("SELECT DISTINCT").hint("Use GROUP BY."));
    }
    let mut understood = blank_query("SELECT 1");
    understood.order_by.clone_from(&query.order_by);
    understood.limit_clause.clone_from(&query.limit_clause);
    if let SetExpr::Select(s) = &mut *understood.body {
        s.distinct.clone_from(&select.distinct);
        s.projection.clone_from(&select.projection);
        s.from.clone_from(&select.from);
        s.selection.clone_from(&select.selection);
        s.group_by.clone_from(&select.group_by);
        s.having.clone_from(&select.having);
    }
    if understood != *query {
        return Err(unsupported_clause(query));
    }

    let (tables, joined, scope) = plan_from(&select.from, catalog, params)?;
    let mut binder = Binder {
        params,
        scope,
        grouping: None,
    };
    let filter = select.selection.as_ref();
    let filter = filter
        .map(|e| binder.bind_condition(e, "WHERE"))
        .transpose()?;

    let items = expand_wildcards(&select.projection, &binder)?;
    let order = match &query.order_by {
        None => &[][..],
        Some(ast::OrderBy {
            kind: ast::OrderByKind::Expressions(list),
            interpolate: None,
        }) => list,
        Some(order) => return Err(SqlError::unsupported(order)),
    };
    let ast::GroupByExpr::Expressions(group_by, modifiers) = &select.group_by else {
        return Err(SqlError::unsupported("GROUP BY ALL"));
    };
    if !modifiers.is_empty() {
        return Err(unsupported_clause(query));
    }
    let grouped = !group_by.is_empty()
        || select.having.is_some()
        || items.iter().any(|(e, _)| has_aggregate(e))
        || order.iter().any(|o| has_aggregate(&o.expr));
    if grouped {
        let mut keys = Vec::new();
        for e in group_by {
            let e = match position(e, items.len(), "GROUP BY")? {
                Some(index) => &items[index].0,
                None => output_alias(e, &items, &binder).unwrap_or(e),
            };
            let mut key = binder.bind(e)?;
            let (expr, ty) = binder.bind_output(e)?;
            (key.expr, key.ty) = (expr, Some(ty));
            keys.push(key);
        }
        binder.grouping = Some(Grouping {
            keys,
            aggregates: Vec::new(),
        });
    }

    let mut output = Vec::new();
    let mut columns = Vec::new();
    for (e, name) in &items {
        let (expr, ty) = binder.bind_output(e)?;
        output.push(expr);
        columns.push(OutputColumn {
            name: name.clone(),
            ty,
        });
    }
    let having = select.having.as_ref();
    let having = having
        .map(|e| binder.bind_condition(e, "HAVING"))
        .transpose()?;
    let mut orders = Vec::new();
    for o in order {
        let alias = match &o.expr {
            Ast::Identifier(name) => {
                let name = name_of(name);
                let mut same = (0..columns.len()).filter(|i| columns[*i].name == name);
                let first = same.next();
                if first.is_some_and(|first| same.any(|i| output[i] != output[first])) {
                    let message = format!("ORDER BY \"{name}\" is ambiguous");
                    return Err(SqlError::new(code::AMBIGUOUS, message));
                }
                first
            }
            _ => None,
        };
        let by = match alias.or(position(&o.expr, output.len(), "ORDER BY")?) {
            Some(index) => SortKey::Output(index),
            None => {
                let expr = binder.bind_output(&o.expr)?.0;
                match output.iter().position(|e| *e == expr) {
                    Some(index) => SortKey::Output(index),
                    None => SortKey::Expr(expr),
                }
            }
        };
        let descending = match &o.options.sort {
            None | Some(ast::OrderBySort::Asc) => false,
            Some(ast::OrderBySort::Desc) => true,
            Some(_) => return Err(SqlError::unsupported(o)),
        };
        if o.with_fill.is_some() {
            return Err(SqlError::unsupported(o));
        }
        orders.push(Order {
            by,
            descending,
            nulls_first: o.options.nulls_first.unwrap_or(descending),
        });
    }
    let grouping = binder.grouping.take().map(|g| GroupPlan {
        keys: g.keys.into_iter().map(|k| k.expr).collect(),
        aggregates: g.aggregates,
    });

    let (limit, offset) = match &query.limit_clause {
        None => (None, None),
        Some(ast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        }) if limit_by.is_empty() => (limit.as_ref(), offset.as_ref().map(|o| &o.value)),
        Some(limit) => return Err(SqlError::unsupported(limit)),
    };
    binder.scope = Scope::default(); // A limit can't depend on a row.
    let mut count = |e| {
        let bound = binder.bind(e)?;
        binder.convert(bound, Type::Int8, true) // Rounds, as Postgres does.
    };
    let limit = limit.map(&mut count).transpose()?;
    let offset = offset.map(&mut count).transpose()?;
    Ok(Select {
        tables,
        joined,
        filter,
        grouping,
        having,
        output,
        columns,
        order: orders,
        limit,
        offset,
    })
}

/// More tables than this can't be joined, because handling a join takes stack space for each.
const MAX_TABLES: usize = 100;

/// Finds the tables in FROM, how they are joined, and the names of their columns.
fn plan_from(
    from: &[ast::TableWithJoins],
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<(Vec<Source>, Option<Joined>, Scope), SqlError> {
    let mut tables: Vec<Source> = Vec::new();
    let mut names: Vec<String> = Vec::new();
    let mut first = 0;
    let mut add = |relation: &TableFactor, params: &mut _| {
        let (source, name) = plan_table(relation, catalog, params)?;
        if names.contains(&name) {
            let message = format!("table name \"{name}\" specified more than once");
            return Err(SqlError::new(code::DUPLICATE_ALIAS, message));
        }
        if names.len() == MAX_TABLES {
            let message = format!("a query can use at most {MAX_TABLES} tables");
            return Err(SqlError::new(code::TOO_COMPLEX, message));
        }
        names.push(name.clone());
        let index = tables.len();
        let table = NamedTable {
            name,
            table: source.table.clone(),
            first,
        };
        first += source.table.columns.len();
        tables.push(source);
        Ok((Joined::Table(index), table))
    };
    let mut items = Vec::new();
    let mut all: Option<Joined> = None;
    for item in from {
        let (mut joined, table) = add(&item.relation, params)?;
        let mut names = Item {
            tables: vec![table],
            merged: Vec::new(),
        };
        for join in &item.joins {
            let (right, table) = add(&join.relation, params)?;
            let (kind, on) = plan_join(join, &mut names, table, params)?;
            joined = Joined::Join {
                kind,
                left: Box::new(joined),
                right: Box::new(right),
                on,
            };
        }
        items.push(names);
        all = Some(match all {
            None => joined,
            Some(left) => Joined::Join {
                kind: JoinKind::Inner,
                left: Box::new(left),
                right: Box::new(joined),
                on: None,
            },
        });
    }
    Ok((tables, all, Scope::new(items)))
}

/// Adds a table to those that it is joined with. Returns the condition.
fn plan_join(
    join: &ast::Join,
    names: &mut Item,
    table: NamedTable,
    params: &mut Vec<Option<Type>>,
) -> Result<(JoinKind, Option<Expr>), SqlError> {
    use ast::JoinOperator as Op;
    let (kind, constraint) = match &join.join_operator {
        Op::Join(c) | Op::Inner(c) => (JoinKind::Inner, c),
        Op::Left(c) | Op::LeftOuter(c) => (JoinKind::Left, c),
        Op::Right(c) | Op::RightOuter(c) => (JoinKind::Right, c),
        Op::FullOuter(c) => (JoinKind::Full, c),
        Op::CrossJoin(ast::JoinConstraint::None) => {
            names.tables.push(table);
            return Ok((JoinKind::Inner, None));
        }
        _ => return Err(unsupported_clause(join)),
    };
    if join.global {
        return Err(unsupported_clause(join));
    }
    let columns = match constraint {
        ast::JoinConstraint::On(condition) => {
            names.tables.push(table);
            // It can use the tables that are joined here, but not others in FROM.
            let mut binder = Binder {
                params,
                scope: Scope::new(vec![names.clone()]),
                grouping: None,
            };
            let on = binder.bind_condition(condition, "JOIN/ON")?;
            return Ok((kind, Some(on)));
        }
        ast::JoinConstraint::Using(columns) => columns,
        ast::JoinConstraint::Natural => {
            return Err(SqlError::unsupported("NATURAL JOIN").hint("Use JOIN … USING."));
        }
        ast::JoinConstraint::UsingAlias(..) => return Err(unsupported_clause(join)),
        ast::JoinConstraint::None => {
            return Err(SqlError::new(code::SYNTAX, "a JOIN needs ON or USING"));
        }
    };

    let mut on: Option<Expr> = None;
    let mut merged: Vec<Merged> = Vec::new();
    for column in columns {
        let (None, name) = split_name(column)? else {
            return Err(unsupported_clause(join));
        };
        if merged.iter().any(|m| m.name == name) {
            let message = format!("column name \"{name}\" appears more than once in USING clause");
            return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
        }
        let missing = |side: &str| {
            let message = format!(
                "column \"{name}\" specified in USING clause does not exist in {side} table"
            );
            SqlError::new(code::NO_COLUMN, message)
        };
        let mut found = names.find(&name);
        let (left, size, mut hidden) = match found.next().ok_or_else(|| missing("left"))? {
            Found::Merged(m) => (m.value.clone(), m.size, Vec::new()),
            Found::Column(t, index) => (qualified(&t.name, &name), 1, vec![t.first + index]),
        };
        if found.next().is_some() {
            let message =
                format!("common column name \"{name}\" appears more than once in left table");
            return Err(SqlError::new(code::AMBIGUOUS, message));
        }
        drop(found);
        let index = table.table.column(&name).ok_or_else(|| missing("right"))?;
        hidden.push(table.first + index);
        // What an earlier USING has merged is part of the new column.
        hidden.extend(
            names
                .merged
                .iter()
                .filter(|m| m.name == name)
                .flat_map(|m| m.hidden.clone()),
        );
        let right = qualified(&table.name, &name);

        let mut both = names.clone();
        both.tables.push(table.clone());
        let mut binder = Binder {
            params,
            scope: Scope::new(vec![both]),
            grouping: None,
        };
        let sides = vec![binder.bind(&left)?, binder.bind(&right)?];
        let types = [sides[0].ty, sides[1].ty];
        let (sides, ty) = binder.unify(sides, "JOIN/USING")?;
        let [a, b] = <[Expr; 2]>::try_from(sides).expect("two went in");
        let same = Expr::Compare(CompareOp::Equal, Box::new(a), Box::new(b));
        on = Some(match on {
            None => same,
            Some(on) => Expr::And(Box::new(on), Box::new(same)),
        });
        let [left, right] = [(left, types[0]), (right, types[1])]
            .map(|(e, from)| if from == Some(ty) { e } else { cast_to(e, ty) });
        merged.push(Merged {
            name,
            value: match kind {
                // Equal numbers can look different, such as 1 and 1.00. Postgres shows the one that
                // has the type already.
                JoinKind::Inner if types[0] != Some(ty) && types[1] == Some(ty) => right,
                JoinKind::Inner | JoinKind::Left => left,
                JoinKind::Right => right,
                JoinKind::Full => coalesce(left, right),
            },
            size: match kind {
                JoinKind::Full => size + 1,
                _ => size,
            },
            hidden,
        });
    }
    names.tables.push(table);
    names
        .merged
        .retain(|old| merged.iter().all(|new| new.name != old.name));
    merged.append(&mut names.merged);
    names.merged = merged;
    Ok((kind, on))
}

fn qualified(table: &str, column: &str) -> Ast {
    let names = [table, column].map(|name| Ident::with_quote('"', name));
    Ast::CompoundIdentifier(names.into())
}

/// Different types only fit together if they are numbers.
fn cast_to(e: Ast, ty: Type) -> Ast {
    Ast::Cast {
        kind: ast::CastKind::Cast,
        expr: Box::new(e),
        data_type: match ty {
            Type::Int4 => ast::DataType::Integer(None),
            Type::Int8 => ast::DataType::BigInt(None),
            Type::Numeric => ast::DataType::Numeric(ast::ExactNumberInfo::None),
            ty => unreachable!("nothing is converted to {ty}"),
        },
        format: None,
    }
}

fn coalesce(a: Ast, b: Ast) -> Ast {
    let args = [a, b].map(|e| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)));
    Ast::Function(ast::Function {
        name: ast::ObjectName::from(vec![Ident::new("coalesce")]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: args.into(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

/// Finds a table, and the name that its columns can be qualified with.
fn plan_table(
    from: &TableFactor,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<(Source, String), SqlError> {
    let TableFactor::Table {
        name, alias, args, ..
    } = from
    else {
        return Err(match from {
            TableFactor::NestedJoin { .. } => SqlError::unsupported("a join in parentheses"),
            _ => SqlError::unsupported("a subquery"),
        });
    };
    let mut understood = blank_query("SELECT 1 FROM t");
    let SetExpr::Select(s) = &mut *understood.body else {
        unreachable!("it is a SELECT");
    };
    let mut blank = s.from.remove(0).relation;
    if let TableFactor::Table {
        name: blank_name,
        alias: blank_alias,
        args: blank_args,
        ..
    } = &mut blank
    {
        blank_args.clone_from(args);
        blank_name.clone_from(name);
        blank_alias.clone_from(alias);
    }
    let table_alias = match alias {
        Some(a) if a.columns.is_empty() && a.at.is_none() => Some(name_of(&a.name)),
        None => None,
        Some(_) => return Err(unsupported_clause(from)),
    };
    if blank != *from {
        return Err(unsupported_clause(from));
    }
    let (schema, name) = split_name(name)?;
    let source = match args {
        None => Source {
            table: catalog.find(schema.as_deref(), &name)?,
            at: None,
        },
        Some(args) => {
            let function = catalog.function(schema.as_deref(), &name);
            let mut binder = Binder {
                params,
                scope: Scope::default(),
                grouping: None,
            };
            let at = match (args.args.as_slice(), &args.settings) {
                ([ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(at))], None) => at,
                _ => return Err(no_table_function(from)),
            };
            let at = binder.bind(at)?;
            let (Some(table), None | Some(Type::Timestamptz)) = (function, at.ty) else {
                return Err(no_table_function(from));
            };
            Source {
                table,
                at: Some(binder.convert(at, Type::Timestamptz, false)?),
            }
        }
    };
    Ok((source, table_alias.unwrap_or(name)))
}

fn no_table_function(from: &TableFactor) -> SqlError {
    SqlError::new(code::NO_FUNCTION, format!("function {from} does not exist"))
        .hint("The only function in FROM is accounts_at(timestamptz).")
}

/// The most columns of a result, as in Postgres. The protocol counts them in 16 bits.
const MAX_OUTPUT: usize = 1_664;
/// The most columns of a table, as in Postgres.
const MAX_COLUMNS: usize = 1_600;

/// Replaces `*` with the columns it stands for, and names every column.
fn expand_wildcards(items: &[SelectItem], binder: &Binder) -> Result<Vec<(Ast, String)>, SqlError> {
    let mut result = Vec::new();
    for item in items {
        if result.len() > MAX_OUTPUT {
            break; // The rest would only take memory.
        }
        let wildcard = match item {
            SelectItem::UnnamedExpr(e) => {
                result.push((e.clone(), column_name(e)));
                continue;
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                result.push((expr.clone(), name_of(alias)));
                continue;
            }
            SelectItem::Wildcard(options)
            | SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::ObjectName(_),
                options,
            ) => options,
            _ => return Err(SqlError::unsupported(item)),
        };
        if *wildcard != ast::WildcardAdditionalOptions::default() {
            return Err(SqlError::unsupported(item));
        }
        let add = |result: &mut Vec<_>, t: &NamedTable, item: Option<&Item>| {
            for (c, position) in t.table.columns.iter().zip(t.first..) {
                if item.is_none_or(|item| !item.is_hidden(position)) {
                    result.push((qualified(&t.name, &c.name), c.name.clone()));
                }
            }
        };
        if let SelectItem::QualifiedWildcard(
            ast::SelectItemQualifiedWildcardKind::ObjectName(name),
            _,
        ) = item
        {
            let (schema, name) = split_name(name)?;
            add(&mut result, binder.table(schema.as_deref(), &name)?, None);
            continue;
        }
        if binder.scope.items.is_empty() {
            let message = "SELECT * with no tables specified is not valid";
            return Err(SqlError::new(code::SYNTAX, message));
        }
        for item in &binder.scope.items {
            let merged = item.merged.iter();
            result.extend(merged.map(|m| (m.value.clone(), m.name.clone())));
            for table in &item.tables {
                add(&mut result, table, Some(item));
            }
        }
    }
    if result.len() > MAX_OUTPUT {
        let message = format!("a result can have at most {MAX_OUTPUT} columns");
        return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
    }
    Ok(result)
}

/// The name that Postgres gives to a column without an alias.
fn column_name(e: &Ast) -> String {
    let own = own_name(e);
    own.or_else(|| weak_name(e)).unwrap_or("?column?".into())
}

/// The name of a column or function, also from inside a cast or CASE.
fn own_name(e: &Ast) -> Option<String> {
    match e {
        Ast::Identifier(name) => Some(name_of(name)),
        Ast::CompoundIdentifier(parts) => parts.last().map(name_of),
        Ast::Function(f) => split_name(&f.name).ok().map(|(_, name)| name),
        Ast::Nested(e) | Ast::Cast { expr: e, .. } => own_name(e),
        Ast::Case { else_result, .. } => own_name(else_result.as_ref()?),
        _ => None,
    }
}

/// The name for a cast or CASE that has nothing better inside.
fn weak_name(e: &Ast) -> Option<String> {
    let ty = match e {
        Ast::Nested(e) => return weak_name(e),
        Ast::Case { .. } => return Some("case".into()),
        Ast::Cast { data_type, .. } => data_type,
        Ast::TypedString(s) => &s.data_type,
        _ => return None,
    };
    let name = match column_type(ty).ok()?.0 {
        Type::Bool => "bool",
        Type::Int2 => "int2",
        Type::Int4 => "int4",
        Type::Int8 => "int8",
        Type::Timestamptz => "timestamptz",
        Type::Text if *ty != ast::DataType::Text => "varchar",
        ty => ty.name(),
    };
    Some(name.into())
}

fn has_aggregate(e: &Ast) -> bool {
    let found = ast::visit_expressions(e, |e| match e {
        Ast::Function(f) if aggregate_kind(&f.name).is_some() => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    found.is_break()
}

/// Reads the number of an output column, such as in `ORDER BY 2`. Returns its index.
fn position(e: &Ast, count: usize, clause: &str) -> Result<Option<usize>, SqlError> {
    let Ast::Value(value) = e else {
        return Ok(None);
    };
    let ast::Value::Number(text, _) = &value.value else {
        return Ok(None);
    };
    match text.parse::<usize>() {
        Ok(n) if (1..=count).contains(&n) => Ok(Some(n - 1)),
        _ => {
            let message = format!("{clause} position {text} is not in select list");
            Err(SqlError::new(code::BAD_REFERENCE, message))
        }
    }
}

/// The expression behind an alias in `GROUP BY`. A column of the table with that name goes first.
fn output_alias<'a>(e: &Ast, items: &'a [(Ast, String)], binder: &Binder) -> Option<&'a Ast> {
    let Ast::Identifier(name) = e else {
        return None;
    };
    let name = name_of(name);
    if !matches!(binder.scope.find(&name), Ok(None)) {
        return None;
    }
    items.iter().find(|(_, n)| *n == name).map(|(e, _)| e)
}

fn plan_insert(
    insert: &ast::Insert,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Insert, SqlError> {
    let mut understood = match parse("INSERT INTO t VALUES (1)").map(|mut s| s.pop()) {
        Ok(Some(Sql::Insert(insert))) => insert,
        other => unreachable!("{other:?}"),
    };
    understood.table.clone_from(&insert.table);
    understood.columns.clone_from(&insert.columns);
    understood.source.clone_from(&insert.source);
    understood.on.clone_from(&insert.on);
    understood.returning.clone_from(&insert.returning);
    if understood != *insert {
        return Err(unsupported_clause(insert));
    }
    let ast::TableObject::TableName(name) = &insert.table else {
        return Err(unsupported_clause(insert));
    };
    let (schema, name) = split_name(name)?;
    let table = catalog.find(schema.as_deref(), &name)?;
    if matches!(table.id, TableId::SchemaTables | TableId::SchemaColumns) {
        let message = format!("cannot insert into \"{name}\"");
        return Err(SqlError::new(code::UNSUPPORTED, message));
    }

    // The table's column for each value of a row.
    let mut targets = Vec::new();
    for column in &insert.columns {
        let (None, column) = split_name(column)? else {
            return Err(SqlError::unsupported(format!("the column name {column}")));
        };
        let index = table.column(&column).ok_or_else(|| {
            let message = format!("column \"{column}\" of relation \"{name}\" does not exist");
            SqlError::new(code::NO_COLUMN, message)
        })?;
        if targets.contains(&index) {
            let message = format!("column \"{column}\" specified more than once");
            return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
        }
        if table.columns[index].generated {
            let message = format!("cannot insert a value into column \"{column}\"");
            return Err(
                SqlError::new(code::GENERATED, message).hint("The database fills in this column.")
            );
        }
        targets.push(index);
    }
    let all_columns = targets.is_empty();
    if all_columns {
        targets = (0..table.columns.len())
            .filter(|i| !table.columns[*i].generated)
            .collect();
    }

    let Some(source) = &insert.source else {
        return Err(SqlError::unsupported("INSERT without VALUES"));
    };
    let SetExpr::Values(values) = &*source.body else {
        return Err(SqlError::unsupported("INSERT … SELECT"));
    };
    let mut blank = blank_query("VALUES (1)");
    blank.body.clone_from(&source.body);
    if blank != **source {
        return Err(unsupported_clause(insert));
    }
    let mut binder = Binder {
        params,
        scope: Scope::default(),
        grouping: None,
    };
    let mut rows = Vec::new();
    for values in &values.rows {
        let values = &values.content;
        if values.len() > targets.len() || values.len() < targets.len() && !all_columns {
            let more = if values.len() > targets.len() {
                "expressions than target columns"
            } else {
                "target columns than expressions"
            };
            return Err(SqlError::new(
                code::SYNTAX,
                format!("INSERT has more {more}"),
            ));
        }
        let mut row: Vec<Option<Expr>> = table.columns.iter().map(default_value).collect();
        for (value, index) in values.iter().zip(&targets) {
            if is_default(value) {
                continue;
            }
            row[*index] = Some(bind_new_value(&mut binder, value, &table.columns[*index])?);
        }
        rows.push(row);
    }

    let skip_existing = match &insert.on {
        None => false,
        Some(ast::OnInsert::OnConflict(conflict)) => {
            if conflict.action != ast::OnConflictAction::DoNothing {
                return Err(SqlError::unsupported("ON CONFLICT DO UPDATE"));
            }
            match &conflict.conflict_target {
                None => {}
                Some(ast::ConflictTarget::Columns {
                    columns,
                    predicate: None,
                }) => {
                    let mut named: Vec<_> =
                        columns.iter().map(|c| table.column(&name_of(c))).collect();
                    let mut key: Vec<_> = table.key.iter().map(|i| Some(*i)).collect();
                    named.sort();
                    key.sort();
                    if named != key {
                        let message = "ON CONFLICT must name the columns of the primary key";
                        return Err(SqlError::new(code::BAD_REFERENCE, message));
                    }
                }
                Some(_) => return Err(unsupported_clause(insert)),
            }
            true
        }
        Some(_) => return Err(unsupported_clause(insert)),
    };

    let returning = match &insert.returning {
        None => None,
        Some(items) => {
            binder.scope = Scope::of(&name, &table);
            let returning = plan_returning(items, &mut binder)?;
            // The database only knows these after the commit, which can be much later.
            let generated = ast::visit_expressions(items, |e| match e {
                Ast::Identifier(name) => check_generated(&table, name),
                Ast::CompoundIdentifier(parts) => match parts.last() {
                    Some(name) => check_generated(&table, name),
                    None => ControlFlow::Continue(()),
                },
                _ => ControlFlow::Continue(()),
            });
            let wildcard = items.iter().any(|i| {
                matches!(
                    i,
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
                )
            });
            if generated.is_break() || wildcard && table.columns.iter().any(|c| c.generated) {
                return Err(SqlError::unsupported(
                    "RETURNING with a column that the database fills in",
                )
                .hint("Name the columns you inserted, and read the others with SELECT."));
            }
            Some(returning)
        }
    };
    Ok(Insert {
        table,
        rows,
        skip_existing,
        returning,
    })
}

fn plan_returning(items: &[SelectItem], binder: &mut Binder) -> Result<Returning, SqlError> {
    let mut returning = Returning {
        output: Vec::new(),
        columns: Vec::new(),
    };
    for (e, name) in expand_wildcards(items, binder)? {
        let (expr, ty) = binder.bind_output(&e)?;
        returning.output.push(expr);
        returning.columns.push(OutputColumn { name, ty });
    }
    Ok(returning)
}

/// Resolves an expression whose value goes into a column.
fn bind_new_value(binder: &mut Binder, value: &Ast, column: &Column) -> Result<Expr, SqlError> {
    let bound = binder.bind(value)?;
    binder.convert(bound, column.ty, true).map_err(|mut e| {
        if e.code == code::TYPE_MISMATCH {
            e.message = format!("column \"{}\": {}", column.name, e.message);
        }
        e
    })
}

fn plan_update(
    update: &ast::Update,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Change, SqlError> {
    let mut understood = match parse("UPDATE t SET a = 1").map(|mut s| s.pop()) {
        Ok(Some(Sql::Update(update))) => update,
        other => unreachable!("{other:?}"),
    };
    understood.table.clone_from(&update.table);
    understood.assignments.clone_from(&update.assignments);
    understood.selection.clone_from(&update.selection);
    understood.returning.clone_from(&update.returning);
    if understood != *update {
        return Err(match update.from {
            Some(_) => SqlError::unsupported("UPDATE … FROM"),
            None => unsupported_clause(update),
        });
    }
    let set = Some(update.assignments.as_slice());
    let (condition, returning) = (update.selection.as_ref(), update.returning.as_deref());
    plan_change(&update.table, set, condition, returning, catalog, params)
}

fn plan_delete(
    delete: &ast::Delete,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Change, SqlError> {
    let mut understood = match parse("DELETE FROM t").map(|mut s| s.pop()) {
        Ok(Some(Sql::Delete(delete))) => delete,
        other => unreachable!("{other:?}"),
    };
    understood.from.clone_from(&delete.from);
    understood.selection.clone_from(&delete.selection);
    understood.returning.clone_from(&delete.returning);
    if understood != *delete {
        return Err(match delete.using {
            Some(_) => SqlError::unsupported("DELETE … USING"),
            None => unsupported_clause(delete),
        });
    }
    let ast::FromTable::WithFromKeyword(from) = &delete.from else {
        return Err(unsupported_clause(delete));
    };
    let [from] = from.as_slice() else {
        return Err(unsupported_clause(delete));
    };
    let (condition, returning) = (delete.selection.as_ref(), delete.returning.as_deref());
    plan_change(from, None, condition, returning, catalog, params)
}

/// Resolves an UPDATE, or a DELETE if there is nothing to set.
fn plan_change(
    from: &ast::TableWithJoins,
    set: Option<&[ast::Assignment]>,
    condition: Option<&Ast>,
    returning: Option<&[SelectItem]>,
    catalog: &Catalog,
    params: &mut Vec<Option<Type>>,
) -> Result<Change, SqlError> {
    if !from.joins.is_empty() {
        return Err(unsupported_clause(from));
    }
    let (source, name) = plan_table(&from.relation, catalog, params)?;
    let table = source.table.clone();
    if !matches!(table.id, TableId::User(_)) {
        let message = format!("cannot change \"{}\"", table.name);
        return Err(SqlError::new(code::UNSUPPORTED, message));
    }
    let mut binder = Binder {
        params,
        scope: Scope::of(&name, &table),
        grouping: None,
    };
    let count = table.columns.len();
    let mut output: Vec<Expr> = (0..=count).map(Expr::Column).collect();
    let mut targets = Vec::new();
    for assignment in set.unwrap_or_default() {
        let ast::AssignmentTarget::ColumnName(column) = &assignment.target else {
            return Err(SqlError::unsupported("SET with several columns at once"));
        };
        let (None, column) = split_name(column)? else {
            return Err(SqlError::unsupported(format!("the column name {column}"))
                .hint("Name the column without its table."));
        };
        let index = table.column(&column).ok_or_else(|| {
            let message = format!(
                "column \"{column}\" of relation \"{}\" does not exist",
                table.name
            );
            SqlError::new(code::NO_COLUMN, message)
        })?;
        if targets.contains(&index) {
            let message = format!("multiple assignments to same column \"{column}\"");
            return Err(SqlError::new(code::SYNTAX, message));
        }
        targets.push(index);
        let column = &table.columns[index];
        output.push(if is_default(&assignment.value) {
            default_value(column).expect("only the ledger's tables have generated columns")
        } else {
            bind_new_value(&mut binder, &assignment.value, column)?
        });
    }
    let filter = condition.map(|e| binder.bind_condition(e, "WHERE"));
    let filter = filter.transpose()?;
    let returning = returning.map(|items| plan_returning(items, &mut binder));
    let returning = returning.transpose()?;
    Ok(Change {
        table,
        rows: Select {
            tables: vec![source],
            joined: None,
            filter,
            grouping: None,
            having: None,
            output,
            columns: Vec::new(),
            order: Vec::new(),
            // With more rows the commit would be refused anyway, and all of them might not fit in
            // memory.
            limit: Some(Expr::Const(Value::Int(MAX_CHANGED as i64 + 1))),
            offset: None,
        },
        set: set.map(|_| targets),
        returning,
    })
}

fn check_generated(table: &Table, name: &Ident) -> ControlFlow<()> {
    match table.column(&name_of(name)) {
        Some(index) if table.columns[index].generated => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }
}

fn is_default(e: &Ast) -> bool {
    matches!(e, Ast::Identifier(name) if name.quote_style.is_none() && name_of(name) == "default")
}

fn default_value(column: &Column) -> Option<Expr> {
    if column.generated {
        return None;
    }
    Some(match &column.default {
        None => Expr::Const(Value::Null),
        Some(Default::Constant(value)) => Expr::Const(value.clone()),
        Some(Default::Now) => Expr::Call(Function::Now, Vec::new()),
        Some(Default::UuidV7) => Expr::Call(Function::UuidV7, Vec::new()),
        Some(Default::UuidV4) => Expr::Call(Function::UuidV4, Vec::new()),
    })
}

fn plan_create_table(create: &ast::CreateTable) -> Result<Plan, SqlError> {
    let mut understood = match parse("CREATE TABLE t (a int)").map(|mut s| s.pop()) {
        Ok(Some(Sql::CreateTable(create))) => create,
        other => unreachable!("{other:?}"),
    };
    understood.name.clone_from(&create.name);
    understood.columns.clone_from(&create.columns);
    understood.constraints.clone_from(&create.constraints);
    understood.partition_by.clone_from(&create.partition_by);
    understood.if_not_exists = create.if_not_exists;
    if understood != *create {
        return Err(unsupported_clause(create));
    }
    let (schema, name) = split_name(&create.name)?;
    if schema.as_deref().is_some_and(|s| s != "public") {
        return Err(SqlError::unsupported("a schema other than public"));
    }
    check_name(&name)?;
    let bad = |message: String| SqlError::new(code::BAD_TABLE, message);

    if create.columns.len() > MAX_COLUMNS {
        let message = format!("a table can have at most {MAX_COLUMNS} columns");
        return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
    }
    let mut columns: Vec<Column> = Vec::new();
    let mut keys: Vec<Vec<usize>> = Vec::new();
    for def in &create.columns {
        let column = name_of(&def.name);
        check_name(&column)?;
        if columns.iter().any(|c| c.name == column) {
            let message = format!("column \"{column}\" specified more than once");
            return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
        }
        let (ty, limit) = column_type(&def.data_type)?;
        let mut new = Column {
            name: column,
            ty,
            limit,
            not_null: false,
            default: None,
            generated: false,
        };
        let has = |wanted: fn(&ColumnOption) -> bool| {
            def.options.iter().filter(|o| wanted(&o.option)).count()
        };
        let nulls = has(|o| matches!(o, ColumnOption::Null));
        let not_nulls = has(|o| matches!(o, ColumnOption::NotNull | ColumnOption::PrimaryKey(_)));
        if nulls > 0 && not_nulls > 0 {
            let message = format!("conflicting NULL/NOT NULL for column \"{}\"", new.name);
            return Err(SqlError::new(code::SYNTAX, message));
        }
        if has(|o| matches!(o, ColumnOption::Default(_))) > 1 {
            let message = format!("multiple default values for column \"{}\"", new.name);
            return Err(SqlError::new(code::SYNTAX, message));
        }
        for option in &def.options {
            match &option.option {
                ColumnOption::Null => {}
                ColumnOption::NotNull => new.not_null = true,
                ColumnOption::Default(e) => new.default = plan_default(e, &new)?,
                ColumnOption::PrimaryKey(key) => {
                    check_key(key)?;
                    keys.push(vec![columns.len()]);
                }
                option => return Err(unsupported_constraint(option)),
            }
        }
        columns.push(new);
    }
    for constraint in &create.constraints {
        let TableConstraint::PrimaryKey(key) = constraint else {
            return Err(unsupported_constraint(constraint));
        };
        check_key(key)?;
        let mut indexes = Vec::new();
        for column in &key.columns {
            let Ast::Identifier(name) = &column.column.expr else {
                return Err(unsupported_constraint(constraint));
            };
            let plain = column.operator_class.is_none()
                && column.column.options == ast::OrderByOptions::default()
                && column.column.with_fill.is_none();
            if !plain {
                return Err(unsupported_constraint(constraint));
            }
            let name = name_of(name);
            let index = columns.iter().position(|c| c.name == name).ok_or_else(|| {
                let message = format!("column \"{name}\" named in key does not exist");
                SqlError::new(code::NO_COLUMN, message)
            })?;
            if indexes.contains(&index) {
                let message = format!("column \"{name}\" appears twice in primary key constraint");
                return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
            }
            indexes.push(index);
        }
        keys.push(indexes);
    }
    let key = match keys.as_slice() {
        [key] => key.clone(),
        [] => {
            return Err(bad(format!("table \"{name}\" needs a primary key"))
                .hint("For example: id uuid PRIMARY KEY DEFAULT uuidv7()"));
        }
        _ => {
            return Err(bad(format!(
                "multiple primary keys for table \"{name}\" are not allowed"
            )));
        }
    };
    for index in &key {
        columns[*index].not_null = true;
    }
    let placed_by = match &create.partition_by {
        Some(e) => plan_partition(e, &columns, &key)?,
        // So the rows with the same first column are together.
        None => vec![key[0]],
    };
    Ok(Plan::CreateTable {
        table: Arc::new(Table {
            id: TableId::User(0), // The number is known once the table has been made.
            name,
            columns,
            key,
            placed_by: Some(placed_by),
        }),
        if_not_exists: create.if_not_exists,
    })
}

/// The columns of `PARTITION BY HASH (…)`.
fn plan_partition(e: &Ast, columns: &[Column], key: &[usize]) -> Result<Vec<usize>, SqlError> {
    let other = || {
        SqlError::unsupported(format!("PARTITION BY {e}"))
            .hint("Use PARTITION BY HASH with columns of the primary key.")
    };
    let Ast::Function(f) = e else {
        return Err(other());
    };
    let ast::FunctionArguments::List(list) = &f.args else {
        return Err(other());
    };
    if !f.name.to_string().eq_ignore_ascii_case("hash") || list.args.is_empty() {
        return Err(other());
    }
    let mut found = Vec::new();
    for arg in &list.args {
        let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(Ast::Identifier(name))) = arg
        else {
            return Err(other());
        };
        let name = name_of(name);
        let index = columns.iter().position(|c| c.name == name).ok_or_else(|| {
            let message = format!("column \"{name}\" named in partition key does not exist");
            SqlError::new(code::NO_COLUMN, message)
        })?;
        if !key.contains(&index) {
            let message = "the primary key must include all columns of PARTITION BY";
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        if !found.contains(&index) {
            found.push(index);
        }
    }
    let mut plain = f.clone();
    plain.args = ast::FunctionArguments::List(ast::FunctionArgumentList {
        duplicate_treatment: None,
        args: list.args.clone(),
        clauses: Vec::new(),
    });
    (plain.over, plain.filter, plain.null_treatment) = (None, None, None);
    plain.within_group.clear();
    if plain != *f {
        return Err(other());
    }
    Ok(found)
}

fn check_name(name: &str) -> Result<(), SqlError> {
    if name.is_empty() || name.len() > 63 || name.contains('\0') {
        let message = format!("the name \"{name}\" must have 1 to 63 bytes");
        return Err(SqlError::new("42622", message));
    }
    Ok(())
}

fn check_key(key: &ast::PrimaryKeyConstraint) -> Result<(), SqlError> {
    let plain = key.index_name.is_none()
        && key.index_type.is_none()
        && key.include.is_empty()
        && key.index_options.is_empty()
        && key.characteristics.is_none();
    if plain {
        Ok(())
    } else {
        Err(unsupported_constraint(key))
    }
}

fn unsupported_constraint(constraint: &impl std::fmt::Display) -> SqlError {
    SqlError::unsupported(format!("the constraint {constraint}"))
        .hint("The constraints are PRIMARY KEY, NOT NULL and DEFAULT.")
}

fn plan_default(e: &Ast, column: &Column) -> Result<Option<Default>, SqlError> {
    let mut params = Vec::new();
    let mut binder = Binder {
        params: &mut params,
        scope: Scope::default(),
        grouping: None,
    };
    let bound = binder.bind(e)?;
    let expr = binder.convert(bound, column.ty, true)?;
    Ok(Some(match expr {
        Expr::Call(Function::Now, _) => Default::Now,
        Expr::Call(Function::UuidV7, _) => Default::UuidV7,
        Expr::Call(Function::UuidV4, _) => Default::UuidV4,
        expr => match expr.constant() {
            Some(value) => match column.check(value?)? {
                Value::Null => return Ok(None),
                value => Default::Constant(value),
            },
            None => return Err(SqlError::unsupported(format!("the default {e}"))),
        },
    }))
}
