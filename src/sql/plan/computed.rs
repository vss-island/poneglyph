//! Rows that a statement brings along: `VALUES`, and functions in FROM such as `generate_series`.

use std::sync::Arc;

use sqlparser::ast::{self, Expr as Ast, SelectItem, SetExpr, TableFactor};

use super::query::{NotInOutput, check_output, plan_limits, plan_order};
use super::{OutputColumn, Select, Tables, blank_query, unsupported_clause};
use crate::sql::bind::{Around, Binder, Scope, Typed, function_name, name_of, set_function};
use crate::sql::catalog::{Column, Relation};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::value::Type;

#[derive(Clone, Debug)]
pub(crate) struct Computed {
    /// Only for messages.
    pub name: String,
    pub columns: Vec<Column>,
    pub source: Source,
}

/// What computes the rows. The expressions have no columns.
#[derive(Clone, Debug)]
pub(crate) enum Source {
    Values(Vec<Vec<Expr>>),
    Function {
        function: SetFunction,
        args: Vec<Expr>,
        /// Whether the last column is the number of the row.
        is_numbered: bool,
    },
}

/// A function that returns rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SetFunction {
    /// All numbers from one to another.
    Series,
    /// The items of arrays, with a column for each array.
    Unnest,
    /// `pg_partition_ancestors`, because no table has any.
    Nothing,
}

impl Computed {
    /// Everything that has to be known before there are rows.
    pub fn exprs(&mut self) -> impl Iterator<Item = &mut Expr> {
        let (rows, args) = match &mut self.source {
            Source::Values(rows) => (&mut rows[..], &mut [][..]),
            Source::Function { args, .. } => (&mut [][..], &mut args[..]),
        };
        rows.iter_mut().flatten().chain(args)
    }
}

/// Resolves a query, without its `WITH`, whose body is `VALUES`. What gets no type from its column gets these ones.
pub(super) fn plan_values(
    (query, values): (&ast::Query, &ast::Values),
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
    types: &[Type],
) -> Result<Select, SqlError> {
    let mut understood = blank_query("VALUES (1)");
    understood.with.clone_from(&query.with);
    understood.order_by.clone_from(&query.order_by);
    understood.limit_clause.clone_from(&query.limit_clause);
    understood.locks.clone_from(&query.locks); // For `plan_for_update`.
    if let SetExpr::Values(blank) = &mut *understood.body {
        blank.rows.clone_from(&values.rows);
    }
    if understood != *query {
        return Err(unsupported_clause(query));
    }
    let count = values.rows.first().map_or(0, |row| row.len());
    check_output(count)?;
    if values.rows.iter().any(|row| row.len() != count) {
        let message = "VALUES lists must all be the same length";
        return Err(SqlError::new(code::SYNTAX, message));
    }
    let mut binder = Binder::new(params, around, Scope::default(), Some(tables));
    let mut rows: Vec<Vec<Typed>> = Vec::new();
    for row in &values.rows {
        let row = row.iter().map(|e| binder.bind(e));
        rows.push(row.collect::<Result<_, _>>()?);
    }
    let mut columns = Vec::new();
    for index in 0..count {
        let ty = match types.get(index) {
            Some(ty) if rows.iter().all(|row| row[index].ty.is_none()) => *ty,
            _ => Binder::common_type(rows.iter().map(|row| row[index].ty), "VALUES")?,
        };
        columns.push(OutputColumn {
            name: format!("column{}", index + 1),
            ty,
        });
    }
    let rows = rows.into_iter().map(|row| {
        let row = row.into_iter().zip(&columns);
        let row = row.map(|(e, column)| binder.convert(e, column.ty, false));
        row.collect::<Result<Vec<_>, _>>()
    });
    let source = Source::Values(rows.collect::<Result<_, _>>()?);
    let relation = Relation::Computed(Arc::new(Computed {
        name: String::new(),
        columns: columns.iter().map(|c| Column::new(&c.name, c.ty)).collect(),
        source,
    }));
    let output: Vec<_> = (0..count).map(Expr::Column).collect();
    // Nothing can be qualified with this name.
    binder.scope = Scope::of_relation("\0", relation.clone());
    let rule = NotInOutput::IsComputed;
    let order = plan_order(query, &mut binder, &[], &columns, &output, rule)?;
    binder.scope = Scope::default(); // It can't use the columns.
    let (limit, offset) = plan_limits(query, &mut binder)?;
    Ok(Select {
        tables: vec![relation],
        output,
        columns,
        order,
        limit,
        offset,
        subqueries: binder.subqueries,
        ..Select::nothing()
    })
}

/// Resolves a function in FROM. `None` if it isn't one that returns rows. Also returns its name. `scope` has the tables
/// before it.
pub(super) fn plan_function(
    from: &TableFactor,
    scope: Scope,
    binder: &mut Binder,
) -> Result<Option<(Computed, String)>, SqlError> {
    let (function, args, is_numbered, alias) = match from {
        TableFactor::Table {
            name,
            args: Some(args),
            with_ordinality,
            alias,
            ..
        } => {
            let mut plain = from.clone();
            let mut blank = blank_query("SELECT 1 FROM f()");
            if let SetExpr::Select(s) = &mut *blank.body
                && let TableFactor::Table {
                    name: blank_name,
                    args: blank_args,
                    with_ordinality: blank_ordinality,
                    alias: blank_alias,
                    ..
                } = &mut s.from[0].relation
            {
                blank_name.clone_from(name);
                blank_args.clone_from(&Some(args.clone()));
                *blank_ordinality = *with_ordinality;
                blank_alias.clone_from(alias);
                std::mem::swap(&mut plain, &mut s.from[0].relation);
            }
            if plain != *from || args.settings.is_some() {
                return Err(unsupported_clause(from));
            }
            let function = function_name(name);
            let mut list = Vec::new();
            for arg in &args.args {
                let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) = arg else {
                    return Err(unsupported_clause(from));
                };
                list.push(e);
            }
            (function, list, *with_ordinality, alias)
        }
        TableFactor::UNNEST {
            alias,
            array_exprs,
            with_offset: false,
            with_offset_alias: None,
            with_ordinality,
        } => {
            let args = array_exprs.iter().collect();
            (Some("unnest".into()), args, *with_ordinality, alias)
        }
        _ => return Ok(None),
    };
    let found = function.and_then(|name| Some((set_function(&name)?, name)));
    let Some((function, name)) = found else {
        return Ok(None);
    };
    binder.scope = scope;
    let before = binder.subqueries.len();
    let args = args.into_iter().map(|e| binder.bind(e));
    let args = args.collect::<Result<Vec<_>, _>>()?;
    if args.iter().any(|e| !e.expr.columns().is_empty()) || binder.has_dependent(before) {
        let what = "a function in FROM that uses columns of other tables there";
        return Err(SqlError::unsupported(what));
    }
    let (args, types) = binder.bind_set_function(&name, function, args)?;

    // A function with one column gives it the name of the table.
    let table = alias.as_ref().map(|alias| name_of(&alias.name));
    let own = match (&table, &types[..]) {
        (Some(table), [_]) => table,
        _ => &name,
    };
    let mut columns: Vec<_> = types.iter().map(|ty| Column::new(own, *ty)).collect();
    if is_numbered {
        columns.push(Column::new("ordinality", Type::Int8));
    }
    let names = alias.iter().flat_map(|alias| &alias.columns);
    let table = table.unwrap_or(name);
    for (index, def) in names.enumerate() {
        let count = columns.len();
        let Some(column) = columns.get_mut(index) else {
            let given = alias.as_ref().map_or(0, |alias| alias.columns.len());
            let message = format!(
                "table \"{table}\" has {count} columns available but {given} columns specified"
            );
            return Err(SqlError::new(code::BAD_REFERENCE, message));
        };
        if def.data_type.is_some() {
            return Err(unsupported_clause(from));
        }
        column.name = name_of(&def.name);
    }
    if alias.as_ref().is_some_and(|alias| alias.at.is_some()) {
        return Err(unsupported_clause(from));
    }
    let computed = Computed {
        name: table.clone(),
        columns,
        source: Source::Function {
            function,
            args,
            is_numbered,
        },
    };
    Ok(Some((computed, table)))
}

/// `SELECT f(…)` with a function that returns rows is the same as `SELECT … FROM f(…)`, if there is nothing else.
pub(super) fn with_function_in_from(select: &ast::Select) -> Option<ast::Select> {
    let ([item], []) = (&select.projection[..], &select.from[..]) else {
        return None;
    };
    let (e, alias) = match item {
        SelectItem::UnnamedExpr(e) => (e, None),
        SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
        _ => return None,
    };
    let Ast::Function(function) = e else {
        return None;
    };
    let name = function_name(&function.name)?;
    set_function(&name)?;
    let ast::FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let mut plain = function.clone();
    plain.args = ast::FunctionArguments::None;
    let is_plain = plain
        == ast::Function {
            name: function.name.clone(),
            uses_odbc_syntax: false,
            parameters: ast::FunctionArguments::None,
            args: ast::FunctionArguments::None,
            filter: None,
            null_treatment: None,
            over: None,
            within_group: Vec::new(),
        };
    if !is_plain || !list.clauses.is_empty() || list.duplicate_treatment.is_some() {
        return None;
    }
    let mut blank = blank_query("SELECT 1 FROM f() AS f (f)");
    let SetExpr::Select(from) = &mut *blank.body else {
        return None;
    };
    let mut from = from.from.remove(0);
    // WHERE can't use the column, and the name may mean one of a query around this one.
    let hidden = ast::Ident::with_quote('"', "\0");
    if let TableFactor::Table {
        name, args, alias, ..
    } = &mut from.relation
    {
        name.clone_from(&function.name);
        if let Some(alias) = alias {
            alias.name = hidden.clone();
            alias.columns[0].name = hidden.clone();
        }
        if let Some(args) = args {
            args.args.clone_from(&list.args);
        }
    }
    let mut select = select.clone();
    let column = ast::Ident::with_quote('"', name);
    let alias = alias.unwrap_or(&column).clone();
    select.projection = vec![SelectItem::ExprWithAlias {
        expr: Ast::Identifier(hidden),
        alias,
    }];
    select.from = vec![from];
    Some(select)
}
