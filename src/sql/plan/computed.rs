//! Rows that a statement brings along: `VALUES`, and functions in FROM such as `generate_series`.

use std::sync::Arc;

use sqlparser::ast::{self, SetExpr, TableFactor};

use super::query::{NotInOutput, check_output, plan_limits, plan_order};
use super::{OutputColumn, Select, Tables, blank_query, unsupported_clause};
use crate::sql::bind::{Around, Binder, Scope, Typed, function_name, name_of, set_function};
use crate::sql::catalog::{Column, Relation};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::name::Name;
use crate::sql::sequence::Sequence;
use crate::sql::system::{CatalogFunction, Known};
use crate::sql::value::{Type, Value};

/// The columns that a sequence has as a table.
const SEQUENCE_COLUMNS: [(&str, Type); 3] = [
    ("last_value", Type::Int8),
    // How many numbers are written down in advance. A node takes them in blocks instead.
    ("log_cnt", Type::Int8),
    ("is_called", Type::Bool),
];

#[derive(Clone, Debug)]
pub(crate) struct Computed {
    /// Only for messages.
    pub name: String,
    /// The sequence that it is.
    pub sequence: Option<Name>,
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
    /// What is in a JSON value. It becomes an [`Unnest`](Self::Unnest).
    Json(JsonRows),
    /// What a regular expression finds. It becomes an [`Unnest`](Self::Unnest).
    Pattern(PatternRows),
    /// The numbers of the items of an array. It becomes a [`Series`](Self::Series).
    Subscripts,
    /// What is on both sides of the first `=` in each text of an array. `pg_options_to_table`
    Options,
    /// `pg_partition_ancestors`, because no table has any.
    Nothing,
    /// The number of the row that others return, for `WITH ORDINALITY`.
    Position,
    /// The rows of a [`SubqueryKind::Table`](super::SubqueryKind::Table). It becomes a [`Field`](Self::Field) for each column.
    Rows,
    /// The values of this column in such rows.
    Field(usize),
}

/// What the functions with a regular expression return.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PatternRows {
    /// The groups of each match.
    Matches,
    /// What is between the matches.
    Parts,
    /// The same for a text instead of a regular expression.
    Texts,
}

/// What the functions that take JSON apart return.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JsonRows {
    Items,
    ItemTexts,
    Names,
    EachMember,
    EachText,
}

impl JsonRows {
    /// The names of its columns, if they are always the same.
    fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Items | Self::ItemTexts => &["value"],
            Self::Names => &[],
            Self::EachMember | Self::EachText => &["key", "value"],
        }
    }
}

impl Computed {
    /// A sequence as a table, as in `SELECT last_value FROM numbers`.
    pub fn of_sequence(sequence: &Sequence) -> Self {
        let columns = SEQUENCE_COLUMNS.iter().enumerate();
        let (columns, args) = columns
            .map(|(index, (name, ty))| {
                let args = [sequence.oid(), index as i64].map(|n| Expr::Const(Value::Int(n)));
                let call = CatalogFunction::SequenceColumn;
                let call = Expr::Catalog(call, args.into(), Known::default());
                (Column::new(name, *ty), call)
            })
            .unzip();
        Self {
            name: sequence.name.plain().into(),
            sequence: Some(sequence.name.clone()),
            columns,
            source: Source::Function {
                function: SetFunction::Unnest,
                args,
                is_numbered: false,
            },
        }
    }

    /// The rows of a query that uses columns of the tables before it. The value of this expression has them.
    pub fn of_query(name: String, columns: Vec<Column>, rows: Expr) -> Self {
        Self {
            name,
            sequence: None,
            columns,
            source: Source::Function {
                function: SetFunction::Rows,
                args: vec![rows],
                is_numbered: false,
            },
        }
    }

    /// The number of the subquery that has the rows, if this is [`of_query`](Self::of_query).
    pub fn query(&self) -> Option<usize> {
        match &self.source {
            Source::Function {
                function: SetFunction::Rows,
                args,
                ..
            } => match args[..] {
                [Expr::Subquery(index)] => Some(index),
                _ => None,
            },
            _ => None,
        }
    }

    /// Whether its name can also stand for its only column. For a query, that would be its row.
    pub fn is_function(&self) -> bool {
        matches!(self.source, Source::Function { function, .. } if function != SetFunction::Rows)
    }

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
        columns.push(OutputColumn::new(format!("column{}", index + 1), ty));
    }
    let rows = rows.into_iter().map(|row| {
        let row = row.into_iter().zip(&columns);
        let row = row.map(|(e, column)| binder.convert(e, column.ty, false));
        row.collect::<Result<Vec<_>, _>>()
    });
    let source = Source::Values(rows.collect::<Result<_, _>>()?);
    let relation = Relation::Computed(Arc::new(Computed {
        name: String::new(),
        sequence: None,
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

/// Resolves a function in FROM. `None` if it isn't one that returns rows. Also returns its name, and whether it uses columns
/// of the tables before it, which are in `scope`.
pub(super) fn plan_function(
    from: &TableFactor,
    scope: Scope,
    binder: &mut Binder,
) -> Result<Option<(Computed, String, bool)>, SqlError> {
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
        TableFactor::Function {
            lateral: true,
            name,
            args,
            with_ordinality,
            alias,
        } => {
            // Such a function can use the tables before it anyway.
            let plain = TableFactor::Table {
                name: name.clone(),
                alias: alias.clone(),
                args: Some(ast::TableFunctionArgs {
                    args: args.clone(),
                    settings: None,
                }),
                with_hints: Vec::new(),
                version: None,
                with_ordinality: *with_ordinality,
                partitions: Vec::new(),
                json_path: None,
                sample: None,
                index_directives: Vec::new(),
                inheritance: None,
            };
            return plan_function(&plain, scope, binder);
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
    let needs_rows =
        args.iter().any(|e| !e.expr.columns().is_empty()) || binder.has_dependent(before);
    let known = match function {
        SetFunction::Json(function) => function.columns(),
        SetFunction::Options => &["option_name", "option_value"],
        _ => &[],
    };
    let (function, args, types) = binder.bind_set_function(&name, function, args)?;

    // A function with one column gives it the name of the table.
    let table = alias.as_ref().map(|alias| name_of(&alias.name));
    let own = match (&table, &types[..]) {
        (Some(table), [_]) => table,
        _ => &name,
    };
    let mut columns: Vec<_> = types.iter().map(|ty| Column::new(own, *ty)).collect();
    for (column, name) in columns.iter_mut().zip(known) {
        column.name = (*name).into();
    }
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
        sequence: None,
        columns,
        source: Source::Function {
            function,
            args,
            is_numbered,
        },
    };
    Ok(Some((computed, table, needs_rows)))
}
