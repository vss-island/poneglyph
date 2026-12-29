//! Resolves the names and types of expressions.
//!
//! String literals, nulls and parameters start without a type, and take the one that their
//! surroundings need. That is how `id = $1` or `id = '0194…'` compares UUIDs.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlparser::ast::{
    self, BinaryOperator, CastKind, DataType, ExactNumberInfo, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, ObjectName, TimezoneInfo, UnaryOperator,
};

use super::catalog::{Limit, Relation, Table};
use super::error::{SqlError, code};
use super::expr::{ArithOp, CompareOp, Expr, Function};
use super::plan::{Select, Subquery, SubqueryKind, Tables, plan_subquery};
use super::value::{Type, Value};

mod window;

pub(crate) use window::{
    Bound, FIRST_WINDOW, Frame, Units, Window, WindowCall, WindowFunction, WindowOrder,
    order_options,
};

/// An expression with its type, if it has one yet.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Typed {
    pub expr: Expr,
    pub ty: Option<Type>,
}

impl Typed {
    fn new(expr: Expr, ty: Type) -> Self {
        Self { expr, ty: Some(ty) }
    }

    fn is_identical(&self, other: &Self) -> bool {
        self.ty == other.ty && self.expr.is_identical(&other.expr)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Aggregate {
    pub kind: AggregateKind,
    /// `None` for `count(*)`.
    pub arg: Option<Expr>,
    /// Whether equal values count once.
    pub distinct: bool,
    /// The type of the result.
    pub ty: Type,
}

impl Aggregate {
    fn is_identical(&self, other: &Self) -> bool {
        let has_same_arg = match (&self.arg, &other.arg) {
            (Some(a), Some(b)) => a.is_identical(b),
            (a, b) => a.is_none() && b.is_none(),
        };
        self.kind == other.kind
            && self.distinct == other.distinct
            && self.ty == other.ty
            && has_same_arg
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum AggregateKind {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

/// The rows after `GROUP BY`: first the keys, then the results of the aggregates.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Grouping {
    pub keys: Vec<Typed>,
    pub aggregates: Vec<Aggregate>,
    /// The text of the keys with subqueries, and which ones they are. These can't be compared in another way.
    pub with_subqueries: Vec<(ast::Expr, usize)>,
}

/// The names that an expression can use.
#[derive(Clone, Default)]
pub(crate) struct Scope {
    /// What the commas in FROM separate.
    pub items: Vec<Item>,
    /// How many columns the merged ones have become so far.
    expanded: usize,
}

/// A merged column of full joins stands for one column of each table. So a short name can become
/// something long, and a long query with many of them would need more memory than there is.
const MAX_EXPANDED: usize = 100_000;

/// Tables that are joined with each other.
#[derive(Clone, Default)]
pub(crate) struct Item {
    pub tables: Vec<NamedTable>,
    /// The columns that `USING` has merged, the outermost join first.
    pub merged: Vec<Merged>,
}

#[derive(Clone)]
pub(crate) struct NamedTable {
    /// The name that qualifies columns, which is the alias if there is one.
    pub name: String,
    pub table: Relation,
    /// The position of the first column among those of all tables.
    pub first: usize,
}

/// Several columns with the same name that count as one.
#[derive(Clone)]
pub(crate) struct Merged {
    pub name: String,
    pub value: ast::Expr,
    /// The number of columns in `value`.
    pub size: usize,
    /// The positions of the columns that can only be reached with the name of their table.
    pub hidden: Vec<usize>,
}

impl Scope {
    pub fn new(items: Vec<Item>) -> Self {
        Self { items, expanded: 0 }
    }

    pub fn of(name: &str, table: &Arc<Table>) -> Self {
        Self::of_relation(name, Relation::Table(table.clone()))
    }

    pub fn of_relation(name: &str, table: Relation) -> Self {
        let table = NamedTable {
            name: name.into(),
            table,
            first: 0,
        };
        Self::new(vec![Item {
            tables: vec![table],
            merged: Vec::new(),
        }])
    }

    pub fn tables(&self) -> impl Iterator<Item = &NamedTable> {
        self.items.iter().flat_map(|item| &item.tables)
    }

    pub fn table(&self, name: &str) -> Option<&NamedTable> {
        self.tables().find(|t| t.name == name)
    }

    /// Finds what a name without a table stands for. That can be nothing.
    pub fn find(&self, name: &str) -> Result<Option<Found<'_>>, SqlError> {
        let mut found = self.items.iter().flat_map(|item| item.find(name));
        let first = found.next();
        if found.next().is_some() {
            return Err(ambiguous(name));
        }
        Ok(first)
    }
}

fn ambiguous(column: &str) -> SqlError {
    let message = format!("column reference \"{column}\" is ambiguous");
    SqlError::new(code::AMBIGUOUS, message)
}

pub(crate) enum Found<'a> {
    Merged(&'a Merged),
    /// A table and the position of the column in it.
    Column(&'a NamedTable, usize),
}

impl Item {
    pub fn is_hidden(&self, position: usize) -> bool {
        self.merged.iter().any(|m| m.hidden.contains(&position))
    }

    pub fn find(&self, name: &str) -> impl Iterator<Item = Found<'_>> {
        let merged = self.merged.iter().filter(move |m| m.name == name);
        let columns = self.tables.iter().flat_map(move |t| {
            let found = t.table.positions(name);
            let found = found.filter(|index| !self.is_hidden(t.first + index));
            found.map(move |index| Found::Column(t, index))
        });
        merged.map(Found::Merged).chain(columns)
    }
}

/// A query around the one that is being resolved.
pub(crate) struct Around {
    scope: Scope,
    grouping: Option<Grouping>,
    /// What the query directly within it needs from its rows. There, [`Expr::Outer`] stands for these.
    args: Vec<Typed>,
}

pub(crate) struct Binder<'a> {
    pub params: &'a mut Vec<Option<Type>>,
    /// The queries around this one whose columns it can use, the outermost first.
    pub around: &'a mut Vec<Around>,
    pub scope: Scope,
    /// Set while binding expressions that see groups instead of rows.
    pub grouping: Option<Grouping>,
    /// The tables that subqueries can use, or `None` if there can't be any subqueries.
    pub tables: Option<&'a Tables<'a>>,
    /// Those that were found so far.
    pub subqueries: Vec<Subquery>,
    /// Whether this only looks for an expression among those of GROUP BY.
    pub is_searching: bool,
    /// The window functions that were found so far, or `None` where there can't be any.
    pub windows: Option<Vec<WindowCall<Typed>>>,
    /// What the `WINDOW` clause defines, with everything that they take from each other.
    pub named_windows: Vec<(String, ast::WindowSpec)>,
}

pub(crate) fn name_of(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    }
}

/// Splits a name into an optional schema and the name itself.
pub(crate) fn split_name(name: &ObjectName) -> Result<(Option<String>, String), SqlError> {
    let parts: Option<Vec<_>> = name.0.iter().map(|p| p.as_ident().map(name_of)).collect();
    match parts.as_deref() {
        Some([name]) => Ok((None, name.clone())),
        Some([schema, name]) => Ok((Some(schema.clone()), name.clone())),
        _ => Err(SqlError::unsupported(format!("the name {name}"))),
    }
}

/// The names of the aggregate functions.
pub(crate) fn aggregate_kind(name: &ObjectName) -> Option<AggregateKind> {
    Some(match function_name(name)?.as_str() {
        "count" => AggregateKind::Count,
        "sum" => AggregateKind::Sum,
        "min" => AggregateKind::Min,
        "max" => AggregateKind::Max,
        "avg" => AggregateKind::Avg,
        _ => return None,
    })
}

fn function_name(name: &ObjectName) -> Option<String> {
    match split_name(name).ok()? {
        (None, name) => Some(name),
        (Some(schema), name) if schema == "pg_catalog" => Some(name),
        _ => None,
    }
}

impl<'a> Binder<'a> {
    pub fn new(
        params: &'a mut Vec<Option<Type>>,
        around: &'a mut Vec<Around>,
        scope: Scope,
        tables: Option<&'a Tables<'a>>,
    ) -> Self {
        Self {
            params,
            around,
            scope,
            grouping: None,
            tables,
            subqueries: Vec::new(),
            is_searching: false,
            windows: None,
            named_windows: Vec::new(),
        }
    }

    /// Binds an expression whose type is only needed for output, so text is good enough.
    pub fn bind_output(&mut self, ast: &ast::Expr) -> Result<(Expr, Type), SqlError> {
        let bound = self.bind(ast)?;
        let ty = bound.ty.unwrap_or(Type::Text);
        Ok((self.convert(bound, ty, false)?, ty))
    }

    pub fn bind_condition(&mut self, ast: &ast::Expr, clause: &str) -> Result<Expr, SqlError> {
        let bound = self.bind(ast)?;
        if let Some(ty) = bound.ty
            && ty != Type::Bool
        {
            let message = format!("argument of {clause} must be type boolean, not type {ty}");
            return Err(SqlError::new(code::TYPE_MISMATCH, message));
        }
        self.convert(bound, Type::Bool, false)
    }

    /// Converts to a type, if that is allowed without asking for it. Storing a value in a column
    /// allows more than using it in an expression.
    pub fn convert(&mut self, e: Typed, to: Type, assign: bool) -> Result<Expr, SqlError> {
        let Some(from) = e.ty else {
            return self.give_type(e.expr, to);
        };
        let rank = |ty| match ty {
            Type::Int2 => Some(0),
            Type::Int4 => Some(1),
            Type::Int8 => Some(2),
            Type::Numeric => Some(3),
            _ => None,
        };
        let allowed = match (rank(from), rank(to)) {
            _ if from == to => return Ok(e.expr),
            (Some(from), Some(to)) => assign || from < to,
            _ if (from, to) == (Type::Date, Type::Timestamptz) => true,
            _ if (from, to) == (Type::Timestamptz, Type::Date) => assign,
            _ => assign && to == Type::Text,
        };
        if !allowed {
            let message = format!("expected type {to}, but the expression has type {from}");
            return Err(SqlError::new(code::TYPE_MISMATCH, message)
                .hint("Write a cast, such as CAST(x AS type), if that is what you want."));
        }
        Ok(cast(e.expr, from, to))
    }

    /// Gives a type to a string literal, a null or a parameter.
    fn give_type(&mut self, expr: Expr, ty: Type) -> Result<Expr, SqlError> {
        match expr {
            Expr::Const(Value::Text(text)) => Ok(Expr::Const(Value::parse(&text, ty)?)),
            Expr::Param(index) => match self.params[index] {
                None => {
                    self.params[index] = Some(ty);
                    Ok(expr)
                }
                // Its type became known after this expression was bound.
                Some(known) => self.convert(Typed::new(expr, known), ty, false),
            },
            expr => Ok(expr),
        }
    }

    /// The type that fits all of these. `None` is for what has none yet, which can get any.
    pub fn common_type(
        types: impl IntoIterator<Item = Option<Type>>,
        what: &str,
    ) -> Result<Type, SqlError> {
        let mut common: Option<Type> = None;
        for ty in types.into_iter().flatten() {
            common = Some(match common {
                None => ty,
                Some(c) if c == ty => c,
                Some(c) if are_times(c, ty) => Type::Timestamptz,
                Some(c) if c.is_number() && ty.is_number() => {
                    let wider = [Type::Numeric, Type::Int8, Type::Int4]
                        .into_iter()
                        .find(|t| *t == c || *t == ty);
                    wider.unwrap_or(Type::Int2)
                }
                // These compare the values with each other.
                Some(c) if ["IN", "BETWEEN", "CASE/WHEN"].contains(&what) => {
                    return Err(no_operator("=", Some(c), Some(ty)));
                }
                Some(c) => {
                    let message = format!("{what} types {c} and {ty} cannot be matched");
                    return Err(SqlError::new(code::TYPE_MISMATCH, message));
                }
            });
        }
        Ok(common.unwrap_or(Type::Text))
    }

    /// Converts expressions to one type that fits all of them.
    pub fn unify(&mut self, list: Vec<Typed>, what: &str) -> Result<(Vec<Expr>, Type), SqlError> {
        let ty = Self::common_type(list.iter().map(|e| e.ty), what)?;
        let list = list.into_iter().map(|e| self.convert(e, ty, false));
        Ok((list.collect::<Result<_, _>>()?, ty))
    }

    /// Gives what has no type yet the type of the first expression. It is for expressions that are each
    /// compared with the first one, so that the types of the others don't matter: a date is compared
    /// with a day, even if another one of them is a time.
    fn type_as_first(&mut self, list: Vec<Typed>) -> Result<Vec<Typed>, SqlError> {
        let Some(ty) = list.first().and_then(|e| e.ty) else {
            return Ok(list);
        };
        let list = list.into_iter().map(|e| match e.ty {
            None => Ok(Typed::new(self.convert(e, ty, false)?, ty)),
            Some(_) => Ok(e),
        });
        list.collect()
    }

    /// Binds two expressions that are compared with each other.
    fn pair(&mut self, op: &str, a: Typed, b: Typed) -> Result<(Box<Expr>, Box<Expr>), SqlError> {
        if let (Some(x), Some(y)) = (a.ty, b.ty)
            && x != y
            && !(x.is_number() && y.is_number())
            && !are_times(x, y)
        {
            return Err(no_operator(op, Some(x), Some(y)));
        }
        let (list, _) = self.unify(vec![a, b], op)?;
        let [a, b] = <[Expr; 2]>::try_from(list).expect("two went in");
        Ok((Box::new(a), Box::new(b)))
    }

    pub fn bind(&mut self, ast: &ast::Expr) -> Result<Typed, SqlError> {
        if let Some(grouping) = &self.grouping {
            let mut keys = grouping.with_subqueries.iter();
            if let Some((_, index)) = keys.find(|(key, _)| key == ast) {
                let ty = grouping.keys[*index].ty;
                let expr = Expr::Column(*index);
                return Ok(Typed { expr, ty });
            }
        }
        if let Some(grouping) = self.grouping.take() {
            // An expression that is also in GROUP BY stands for that key.
            self.is_searching = true;
            let as_row = self.bind_row(ast);
            self.is_searching = false;
            let found = as_row
                .ok()
                .and_then(|e| grouping.keys.iter().position(|key| key.is_identical(&e)));
            let ty = found.and_then(|index| grouping.keys[index].ty);
            self.grouping = Some(grouping);
            if let (Some(index), Some(ty)) = (found, ty) {
                return Ok(Typed::new(Expr::Column(index), ty));
            }
        }
        self.bind_row(ast)
    }

    fn bind_row(&mut self, ast: &ast::Expr) -> Result<Typed, SqlError> {
        let boolean = |expr| Ok(Typed::new(expr, Type::Bool));
        let negate = |expr, negated| {
            if negated {
                Expr::Not(Box::new(expr))
            } else {
                expr
            }
        };
        match ast {
            ast::Expr::Nested(e) => self.bind(e),
            ast::Expr::Identifier(name) => self.bind_column(ast, None, name),
            ast::Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [table, name] => self.bind_column(ast, Some((None, table)), name),
                [schema, table, name] => self.bind_column(ast, Some((Some(schema), table)), name),
                _ => Err(SqlError::unsupported(ast)),
            },
            ast::Expr::Value(value) => self.bind_literal(&value.value),
            ast::Expr::TypedString(s) if !s.uses_odbc_syntax => {
                let text = s.value.value.clone().into_string();
                let text = text.ok_or_else(|| SqlError::unsupported(ast))?;
                let (ty, limit) = column_type(&s.data_type)?;
                if limit != Limit::None {
                    let what = format!("a literal of type {}", s.data_type);
                    return Err(SqlError::unsupported(what));
                }
                Ok(Typed::new(Expr::Const(Value::parse(&text, ty)?), ty))
            }
            ast::Expr::UnaryOp { op, expr } => match op {
                UnaryOperator::Not => {
                    let e = self.bind_condition(expr, "NOT")?;
                    boolean(Expr::Not(Box::new(e)))
                }
                UnaryOperator::Plus => {
                    let e = self.bind(expr)?;
                    if !e.ty.is_some_and(Type::is_number) {
                        let message = format!("operator does not exist: + {}", type_name(e.ty));
                        return Err(SqlError::new(code::NO_FUNCTION, message));
                    }
                    Ok(e)
                }
                UnaryOperator::Minus => {
                    let e = self.bind(expr)?;
                    let zero = Typed::new(Expr::Const(Value::Int(0)), Type::Int2);
                    let e = self.arith(ArithOp::Subtract, "-", zero, e)?;
                    Ok(fold(e))
                }
                _ => Err(SqlError::unsupported(format!("the operator {op}"))),
            },
            ast::Expr::BinaryOp { left, op, right } => self.bind_binary(left, op, right),
            ast::Expr::IsNull(e) | ast::Expr::IsNotNull(e) => {
                let (e, _) = self.bind_output(e)?;
                let negated = matches!(ast, ast::Expr::IsNotNull(_));
                boolean(negate(Expr::IsNull(Box::new(e)), negated))
            }
            ast::Expr::IsTrue(e)
            | ast::Expr::IsNotTrue(e)
            | ast::Expr::IsFalse(e)
            | ast::Expr::IsNotFalse(e) => {
                let e = Box::new(self.bind_condition(e, "IS TRUE")?);
                let wanted = matches!(ast, ast::Expr::IsTrue(_) | ast::Expr::IsNotTrue(_));
                let negated = matches!(ast, ast::Expr::IsNotTrue(_) | ast::Expr::IsNotFalse(_));
                let wanted = Box::new(Expr::Const(Value::Bool(wanted)));
                boolean(negate(Expr::IsSame(e, wanted), negated))
            }
            ast::Expr::IsDistinctFrom(a, b) | ast::Expr::IsNotDistinctFrom(a, b) => {
                let (a, b) = (self.bind(a)?, self.bind(b)?);
                let (a, b) = self.pair("=", a, b)?;
                let negated = matches!(ast, ast::Expr::IsDistinctFrom(..));
                boolean(negate(Expr::IsSame(a, b), negated))
            }
            ast::Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let value = self.bind(expr)?;
                let list = vec![value, self.bind(low)?, self.bind(high)?];
                let list = self.type_as_first(list)?;
                let (list, _) = self.unify(list, "BETWEEN")?;
                let [value, low, high] = <[Expr; 3]>::try_from(list)
                    .expect("three went in")
                    .map(Box::new);
                boolean(negate(Expr::Between(value, low, high), *negated))
            }
            ast::Expr::In {
                expr,
                target: ast::InTarget::List(list),
                negated,
                global: false,
            } => {
                let mut all = vec![self.bind(expr)?];
                for e in list {
                    all.push(self.bind(e)?);
                }
                let (mut all, _) = self.unify(all, "IN")?;
                let value = Box::new(all.remove(0));
                boolean(negate(Expr::In(value, all), *negated))
            }
            ast::Expr::Like {
                negated,
                any: false,
                expr,
                pattern,
                escape_char: None,
            }
            | ast::Expr::ILike {
                negated,
                any: false,
                expr,
                pattern,
                escape_char: None,
            } => {
                let (text, pattern) = (self.bind(expr)?, self.bind(pattern)?);
                if [text.ty, pattern.ty]
                    .iter()
                    .flatten()
                    .any(|t| *t != Type::Text)
                {
                    return Err(no_operator("LIKE", text.ty, pattern.ty));
                }
                let like = Expr::Like {
                    text: Box::new(self.convert(text, Type::Text, false)?),
                    pattern: Box::new(self.convert(pattern, Type::Text, false)?),
                    ignore_case: matches!(ast, ast::Expr::ILike { .. }),
                };
                boolean(negate(like, *negated))
            }
            ast::Expr::Cast {
                kind: CastKind::Cast | CastKind::DoubleColon,
                expr,
                data_type,
                format: None,
            } => {
                let (ty, limit) = column_type(data_type)?;
                if limit != Limit::None {
                    return Err(SqlError::unsupported(format!("a cast to {data_type}")));
                }
                let e = self.bind(expr)?;
                match e.ty {
                    None => Ok(Typed::new(self.give_type(e.expr, ty)?, ty)),
                    Some(from) if Value::can_cast(from, ty) => {
                        Ok(Typed::new(cast(e.expr, from, ty), ty))
                    }
                    Some(from) => {
                        let message = format!("cannot cast type {from} to {ty}");
                        Err(SqlError::new("42846", message))
                    }
                }
            }
            ast::Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                // With an operand, the first of these is the operand.
                let mut tests: Vec<Typed> = Vec::new();
                if let Some(operand) = operand {
                    tests.push(self.bind(operand)?);
                }
                let mut results = Vec::new();
                for when in conditions {
                    tests.push(match operand {
                        None => {
                            let e = self.bind_condition(&when.condition, "CASE/WHEN")?;
                            Typed::new(e, Type::Bool)
                        }
                        Some(_) => self.bind(&when.condition)?,
                    });
                    results.push(self.bind(&when.result)?);
                }
                results.push(match else_result {
                    Some(e) => self.bind(e)?,
                    None => null(),
                });
                let (mut results, ty) = self.unify(results, "CASE")?;
                let otherwise = Box::new(results.pop().expect("the else was just added"));
                if operand.is_some() {
                    tests = self.type_as_first(tests)?;
                }
                let (mut tests, _) = self.unify(tests, "CASE/WHEN")?;
                let operand = operand.as_ref().map(|_| Box::new(tests.remove(0)));
                let branches = tests.into_iter().zip(results).collect();
                let case = match operand {
                    None => Expr::Case(branches, otherwise),
                    Some(operand) => Expr::Switch(operand, branches, otherwise),
                };
                Ok(Typed::new(case, ty))
            }
            ast::Expr::Function(function) => self.bind_function(function),
            ast::Expr::Subquery(query) => {
                let (select, args) = self.plan_subquery(query)?;
                let [column] = &select.columns[..] else {
                    let message = "subquery must return only one column";
                    return Err(SqlError::new(code::SYNTAX, message));
                };
                let ty = column.ty;
                let index = self.add_subquery(select, SubqueryKind::Value, args);
                Ok(Typed::new(Expr::Subquery(index), ty))
            }
            ast::Expr::Exists { subquery, negated } => {
                let (mut select, args) = self.plan_subquery(subquery)?;
                // Nobody sees these. But with an OFFSET, `DISTINCT ON` can matter.
                if select.distinct_on == 0 {
                    select.output.clear();
                    select.columns.clear();
                    select.order.clear();
                }
                let index = self.add_subquery(select, SubqueryKind::Exists, args);
                boolean(negate(Expr::Subquery(index), *negated))
            }
            ast::Expr::In {
                expr,
                target: ast::InTarget::Subquery(query),
                negated,
                global: false,
            } => {
                let value = self.bind(expr)?;
                let (mut select, args) = self.plan_subquery(query)?;
                let [column] = &select.columns[..] else {
                    let message = match select.columns.len() {
                        0 => "subquery has too few columns",
                        _ => "subquery has too many columns",
                    };
                    return Err(SqlError::new(code::SYNTAX, message));
                };
                let column = Typed::new(select.output.remove(0), column.ty);
                let (value, column) = self.pair("=", value, column)?;
                select.output.push(*column);
                let index = self.add_subquery(select, SubqueryKind::Set, args);
                boolean(negate(Expr::InSubquery(value, index), *negated))
            }
            _ => Err(SqlError::unsupported(format!("the expression {ast}"))),
        }
    }

    /// Also returns what the query needs from the rows around it.
    fn plan_subquery(&mut self, query: &ast::Query) -> Result<(Select, Vec<Expr>), SqlError> {
        let Some(tables) = self.tables else {
            return Err(SqlError::unsupported("a subquery here"));
        };
        if self.is_searching {
            // Whatever comes of it is not used. Without this, every query within others would double the work.
            return Err(SqlError::unsupported("a subquery in GROUP BY"));
        }
        self.around.push(Around {
            scope: std::mem::take(&mut self.scope),
            grouping: self.grouping.take(),
            args: Vec::new(),
        });
        let select = plan_subquery(query, tables, self.params, self.around);
        let this = self.around.pop().expect("it was just pushed");
        self.scope = this.scope;
        self.grouping = this.grouping;
        let args = this.args.into_iter().map(|arg| arg.expr);
        Ok((select?, args.collect()))
    }

    /// Returns the number that stands for the subquery in expressions.
    fn add_subquery(&mut self, select: Select, kind: SubqueryKind, args: Vec<Expr>) -> usize {
        self.subqueries.push(Subquery { select, kind, args });
        self.subqueries.len() - 1
    }

    /// Whether one of the subqueries from this one on needs the row around it.
    pub fn has_dependent(&self, first: usize) -> bool {
        self.subqueries[first..].iter().any(Subquery::is_dependent)
    }

    /// The query around this one whose column a name stands for, if this one has nothing with that name. As
    /// in Postgres, that is the nearest one with such a table, or with such a column if no table is named.
    fn find_around(
        &self,
        table: Option<(Option<&str>, &str)>,
        name: &str,
    ) -> Result<Option<usize>, SqlError> {
        let has = |scope: &Scope| match table {
            Some((schema, table)) => Ok(find_table(scope, schema, table).is_some()),
            None => Ok::<_, SqlError>(scope.find(name)?.is_some()),
        };
        if has(&self.scope)? {
            return Ok(None);
        }
        for (index, around) in self.around.iter().enumerate().rev() {
            if has(&around.scope)? {
                return Ok(Some(index));
            }
        }
        Ok(None)
    }

    /// Resolves a column of the query around this one with that index.
    fn bind_around(&mut self, ast: &ast::Expr, index: usize) -> Result<Typed, SqlError> {
        let mut inner = self.around.split_off(index);
        let around = &mut inner[0];
        let mut binder = Binder::new(
            self.params,
            self.around,
            std::mem::take(&mut around.scope),
            None,
        );
        binder.grouping = around.grouping.take();
        let bound = binder.bind(ast);
        around.scope = binder.scope;
        around.grouping = binder.grouping;
        self.around.append(&mut inner);
        let mut bound = bound.map_err(|e| match &*e.code {
            code::GROUPING => {
                let message = format!("subquery uses ungrouped column \"{ast}\" from outer query");
                SqlError::new(code::GROUPING, message)
            }
            _ => e,
        })?;
        // Every query on the way hands it on to the one within.
        for around in &mut self.around[index..] {
            let known = around.args.iter().position(|arg| arg.is_identical(&bound));
            let ty = bound.ty;
            let arg = known.unwrap_or_else(|| {
                around.args.push(bound);
                around.args.len() - 1
            });
            let expr = Expr::Outer(arg);
            bound = Typed { expr, ty };
        }
        Ok(bound)
    }

    /// Finds a table by the name in front of a column, such as `accounts` or `public.accounts`.
    pub fn table(&self, schema: Option<&str>, name: &str) -> Result<&NamedTable, SqlError> {
        find_table(&self.scope, schema, name).ok_or_else(|| {
            let schema = schema.map(|s| format!("{s}.")).unwrap_or_default();
            let message = format!("missing FROM-clause entry for table \"{schema}{name}\"");
            SqlError::new(code::NO_TABLE, message)
        })
    }

    fn bind_column(
        &mut self,
        ast: &ast::Expr,
        table: Option<(Option<&Ident>, &Ident)>,
        name: &Ident,
    ) -> Result<Typed, SqlError> {
        let name = name_of(name);
        let table = table.map(|(schema, table)| (schema.map(name_of), name_of(table)));
        let table = table.as_ref().map(|(schema, t)| (schema.as_deref(), &**t));
        if let Some(index) = self.find_around(table, &name)? {
            return self.bind_around(ast, index);
        }
        let found = match table {
            Some((schema, table)) => {
                let table = self.table(schema, table)?;
                let mut found = table.table.positions(&name);
                let first = found.next();
                if found.next().is_some() {
                    return Err(ambiguous(&name));
                }
                drop(found);
                first.map(|index| Found::Column(table, index))
            }
            None => self.scope.find(&name)?,
        };
        if let Some(Found::Merged(merged)) = found {
            let (value, size) = (merged.value.clone(), merged.size);
            self.scope.expanded += size;
            if self.scope.expanded > MAX_EXPANDED {
                let message = format!("the query uses \"{name}\" of USING too often");
                return Err(SqlError::new(code::TOO_COMPLEX, message));
            }
            return self.bind(&value);
        }
        let Some(Found::Column(table, index)) = found else {
            let message = format!("column \"{name}\" does not exist");
            return Err(SqlError::new(code::NO_COLUMN, message));
        };
        if self.grouping.is_some() {
            let of = match &table.table {
                // Without a name of its own.
                Relation::Query(query) if table.name.starts_with('\0') => &query.name,
                _ => &table.name,
            };
            let message = format!(
                "column \"{of}.{}\" must appear in the GROUP BY clause or be used in an \
                 aggregate function",
                table.table.columns()[index].name
            );
            return Err(SqlError::new(code::GROUPING, message));
        }
        let ty = table.table.columns()[index].ty;
        Ok(Typed::new(Expr::Column(table.first + index), ty))
    }

    fn bind_literal(&mut self, value: &ast::Value) -> Result<Typed, SqlError> {
        Ok(match value {
            ast::Value::Null => null(),
            ast::Value::Boolean(b) => Typed::new(Expr::Const(Value::Bool(*b)), Type::Bool),
            ast::Value::Number(text, false) => {
                let integer = [Type::Int4, Type::Int8]
                    .into_iter()
                    .find_map(|ty| Some((Value::parse(text, ty).ok()?, ty)));
                let (value, ty) = match integer {
                    Some(found) => found,
                    None => (Value::parse(text, Type::Numeric)?, Type::Numeric),
                };
                Typed::new(Expr::Const(value), ty)
            }
            ast::Value::SingleQuotedString(text) | ast::Value::EscapedStringLiteral(text) => {
                Typed {
                    expr: Expr::Const(Value::parse(text, Type::Text)?),
                    ty: None,
                }
            }
            ast::Value::DollarQuotedString(s) => Typed {
                expr: Expr::Const(Value::parse(&s.value, Type::Text)?),
                ty: None,
            },
            ast::Value::Placeholder(name) => {
                let number = name.strip_prefix('$').and_then(|n| n.parse::<u16>().ok());
                let index = match number {
                    Some(n) if n > 0 => usize::from(n) - 1,
                    _ => {
                        let message = format!("there is no parameter {name}");
                        return Err(SqlError::new(code::NO_PARAMETER, message));
                    }
                };
                if self.params.len() <= index {
                    self.params.resize(index + 1, None);
                }
                Typed {
                    expr: Expr::Param(index),
                    ty: self.params[index],
                }
            }
            _ => return Err(SqlError::unsupported(format!("the literal {value}"))),
        })
    }

    fn bind_binary(
        &mut self,
        left: &ast::Expr,
        op: &BinaryOperator,
        right: &ast::Expr,
    ) -> Result<Typed, SqlError> {
        let compare = match op {
            BinaryOperator::And | BinaryOperator::Or => {
                let clause = op.to_string();
                let a = Box::new(self.bind_condition(left, &clause)?);
                let b = Box::new(self.bind_condition(right, &clause)?);
                let expr = match op {
                    BinaryOperator::And => Expr::And(a, b),
                    _ => Expr::Or(a, b),
                };
                return Ok(Typed::new(expr, Type::Bool));
            }
            BinaryOperator::Eq => Some(CompareOp::Equal),
            BinaryOperator::NotEq => Some(CompareOp::NotEqual),
            BinaryOperator::Lt => Some(CompareOp::Less),
            BinaryOperator::LtEq => Some(CompareOp::LessOrEqual),
            BinaryOperator::Gt => Some(CompareOp::Greater),
            BinaryOperator::GtEq => Some(CompareOp::GreaterOrEqual),
            _ => None,
        };
        let name = op.to_string();
        if let Some(compare) = compare {
            let (a, b) = (self.bind(left)?, self.bind(right)?);
            let (a, b) = self.pair(&name, a, b)?;
            return Ok(Typed::new(Expr::Compare(compare, a, b), Type::Bool));
        }
        let arith = match op {
            BinaryOperator::Plus => ArithOp::Add,
            BinaryOperator::Minus => ArithOp::Subtract,
            BinaryOperator::Multiply => ArithOp::Multiply,
            BinaryOperator::Divide => ArithOp::Divide,
            BinaryOperator::Modulo => ArithOp::Modulo,
            BinaryOperator::StringConcat => {
                let (a, b) = (self.bind(left)?, self.bind(right)?);
                if ![a.ty, b.ty]
                    .iter()
                    .any(|t| t.is_none_or(|t| t == Type::Text))
                {
                    return Err(no_operator(&name, a.ty, b.ty));
                }
                let args = vec![
                    self.convert(a, Type::Text, true)?,
                    self.convert(b, Type::Text, true)?,
                ];
                return Ok(Typed::new(Expr::Call(Function::Concat, args), Type::Text));
            }
            _ => return Err(SqlError::unsupported(format!("the operator {op}"))),
        };
        let (a, b) = (self.bind(left)?, self.bind(right)?);
        self.arith(arith, &name, a, b)
    }

    fn arith(&mut self, op: ArithOp, name: &str, a: Typed, b: Typed) -> Result<Typed, SqlError> {
        let types = (a.ty, b.ty);
        if [a.ty, b.ty].contains(&Some(Type::Date)) {
            return self.arith_with_date(op, name, a, b);
        }
        let known = a.ty.or(b.ty);
        if known.is_none() || [a.ty, b.ty].iter().flatten().any(|t| !t.is_number()) {
            return Err(no_operator(name, types.0, types.1));
        }
        let (list, ty) = self.unify(vec![a, b], name)?;
        let [a, b] = <[Expr; 2]>::try_from(list).expect("two went in");
        Ok(Typed::new(
            Expr::Arith(op, Box::new(a), Box::new(b), ty),
            ty,
        ))
    }

    /// Dates know days as whole numbers, so that there are only a few things to compute.
    fn arith_with_date(
        &mut self,
        op: ArithOp,
        name: &str,
        a: Typed,
        b: Typed,
    ) -> Result<Typed, SqlError> {
        let is_days = |ty| matches!(ty, Some(Type::Int2 | Type::Int4));
        let day = Some(Type::Date);
        let (function, args, ty) = match (op, a.ty, b.ty) {
            (ArithOp::Add, _, days) if a.ty == day && is_days(days) => (
                Function::AddDays,
                [(a, Type::Date), (b, Type::Int4)],
                Type::Date,
            ),
            (ArithOp::Add, days, _) if b.ty == day && is_days(days) => (
                Function::AddDays,
                [(b, Type::Date), (a, Type::Int4)],
                Type::Date,
            ),
            (ArithOp::Subtract, _, days) if a.ty == day && is_days(days) => {
                let args = [(a, Type::Date), (b, Type::Int4)];
                (Function::SubtractDays, args, Type::Date)
            }
            // What has no type yet is taken for a date too.
            (ArithOp::Subtract, Some(Type::Date) | None, Some(Type::Date) | None) => {
                let args = [(a, Type::Date), (b, Type::Date)];
                (Function::DaysBetween, args, Type::Int4)
            }
            (ArithOp::Add, _, None) | (ArithOp::Add, None, _) => {
                let (a, b) = (type_name(a.ty), type_name(b.ty));
                let message = format!("operator is not unique: {a} {name} {b}");
                return Err(SqlError::new(code::AMBIGUOUS_FUNCTION, message)
                    .hint("Write a cast to integer, such as CAST($1 AS integer)."));
            }
            _ => return Err(no_operator(name, a.ty, b.ty)),
        };
        let args = args.map(|(e, ty)| self.convert(e, ty, false));
        let args = args.into_iter().collect::<Result<_, _>>()?;
        Ok(Typed::new(Expr::Call(function, args), ty))
    }

    fn bind_function(&mut self, function: &ast::Function) -> Result<Typed, SqlError> {
        let plain = function.within_group.is_empty()
            && function.null_treatment.is_none()
            && !function.uses_odbc_syntax
            && matches!(function.parameters, FunctionArguments::None);
        let (args, distinct) = match &function.args {
            FunctionArguments::None => (&[][..], false),
            FunctionArguments::List(list) if list.clauses.is_empty() => {
                let distinct = list.duplicate_treatment == Some(ast::DuplicateTreatment::Distinct);
                (&list.args[..], distinct)
            }
            _ => return Err(SqlError::unsupported(format!("the call {function}"))),
        };
        if !plain {
            return Err(SqlError::unsupported(format!("the call {function}")));
        }
        let filter = function.filter.as_deref();
        if let Some(over) = &function.over {
            return self.bind_window_function(function, over, args, distinct);
        }
        if let Some(kind) = aggregate_kind(&function.name) {
            return self.bind_aggregate(kind, args, distinct, filter);
        }
        let only_for_aggregates = match (distinct, filter) {
            (true, _) => Some("DISTINCT"),
            (_, Some(_)) => Some("FILTER"),
            _ => None,
        };
        if let Some(what) = only_for_aggregates {
            let name = &function.name;
            let message = format!("{what} specified, but {name} is not an aggregate function");
            return Err(SqlError::new(code::WRONG_OBJECT, message));
        }
        let mut bound = Vec::new();
        for arg in args {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg else {
                return Err(SqlError::unsupported(format!("the call {function}")));
            };
            bound.push(self.bind(e)?);
        }
        let name = function_name(&function.name).unwrap_or_default();
        let count = bound.len();
        let types: Vec<_> = bound.iter().map(|e| type_name(e.ty)).collect();
        let no_function = || {
            let types = types.join(", ");
            let message = format!("function {}({types}) does not exist", function.name);
            SqlError::new(code::NO_FUNCTION, message)
        };
        let mut call = |bound: Vec<Typed>, f, types: &[Type], result| {
            let args = bound.into_iter().zip(types);
            let args = args.map(|(e, ty)| {
                self.convert(e, *ty, false).map_err(|e| match &*e.code {
                    code::TYPE_MISMATCH => no_function(),
                    _ => e,
                })
            });
            let args = args.collect::<Result<_, _>>()?;
            Ok(Typed::new(Expr::Call(f, args), result))
        };
        let text = |s: &str| {
            let value = Value::Text(s.into());
            Ok(Typed::new(Expr::Const(value), Type::Text))
        };
        match (name.as_str(), count) {
            ("now" | "current_timestamp" | "transaction_timestamp", 0) => {
                call(bound, Function::Now, &[], Type::Timestamptz)
            }
            ("current_date", 0) => {
                let now = Expr::Call(Function::Now, Vec::new());
                Ok(Typed::new(
                    cast(now, Type::Timestamptz, Type::Date),
                    Type::Date,
                ))
            }
            ("uuidv7", 0) => call(bound, Function::UuidV7, &[], Type::Uuid),
            ("gen_random_uuid" | "uuidv4", 0) => call(bound, Function::UuidV4, &[], Type::Uuid),
            ("uuidv7_beside", 1) => call(bound, Function::UuidV7Beside, &[Type::Uuid], Type::Uuid),
            ("lower", 1) => call(bound, Function::Lower, &[Type::Text], Type::Text),
            ("upper", 1) => call(bound, Function::Upper, &[Type::Text], Type::Text),
            ("length", 1) => call(bound, Function::Length, &[Type::Text], Type::Int4),
            ("abs", 1) if bound[0].ty.is_some_and(Type::is_number) => {
                let ty = bound[0].ty.expect("just checked");
                call(bound, Function::Abs(ty), &[ty], ty)
            }
            ("coalesce", 1..) => {
                let (list, ty) = self.unify(bound, "COALESCE")?;
                Ok(Typed::new(Expr::Coalesce(list), ty))
            }
            ("version", 0) => text(super::VERSION),
            ("current_database" | "current_catalog", 0) => text(super::catalog::DATABASE_NAME),
            ("current_schema", 0) => text("public"),
            ("current_user" | "session_user" | "user", 0) => text(super::USER),
            // There are no such locks. Connection pools call this before they use a connection again.
            ("pg_advisory_unlock_all", 0) => text(""),
            (name, _) if window::is_window_function(name) => {
                let message = format!("window function {name} requires an OVER clause");
                Err(SqlError::new(code::WRONG_OBJECT, message))
            }
            _ => Err(no_function()),
        }
    }

    /// Whether an expression has columns, but only of queries around this one. An aggregate of it belongs to
    /// one of those.
    fn is_of_rows_around(&self, e: &Expr) -> bool {
        let (mut has_own, mut has_outer) = (false, false);
        let mut look = |e: &Expr| {
            has_own |= !e.columns().is_empty();
            has_outer |= e.has(|e| matches!(e, Expr::Outer(_)));
        };
        look(e);
        for index in e.subqueries() {
            self.subqueries[index].args.iter().for_each(&mut look);
        }
        has_outer && !has_own
    }

    fn bind_aggregate(
        &mut self,
        kind: AggregateKind,
        args: &[FunctionArg],
        distinct: bool,
        filter: Option<&ast::Expr>,
    ) -> Result<Typed, SqlError> {
        // Inside the call, names mean rows again.
        let Some(mut grouping) = self.grouping.take() else {
            let message = "aggregate functions are not allowed here";
            return Err(SqlError::new(code::GROUPING, message));
        };
        let windows = self.windows.take();
        let aggregate = self.aggregate_of(kind, args, distinct, filter);
        self.windows = windows;
        let aggregate = aggregate.map_err(|e| match &*e.code {
            code::WINDOWING if filter.is_none() => {
                let message = "aggregate function calls cannot contain window function calls";
                SqlError::new(code::GROUPING, message)
            }
            _ => e,
        });
        let aggregate = aggregate.and_then(|(aggregate, _)| {
            if let Some(e) = &aggregate.arg
                && self.is_of_rows_around(e)
            {
                return Err(SqlError::unsupported(
                    "an aggregate function of the rows of the query around it",
                ));
            }
            Ok(aggregate)
        });
        let result = aggregate.map(|aggregate| {
            let known = grouping
                .aggregates
                .iter()
                .position(|a| a.is_identical(&aggregate));
            let index = known.unwrap_or(grouping.aggregates.len());
            let ty = aggregate.ty;
            if known.is_none() {
                grouping.aggregates.push(aggregate);
            }
            Typed::new(Expr::Column(grouping.keys.len() + index), ty)
        });
        self.grouping = Some(grouping);
        result
    }

    /// Resolves what is in the parentheses of an aggregate function, and in `FILTER` behind it. Also returns the type
    /// of its argument.
    fn aggregate_of(
        &mut self,
        kind: AggregateKind,
        args: &[FunctionArg],
        distinct: bool,
        filter: Option<&ast::Expr>,
    ) -> Result<(Aggregate, Option<Type>), SqlError> {
        let arg = match args {
            [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
                if kind == AggregateKind::Count && !distinct =>
            {
                None
            }
            [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] if distinct => {
                return Err(SqlError::new(
                    code::SYNTAX,
                    "DISTINCT needs an expression, not *",
                ));
            }
            [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))] => Some(self.bind_output(e)?),
            _ => {
                let message = "an aggregate function takes one argument";
                return Err(SqlError::new(code::NO_FUNCTION, message));
            }
        };
        let arg_ty = arg.as_ref().map(|(_, ty)| *ty);
        let ty = match (kind, arg_ty) {
            (AggregateKind::Count, _) => Type::Int8,
            (AggregateKind::Sum, Some(Type::Int2 | Type::Int4)) => Type::Int8,
            (AggregateKind::Sum | AggregateKind::Avg, Some(ty)) if ty.is_number() => Type::Numeric,
            (AggregateKind::Min | AggregateKind::Max, Some(ty)) => ty,
            _ => {
                let name = format!("{kind:?}").to_lowercase();
                let message = format!("function {name}({}) does not exist", type_name(arg_ty));
                return Err(SqlError::new(code::NO_FUNCTION, message));
            }
        };
        let is_best = matches!(kind, AggregateKind::Min | AggregateKind::Max);
        let (mut arg, mut arg_ty) = match arg {
            // Sums are computed in the type of the result.
            Some((e, from)) if matches!(kind, AggregateKind::Sum | AggregateKind::Avg) => {
                (Some(cast(e, from, ty)), Some(ty))
            }
            other => (other.map(|(e, _)| e), arg_ty),
        };
        if let Some(filter) = filter {
            // No aggregate function counts nulls.
            let value = arg.unwrap_or(Expr::Const(Value::Bool(true)));
            let condition = self.bind_condition(filter, "FILTER")?;
            let null = Box::new(Expr::Const(Value::Null));
            arg = Some(Expr::Case(vec![(condition, value)], null));
            arg_ty = arg_ty.or(Some(Type::Bool));
        }
        let aggregate = Aggregate {
            kind,
            arg,
            distinct: distinct && !is_best, // Equal values don't matter for these.
            ty,
        };
        Ok((aggregate, arg_ty))
    }
}

/// Finds a table by the name in front of a column.
fn find_table<'s>(scope: &'s Scope, schema: Option<&str>, name: &str) -> Option<&'s NamedTable> {
    let found = scope.table(name);
    found.filter(|t| schema.is_none_or(|s| s == t.table.schema()))
}

fn null() -> Typed {
    Typed {
        expr: Expr::Const(Value::Null),
        ty: None,
    }
}

fn cast(expr: Expr, from: Type, to: Type) -> Expr {
    if from == to {
        return expr;
    }
    let cast = Expr::Cast(Box::new(expr), from, to);
    fold(Typed::new(cast, to)).expr
}

/// Computes an expression made of literals, such as `-5`. An error is left for when it runs.
fn fold(e: Typed) -> Typed {
    let literal = match &e.expr {
        Expr::Cast(a, ..) => matches!(**a, Expr::Const(_)),
        Expr::Arith(_, a, b, _) => {
            matches!((&**a, &**b), (Expr::Const(_), Expr::Const(_)))
        }
        _ => false,
    };
    if literal && let Some(Ok(value)) = e.expr.constant() {
        return Typed {
            expr: Expr::Const(value),
            ..e
        };
    }
    e
}

fn type_name(ty: Option<Type>) -> &'static str {
    ty.map_or("unknown", Type::name)
}

/// Whether these are a date and a time. They are compared as times.
fn are_times(a: Type, b: Type) -> bool {
    matches!(
        (a, b),
        (Type::Date, Type::Timestamptz) | (Type::Timestamptz, Type::Date)
    )
}

fn no_operator(op: &str, a: Option<Type>, b: Option<Type>) -> SqlError {
    let (a, b) = (type_name(a), type_name(b));
    let message = format!("operator does not exist: {a} {op} {b}");
    SqlError::new(code::NO_FUNCTION, message)
}

/// The type that a type name in SQL stands for.
pub(crate) fn column_type(ty: &DataType) -> Result<(Type, Limit), SqlError> {
    let digits = |info: &ExactNumberInfo| {
        let (precision, scale) = match *info {
            ExactNumberInfo::None => return Ok(Limit::None),
            ExactNumberInfo::Precision(p) => (p, 0),
            ExactNumberInfo::PrecisionAndScale(p, s) => (p, s),
        };
        match (u32::try_from(precision), u32::try_from(scale)) {
            (Ok(p @ 1..=1_000), Ok(s)) if s <= p => Ok(Limit::Digits(p, s)),
            _ => Err(SqlError::new(
                code::INVALID_PARAMETER,
                format!("{ty} must have a precision from 1 to 1000 and a scale up to it"),
            )),
        }
    };
    Ok(match ty {
        DataType::Bool | DataType::Boolean => (Type::Bool, Limit::None),
        DataType::SmallInt(None) | DataType::Int2(None) => (Type::Int2, Limit::None),
        DataType::Int(None) | DataType::Integer(None) | DataType::Int4(None) => {
            (Type::Int4, Limit::None)
        }
        DataType::BigInt(None) | DataType::Int8(None) => (Type::Int8, Limit::None),
        DataType::Numeric(info) | DataType::Decimal(info) | DataType::Dec(info) => {
            (Type::Numeric, digits(info)?)
        }
        DataType::Text => (Type::Text, Limit::None),
        DataType::Varchar(length) | DataType::CharacterVarying(length) => {
            let limit = match length {
                None => Limit::None,
                Some(ast::CharacterLength::IntegerLength { length, unit: None })
                    if (1..=10_485_760).contains(length) =>
                {
                    Limit::Length(*length as u32)
                }
                Some(_) => return Err(SqlError::unsupported(format!("type {ty}"))),
            };
            (Type::Text, limit)
        }
        DataType::Uuid => (Type::Uuid, Limit::None),
        DataType::Timestamp(None, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz) => {
            (Type::Timestamptz, Limit::None)
        }
        DataType::Date => (Type::Date, Limit::None),
        DataType::Real
        | DataType::Float(_)
        | DataType::Float4
        | DataType::Float8
        | DataType::Double(_)
        | DataType::DoublePrecision => {
            return Err(SqlError::unsupported(format!("type {ty}"))
                .hint("Use numeric, which stores decimal numbers exactly."));
        }
        DataType::Timestamp(..) => {
            return Err(SqlError::unsupported(format!("type {ty}"))
                .hint("Use timestamptz, which stores a moment in time."));
        }
        _ => {
            return Err(SqlError::unsupported(format!("type {ty}")).hint(
                "The types are boolean, smallint, integer, bigint, numeric, text, varchar, uuid, \
                 timestamptz and date.",
            ));
        }
    })
}

#[cfg(test)]
mod tests;
