//! Resolves the names and types of expressions.
//!
//! String literals, nulls and parameters start without a type, and take the one that their
//! surroundings need. That is how `id = $1` or `id = '0194…'` compares UUIDs.

use std::iter;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlparser::ast::{
    self, BinaryOperator, CastKind, DataType, ExactNumberInfo, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, ObjectName, TimezoneInfo, UnaryOperator,
};

use super::advisory::{LockCall, LockFunction};
use super::catalog::{Column, Limit, Relation, Table};
use super::enums::Types;
use super::error::{SqlError, code};
use super::expr::{ArithOp, CompareOp, Expr, Function, JsonForm};
use super::float::{Double, Real};
use super::functions::{Float, OPERATORS, Ordered, Pure, SIGNATURES, Signature, Statistic};
use super::interval::{Fields, Interval};
use super::plan::{
    Computed, JsonRows, OutputColumn, PatternRows, Select, SetFunction, Subquery, SubqueryKind,
    Tables, plan_subquery,
};
use super::settings::is_fixed;
use super::system::{CatalogFunction, Known, Privilege, SizeOf, type_named};
use super::value::{Named, Type, Value};
use super::view::name_of_gone;

mod rows;
mod statistics;
mod window;

use statistics::no_function_of;

pub(super) use rows::items_of;

pub(crate) use window::{
    Bound, FIRST_WINDOW, Frame, Units, Window, WindowCall, WindowFunction, WindowOrder,
    order_options,
};

/// An expression with its type, if it has one yet.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Typed {
    pub expr: Expr,
    pub ty: Option<Type>,
    /// Whether it is known to be a `varchar`. The type of one is [`Type::Text`], and only a comparison with a `char(n)`
    /// treats them differently.
    pub is_varchar: bool,
}

impl Typed {
    pub(super) fn new(expr: Expr, ty: Type) -> Self {
        Self::maybe(expr, Some(ty))
    }

    pub(super) fn maybe(expr: Expr, ty: Option<Type>) -> Self {
        Self {
            expr,
            ty,
            is_varchar: false,
        }
    }

    /// For what works with any text.
    fn into_text(mut self) -> Self {
        self.ty = self.ty.map(Type::without_length);
        self
    }

    pub fn is_identical(&self, other: &Self) -> bool {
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
    /// For a function that puts its values together.
    pub listing: Option<ListPlan>,
    /// The type of the result.
    pub ty: Type,
}

/// What `array_agg` and `string_agg` need to know about each row besides the value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct ListPlan {
    /// The order of the values. The two flags are whether it is descending, and whether nulls come first. With
    /// DISTINCT, that is always the order of the value itself, and the expression means nothing.
    pub order: Vec<(Expr, bool, bool)>,
    /// What `string_agg` puts before the value, unless it is the first one.
    pub delimiter: Option<Expr>,
    /// Which rows count. The others have it in their argument, but here a null can count too.
    pub filter: Option<Expr>,
}

impl Aggregate {
    /// Whether one can stand for the other.
    fn is_identical(&self, other: &Self) -> bool {
        let (mut a, mut b) = (self.clone(), other.clone());
        // Equal ones have equally many expressions.
        self == other
            && a.exprs().zip(b.exprs()).all(|(a, b)| a.is_identical(b))
            && !self.all_exprs().any(|e| e.has(Expr::is_random))
    }

    /// Every expression that it computes for a row, to look at.
    pub fn all_exprs(&self) -> impl Iterator<Item = &Expr> {
        let of_list = self.listing.iter().flat_map(|list| {
            let order = list.order.iter().map(|(e, _, _)| e);
            order.chain(&list.delimiter).chain(&list.filter)
        });
        self.arg.iter().chain(of_list)
    }

    /// The same, to change them.
    pub fn exprs(&mut self) -> impl Iterator<Item = &mut Expr> {
        let of_list = self.listing.iter_mut().flat_map(|list| {
            let order = list.order.iter_mut().map(|(e, _, _)| e);
            order.chain(&mut list.delimiter).chain(&mut list.filter)
        });
        self.arg.iter_mut().chain(of_list)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum AggregateKind {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    /// `array_agg` and `string_agg`, see [`ListPlan`].
    List,
}

/// The aggregate functions by their names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AggregateName {
    Of(AggregateKind),
    /// These two are the smallest and the largest value.
    BoolAnd,
    BoolOr,
    ArrayAgg,
    StringAgg,
    /// `json_agg`, or `jsonb_agg` if it is true.
    JsonAgg(bool),
    /// `json_object_agg`
    JsonObjectAgg(bool),
    /// Made of others, see [`statistics`]. This is the name that was used.
    Statistic(&'static str, Statistic),
    /// `bit_and` and the like.
    Bits(ArithOp),
    /// With `WITHIN GROUP`.
    Ordered(Ordered),
    /// Which one it is isn't said, so it is the smallest.
    AnyValue,
}

impl AggregateName {
    fn name(self) -> &'static str {
        match self {
            Self::Of(kind) => match kind {
                AggregateKind::Count => "count",
                AggregateKind::Sum => "sum",
                AggregateKind::Min => "min",
                AggregateKind::Max => "max",
                AggregateKind::Avg => "avg",
                AggregateKind::List => unreachable!("it has two other names"),
            },
            Self::BoolAnd => "bool_and",
            Self::BoolOr => "bool_or",
            Self::ArrayAgg => "array_agg",
            Self::StringAgg => "string_agg",
            Self::JsonAgg(false) => "json_agg",
            Self::JsonAgg(true) => "jsonb_agg",
            Self::JsonObjectAgg(false) => "json_object_agg",
            Self::JsonObjectAgg(true) => "jsonb_object_agg",
            Self::Statistic(name, _) => name,
            Self::Bits(ArithOp::BitAnd) => "bit_and",
            Self::Bits(ArithOp::BitOr) => "bit_or",
            Self::Bits(_) => "bit_xor",
            Self::Ordered(ordered) => ordered.name(),
            Self::AnyValue => "any_value",
        }
    }
}

/// The rows after `GROUP BY`: first the keys, then the results of the aggregates.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Grouping {
    pub keys: Vec<Typed>,
    /// See [`GroupPlan::sets`](super::plan::GroupPlan::sets).
    pub sets: Vec<Vec<usize>>,
    pub aggregates: Vec<Aggregate>,
    /// The text of the keys with subqueries, and which ones they are. These can't be compared in another way.
    pub with_subqueries: Vec<(ast::Expr, usize)>,
}

impl Grouping {
    /// Returns the column with the result of this aggregate, which others may have used before.
    fn add(&mut self, aggregate: Aggregate) -> Typed {
        let is_it = |known: &Aggregate| known.is_identical(&aggregate);
        let known = self.aggregates.iter().position(is_it);
        let index = known.unwrap_or(self.aggregates.len());
        let ty = aggregate.ty;
        if known.is_none() {
            self.aggregates.push(aggregate);
        }
        Typed::new(Expr::Column(self.keys.len() + index), ty)
    }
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
    /// The schema that can be in front of that. There is none for an alias.
    pub schema: Option<String>,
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
        let has_alias = !matches!(&table, Relation::Table(t) if t.name.plain() == name);
        let table = NamedTable {
            name: name.into(),
            schema: (!has_alias).then(|| table.schema().into()),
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

    /// Whether it is a column with text of a system table, such as `typname`.
    fn is_system_name(&self, e: &Typed) -> bool {
        let Expr::Column(index) = e.expr else {
            return false;
        };
        e.ty == Some(Type::Text)
            && self.tables().any(|t| {
                matches!(t.table, Relation::Schema(_))
                    && (t.first..t.first + t.table.columns().len()).contains(&index)
            })
    }

    pub fn table(&self, name: &str) -> Option<&NamedTable> {
        self.tables().find(|t| t.name == name)
    }

    /// The column of a function in FROM that returns one, by the name of the function.
    fn value_of(&self, name: &str) -> Option<Found<'_>> {
        let table = self.table(name)?;
        let is_function = matches!(&table.table, Relation::Computed(c) if c.is_function());
        (is_function && table.table.columns().len() == 1).then_some(Found::Column(table, 0))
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
    /// The types that somebody has made.
    pub types: &'a Types,
    /// Those that were found so far.
    pub subqueries: Vec<Subquery>,
    /// Whether this only looks for an expression among those of GROUP BY.
    pub is_searching: bool,
    /// Whether something depends on which labels an enum has, although it looks like a constant.
    pub lists_labels: bool,
    /// The window functions that were found so far, or `None` where there can't be any.
    pub windows: Option<Vec<WindowCall<Typed>>>,
    /// The functions that return rows in the output, or `None` where there can't be any.
    pub sets: Option<Vec<SetCall<Typed>>>,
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
pub(crate) fn aggregate_name(name: &ObjectName) -> Option<AggregateName> {
    Some(match function_name(name)?.as_str() {
        "count" => AggregateName::Of(AggregateKind::Count),
        "sum" => AggregateName::Of(AggregateKind::Sum),
        "min" => AggregateName::Of(AggregateKind::Min),
        "max" => AggregateName::Of(AggregateKind::Max),
        "avg" => AggregateName::Of(AggregateKind::Avg),
        "bool_and" | "every" => AggregateName::BoolAnd,
        "bool_or" => AggregateName::BoolOr,
        "array_agg" => AggregateName::ArrayAgg,
        "string_agg" => AggregateName::StringAgg,
        "json_agg" => AggregateName::JsonAgg(false),
        "jsonb_agg" => AggregateName::JsonAgg(true),
        "json_object_agg" => AggregateName::JsonObjectAgg(false),
        "jsonb_object_agg" => AggregateName::JsonObjectAgg(true),
        "bit_and" => AggregateName::Bits(ArithOp::BitAnd),
        "bit_or" => AggregateName::Bits(ArithOp::BitOr),
        "bit_xor" => AggregateName::Bits(ArithOp::BitXor),
        "any_value" => AggregateName::AnyValue,
        name => {
            if let Some((name, statistic)) = Statistic::named(name) {
                AggregateName::Statistic(name, statistic)
            } else {
                AggregateName::Ordered(Ordered::named(name)?)
            }
        }
    })
}

pub(crate) fn function_name(name: &ObjectName) -> Option<String> {
    match split_name(name).ok()? {
        (None, name) => Some(name),
        (Some(schema), name) if schema == "pg_catalog" => Some(name),
        _ => None,
    }
}

fn name_of_role(function: CatalogFunction) -> Typed {
    Typed::new(
        Expr::Catalog(function, Vec::new(), Known::default()),
        Type::Text,
    )
}

/// Whether the first argument is the name of a setting that is always the same.
fn names_fixed_setting(args: &[Typed]) -> bool {
    matches!(&args[0].expr, Expr::Const(Value::Text(name)) if is_fixed(&name.to_lowercase()))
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
            types: tables.map_or(Types::none(), |tables| tables.types),
            subqueries: Vec::new(),
            is_searching: false,
            lists_labels: false,
            windows: None,
            sets: None,
            named_windows: Vec::new(),
        }
    }

    /// Binds an expression whose type is only needed for output, so text is good enough.
    pub fn bind_output(&mut self, ast: &ast::Expr) -> Result<(Expr, Type), SqlError> {
        let bound = self.bind(ast)?;
        let ty = bound.ty.unwrap_or(Type::Text);
        Ok((self.convert(bound, ty, false)?, ty))
    }

    /// Binds an expression of `GROUP BY` or `RETURNING`. The type is always known afterwards.
    pub fn bind_key(&mut self, ast: &ast::Expr) -> Result<Typed, SqlError> {
        let bound = self.bind(ast)?;
        let (ty, is_varchar) = (bound.ty.unwrap_or(Type::Text), bound.is_varchar);
        Ok(Typed {
            expr: self.convert(bound, ty, false)?,
            ty: Some(ty),
            is_varchar,
        })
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
        if from == to {
            return Ok(e.expr);
        }
        if !converts(from, to, assign) {
            let message = format!("expected type {to}, but the expression has type {from}");
            return Err(SqlError::new(code::TYPE_MISMATCH, message)
                .hint("Write a cast, such as CAST(x AS type), if that is what you want."));
        }
        Ok(cast(e.expr, from, to))
    }

    /// Gives a type to a string literal, a null or a parameter.
    fn give_type(&mut self, expr: Expr, ty: Type) -> Result<Expr, SqlError> {
        match expr {
            Expr::Const(Value::Text(_)) if matches!(ty, Type::Named(_)) => {
                Ok(cast(expr, Type::Text, ty))
            }
            Expr::Const(Value::Text(text)) => Ok(Expr::Const(Value::parse(&text, ty)?)),
            // The client sends a name, or the number as text.
            Expr::Param(index) if self.params[index].is_none() && matches!(ty, Type::Named(_)) => {
                self.params[index] = Some(Type::Text);
                Ok(cast(expr, Type::Text, ty))
            }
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
        let types: Vec<_> = types.into_iter().collect();
        // There are no operators for a `real` and another number.
        let has_operator = match what {
            "IN" => types.len() == 2,
            "BETWEEN" | "CASE/WHEN" => true,
            what => !what.starts_with(char::is_alphabetic),
        };
        let mut common: Option<Type> = None;
        for ty in types.iter().copied().flatten() {
            common = Some(match common {
                None => ty,
                Some(c) if c == ty => c,
                Some(c) if c.is_moment() && ty.is_moment() => wider_moment(c, ty),
                Some(c) if are_oids(c, ty) => Type::Oid,
                Some(Type::Char(a)) if let Type::Char(b) = ty => Type::Char(match a.min(b) {
                    0 => 0,
                    _ => a.max(b),
                }),
                Some(c) if c.is_text() && ty.is_text() => Type::Text,
                Some(c) if c.is_number() && ty.is_number() => {
                    let sizes = [
                        Type::Double,
                        Type::Real,
                        Type::Numeric,
                        Type::Int8,
                        Type::Int4,
                    ];
                    let wider = sizes.into_iter().find(|t| *t == c || *t == ty);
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
        let is_mixed = || types.iter().flatten().any(|ty| *ty != Type::Real);
        Ok(match common {
            Some(Type::Real) if has_operator && is_mixed() => Type::Double,
            common => common.unwrap_or(Type::Text),
        })
    }

    /// Converts expressions to one type that fits all of them.
    pub fn unify(&mut self, list: Vec<Typed>, what: &str) -> Result<(Vec<Expr>, Type), SqlError> {
        let ty = Self::common_type(list.iter().map(|e| e.ty), what)?;
        let list = list.into_iter().map(|e| self.convert(e, ty, false));
        Ok((list.collect::<Result<_, _>>()?, ty))
    }

    /// Does [`Self::unify`] for a value, which is the first one, and a list where `IN` looks for it.
    fn unify_with_list(&mut self, all: Vec<Typed>) -> Result<Vec<Expr>, SqlError> {
        let all = without_spaces(all);
        let own = all[0].clone();
        let (mut all, ty) = self.unify(all, "IN")?;
        check_comparable("=", ty)?;
        // The list has the type that fits all, but the value is then compared with it like any other number.
        if ty == Type::Real && own.ty.is_some_and(|own| own != ty) {
            let list = all.drain(1..);
            let list: Vec<_> = list.map(|e| cast(e, Type::Real, Type::Double)).collect();
            all = vec![self.convert(own, Type::Double, false)?];
            all.extend(list);
        }
        Ok(all)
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
    pub fn pair(
        &mut self,
        op: &str,
        a: Typed,
        b: Typed,
    ) -> Result<(Box<Expr>, Box<Expr>), SqlError> {
        if let (Some(x), Some(y)) = (a.ty, b.ty)
            && !are_comparable(x, y)
        {
            return Err(no_operator(op, Some(x), Some(y)));
        }
        if let Some(ty) = a.ty.or(b.ty) {
            check_comparable(op, ty)?;
        }
        let (list, _) = self.unify(without_spaces(vec![a, b]), op)?;
        let [a, b] = <[Expr; 2]>::try_from(list).expect("two went in");
        Ok((Box::new(a), Box::new(b)))
    }

    pub fn bind(&mut self, ast: &ast::Expr) -> Result<Typed, SqlError> {
        if let Some(grouping) = &self.grouping {
            let mut keys = grouping.with_subqueries.iter();
            if let Some((_, index)) = keys.find(|(key, _)| key == ast) {
                return Ok(Typed {
                    expr: Expr::Column(*index),
                    ..grouping.keys[*index].clone()
                });
            }
        }
        if let Some(grouping) = self.grouping.take() {
            // An expression that is also in GROUP BY stands for that key.
            self.is_searching = true;
            // No key has one of these.
            let sets = self.sets.take();
            let as_row = self.bind_row(ast);
            self.sets = sets;
            self.is_searching = false;
            // The key can be a `varchar`, and this the same as a `text`.
            let is_varchar = as_row.as_ref().is_ok_and(|e| e.is_varchar);
            let found = as_row
                .ok()
                .and_then(|e| grouping.keys.iter().position(|key| key.is_identical(&e)));
            let found = found.map(|index| (Expr::Column(index), &grouping.keys[index]));
            let found = found.filter(|(_, key)| key.ty.is_some());
            let found = found.map(|(expr, key)| Typed {
                expr,
                ty: key.ty,
                is_varchar,
            });
            self.grouping = Some(grouping);
            if let Some(found) = found {
                return Ok(found);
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
        if let Some(e) = self.bind_about_rows(ast)? {
            return boolean(e);
        }
        match ast {
            ast::Expr::Nested(e) => self.bind(e),
            // Unlike `current_user`, the parser takes these for columns.
            ast::Expr::Identifier(name)
                if name.quote_style.is_none()
                    && name.value.eq_ignore_ascii_case("current_role") =>
            {
                Ok(name_of_role(CatalogFunction::CurrentUser))
            }
            ast::Expr::Identifier(name)
                if name.quote_style.is_none()
                    && name.value.eq_ignore_ascii_case("current_schema") =>
            {
                Ok(name_of_role(CatalogFunction::CurrentSchema))
            }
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
                let (ty, limit) = column_type(&s.data_type, self.types)?;
                if limit != Limit::None {
                    let what = format!("a literal of type {}", s.data_type);
                    return Err(SqlError::unsupported(what));
                }
                let literal = Expr::Const(Value::Text(text));
                Ok(Typed::new(self.give_type(literal, ty)?, ty))
            }
            ast::Expr::Interval(literal) => {
                let refusal = || SqlError::unsupported(ast);
                let ast::Expr::Value(text) = &*literal.value else {
                    return Err(
                        refusal().hint("Multiply an interval, such as n * INTERVAL '1 day'.")
                    );
                };
                let text = text.value.clone().into_string().ok_or_else(refusal)?;
                let fields = match &literal.leading_field {
                    None => None,
                    Some(first) => {
                        let last = literal.last_field.as_ref();
                        Some(Fields::new(first, last).ok_or_else(refusal)?)
                    }
                };
                let value = Value::Interval(Interval::parse(&text, fields)?);
                // For seconds alone, the parser takes it for the number of digits before the decimal point.
                let digits = literal.fractional_seconds_precision;
                let digits = digits.or(literal.leading_precision);
                let value = Limit::of_seconds(digits).fit(value)?;
                Ok(Typed::new(Expr::Const(value), Type::Interval))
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
                    // Taken from 0, a 0 would not become -0.
                    let minus_one = match e.ty {
                        Some(Type::Real) => Some(Value::Real(Real(-1.0))),
                        Some(Type::Double) => Some(Value::Double(Double(-1.0))),
                        Some(Type::Interval) => Some(Value::Interval(Interval::default())),
                        _ => None,
                    };
                    if let (Some(n), Some(ty)) = (minus_one, e.ty) {
                        let op = match ty {
                            Type::Interval => ArithOp::Subtract,
                            _ => ArithOp::Multiply,
                        };
                        let n = Typed::new(Expr::Const(n), ty);
                        let e = self.arith(op, "-", n, e)?;
                        return Ok(fold(e));
                    }
                    let zero = Typed::new(Expr::Const(Value::Int(0)), Type::Int2);
                    let e = self.arith(ArithOp::Subtract, "-", zero, e)?;
                    Ok(fold(e))
                }
                UnaryOperator::BitwiseNot => {
                    let e = self.bind(expr)?;
                    if e.ty.is_none() {
                        let message = "operator is not unique: ~ unknown";
                        return Err(SqlError::new(code::AMBIGUOUS_FUNCTION, message));
                    }
                    let ones = Typed::new(Expr::Const(Value::Int(-1)), Type::Int2);
                    self.arith(ArithOp::BitXor, "~", e, ones)
                }
                UnaryOperator::PGSquareRoot | UnaryOperator::PGCubeRoot | UnaryOperator::PGAbs => {
                    let e = self.bind(expr)?;
                    let no_operator = || {
                        let message = format!("operator does not exist: {op} {}", type_name(e.ty));
                        SqlError::new(code::NO_FUNCTION, message)
                    };
                    let Some(ty) = e.ty.filter(|ty| ty.is_number()) else {
                        return Err(no_operator());
                    };
                    let (function, ty) = match op {
                        UnaryOperator::PGAbs => (Function::Abs(ty), ty),
                        UnaryOperator::PGSquareRoot => (Function::Pure(Pure::Sqrt), Type::Double),
                        _ => (Function::Pure(Pure::Float(Float::CubeRoot)), Type::Double),
                    };
                    let e = self.convert(e, ty, false)?;
                    Ok(Typed::new(Expr::Call(function, vec![e]), ty))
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
                let mut list = self.type_as_first(list)?;
                if needs_pairs(&mut list) {
                    let [value, low, high] = <[Typed; 3]>::try_from(list).expect("three went in");
                    let (a, low) = self.pair(">=", value.clone(), low)?;
                    let (b, high) = self.pair("<=", value, high)?;
                    let low = Expr::Compare(CompareOp::GreaterOrEqual, a, low);
                    let high = Expr::Compare(CompareOp::LessOrEqual, b, high);
                    let both = Expr::And(low.into(), high.into());
                    return Ok(Typed::new(negate(both, *negated), Type::Bool));
                }
                let (list, ty) = self.unify(without_spaces(list), "BETWEEN")?;
                check_comparable(">=", ty)?;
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
                if all[0].is_varchar && needs_pairs(&mut all) {
                    let value = all.remove(0);
                    let (chars, others): (Vec<_>, Vec<_>) = all.into_iter().partition(is_char);
                    let mut is_in = |list: Vec<Typed>| {
                        let all = [value.clone()].into_iter().chain(list).collect();
                        let mut all = self.unify_with_list(all)?;
                        Ok::<_, SqlError>(Box::new(Expr::In(Box::new(all.remove(0)), all)))
                    };
                    let either = Expr::Or(is_in(chars)?, is_in(others)?);
                    return Ok(Typed::new(negate(either, *negated), Type::Bool));
                }
                let mut all = self.unify_with_list(all)?;
                let value = Box::new(all.remove(0));
                boolean(negate(Expr::In(value, all), *negated))
            }
            ast::Expr::Like {
                negated,
                any: false,
                expr,
                pattern,
                escape_char,
            }
            | ast::Expr::ILike {
                negated,
                any: false,
                expr,
                pattern,
                escape_char,
            } => {
                let (text, mut pattern) = self.pair_of_texts("LIKE", expr, pattern)?;
                if let Some(escape) = escape_char {
                    let escape = self.bind(escape)?;
                    let args = vec![*pattern, self.convert(escape, Type::Text, false)?];
                    pattern = Box::new(Expr::Call(Function::LikeEscape, args));
                }
                let like = Expr::Like {
                    text,
                    pattern,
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
                let (ty, limit) = column_type(data_type, self.types)?;
                let mut inner = &**expr;
                while let ast::Expr::Nested(e) = inner {
                    inner = e;
                }
                if let (ast::Expr::Array(array), Some(element)) = (inner, ty.element()) {
                    // The items are converted, so there can be none, or some of different types.
                    let items = array.elem.iter().map(|e| {
                        let e = self.bind(e)?;
                        self.cast(e, element)
                    });
                    let items = items.collect::<Result<_, _>>()?;
                    let mut e = Expr::Array(items);
                    if limit != Limit::None {
                        e = Expr::Call(Function::Fit(limit), vec![e]);
                    }
                    return Ok(Typed::new(e, ty));
                }
                let e = self.bind(expr)?;
                let mut e = self.cast(e, ty)?;
                if limit != Limit::None {
                    e = Expr::Call(Function::Fit(limit), vec![e]);
                }
                let is_varchar = matches!(
                    data_type,
                    DataType::Varchar(_) | DataType::CharacterVarying(_)
                );
                Ok(Typed {
                    expr: e,
                    ty: Some(ty),
                    is_varchar,
                })
            }
            ast::Expr::Extract { field, expr, .. } => {
                let field = field.to_string();
                let field = field.trim_matches(['\'', '"']);
                let e = self.bind(expr)?;
                let field = Typed::new(Expr::Const(Value::Text(field.into())), Type::Text);
                let ty = type_name(e.ty);
                let call = self.bind_pure("extract", &[field, e])?;
                call.ok_or_else(|| {
                    let message =
                        format!("function pg_catalog.extract(unknown, {ty}) does not exist");
                    SqlError::new(code::NO_FUNCTION, message)
                })
            }
            ast::Expr::Ceil { expr, field } | ast::Expr::Floor { expr, field } => {
                let is_plain = matches!(
                    field,
                    ast::CeilFloorKind::DateTimeField(ast::DateTimeField::NoDateTime)
                );
                if !is_plain {
                    return Err(SqlError::unsupported(ast));
                }
                let name = match ast {
                    ast::Expr::Ceil { .. } => "ceil",
                    _ => "floor",
                };
                self.bind_special(name, &[expr])
            }
            ast::Expr::Position { expr, r#in } => self.bind_special("position", &[r#in, expr]),
            ast::Expr::Substring {
                expr,
                substring_from,
                substring_for,
                shorthand,
                ..
            } => {
                let one = ast::Expr::value(ast::Value::Number("1".into(), false));
                let mut args = vec![&**expr];
                args.push(substring_from.as_deref().unwrap_or(&one));
                args.extend(substring_for.as_deref());
                let name = if *shorthand { "substr" } else { "substring" };
                self.bind_special(name, &args)
            }
            ast::Expr::Trim {
                trim_where,
                trim_what,
                expr,
                trim_characters,
            } => {
                let name = match trim_where {
                    None | Some(ast::TrimWhereField::Both) => "btrim",
                    Some(ast::TrimWhereField::Leading) => "ltrim",
                    Some(ast::TrimWhereField::Trailing) => "rtrim",
                };
                let mut args = vec![&**expr];
                args.extend(trim_what.as_deref());
                args.extend(trim_characters.iter().flatten());
                self.bind_special(name, &args)
            }
            ast::Expr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                let mut args = vec![&**expr, &**overlay_what, &**overlay_from];
                args.extend(overlay_for.as_deref());
                self.bind_special("overlay", &args)
            }
            ast::Expr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char,
            } => {
                let (text, pattern) = self.pair_of_texts("SIMILAR TO", expr, pattern)?;
                let mut args = vec![*pattern];
                if let Some(escape) = escape_char {
                    let escape = self.bind(escape)?;
                    args.push(self.convert(escape, Type::Text, false)?);
                }
                let matches = Expr::Matches {
                    text,
                    pattern: Expr::Call(Function::Pure(Pure::Similar), args).into(),
                    ignore_case: false,
                };
                boolean(negate(matches, *negated))
            }
            ast::Expr::AtTimeZone {
                timestamp,
                time_zone,
            } => self.bind_special("timezone", &[time_zone, timestamp]),
            // Text is sorted by its bytes, whatever the name for that is.
            ast::Expr::Collate { expr, collation } => {
                let is_known = matches!(
                    function_name(collation).as_deref(),
                    Some("default" | "C" | "POSIX" | "ucs_basic")
                );
                if !is_known {
                    return Err(SqlError::unsupported(format!("the collation {collation}")));
                }
                let e = self.bind(expr)?;
                match e.ty {
                    None => Ok(e),
                    Some(ty) if ty.is_text() => Ok(e),
                    Some(ty) => {
                        let message = format!("collations are not supported by type {ty}");
                        Err(SqlError::new(code::TYPE_MISMATCH, message))
                    }
                }
            }
            ast::Expr::Array(array) if array.named => {
                if array.elem.is_empty() {
                    let message = "cannot determine type of empty array";
                    return Err(SqlError::new("42P18", message)
                        .hint("Write a cast to its type, such as ARRAY[]::integer[]."));
                }
                let items = array.elem.iter().map(|e| self.bind(e));
                let items = items.collect::<Result<_, _>>()?;
                let (items, ty) = self.unify(items, "ARRAY")?;
                Ok(Typed::new(Expr::Array(items), array_of(ty)?))
            }
            ast::Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } => self.bind_quantified(left, compare_op, right, false),
            ast::Expr::AllOp {
                left,
                compare_op,
                right,
            } => self.bind_quantified(left, compare_op, right, true),
            ast::Expr::CompoundFieldAccess { root, access_chain } => {
                let unsupported = || SqlError::unsupported(format!("the expression {ast}"));
                let is_item =
                    |part: &ast::AccessExpr| matches!(part, ast::AccessExpr::Subscript(_));
                let first = access_chain.iter().position(is_item);
                let (names, items) = access_chain.split_at(first.ok_or_else(unsupported)?);
                let array = if names.is_empty() {
                    self.bind(root)?
                } else {
                    let name = name_with_dots(root, names).ok_or_else(unsupported)?;
                    self.bind(&ast::Expr::CompoundIdentifier(name))?
                };
                if array.ty == Some(Type::Jsonb) {
                    let (path, _) = self.bind_json_path(items)?;
                    let path = Typed::new(Expr::Array(path), Type::TEXTS);
                    return self.bind_operator("#>", array, path);
                }
                let [ast::AccessExpr::Subscript(subscript)] = items else {
                    return Err(match array.ty.and_then(Type::element) {
                        Some(_) => unsupported(),
                        None => no_subscripts(array.ty),
                    });
                };
                let index = match subscript {
                    ast::Subscript::Index { index } => index,
                    ast::Subscript::Slice {
                        lower_bound,
                        upper_bound,
                        stride: None,
                    } if matches!(array.ty, Some(Type::Array(_))) => {
                        let mut args = vec![array.expr];
                        let ends = [(lower_bound, 1), (upper_bound, i32::MAX.into())];
                        for (bound, end) in ends {
                            args.push(match bound {
                                None => Expr::Const(Value::Int(end)),
                                Some(e) => {
                                    let e = self.bind(e)?;
                                    self.convert(e, Type::Int4, true)?
                                }
                            });
                        }
                        let ty = array.ty.expect("it is an array");
                        return Ok(Typed::new(Expr::Call(Function::Slice, args), ty));
                    }
                    ast::Subscript::Slice { .. } if array.ty.and_then(Type::element).is_some() => {
                        return Err(unsupported());
                    }
                    ast::Subscript::Slice { .. } => return Err(no_subscripts(array.ty)),
                };
                let Some(element) = array.ty.and_then(Type::element) else {
                    if !self.scope.is_system_name(&array) {
                        return Err(no_subscripts(array.ty));
                    }
                    // Names in the system tables of Postgres are arrays of 64 letters that begin with 0.
                    let index = self.bind(index)?;
                    let index = plus(self.convert(index, Type::Int4, true)?, 1, Type::Int8);
                    let [first, last] = [1, 64].map(|n| Expr::Const(Value::Int(n)));
                    let is_there =
                        Expr::Between(index.clone().into(), first.clone().into(), last.into());
                    let letter = Expr::Call(
                        Function::Pure(Pure::Substring),
                        vec![array.expr, index, first],
                    );
                    // The cast leaves out what isn't one byte.
                    let letter = cast(letter, Type::Text, Type::Letter);
                    let letter = Expr::Case(vec![(is_there, letter)], null().expr.into());
                    return Ok(Typed::new(letter, Type::Letter));
                };
                let index = self.bind(index)?;
                let mut index = self.convert(index, Type::Int4, true)?;
                if matches!(array.ty, Some(Type::Vector(_))) {
                    // The largest index fits only into the next type.
                    index = plus(index, 1, Type::Int8);
                }
                let item = Expr::Call(Function::Item, vec![array.expr, index]);
                Ok(Typed::new(item, element))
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
                refuse_sets(&results, "CASE")?;
                refuse_sets(&tests, "CASE")?;
                let (mut results, ty) = self.unify(results, "CASE")?;
                let otherwise = Box::new(results.pop().expect("the else was just added"));
                if operand.is_some() {
                    tests = self.type_as_first(tests)?;
                    if needs_pairs(&mut tests) {
                        let operand = tests.remove(0);
                        let same = tests.into_iter().map(|test| {
                            let (a, b) = self.pair("=", operand.clone(), test)?;
                            Ok(Expr::Compare(CompareOp::Equal, a, b))
                        });
                        let same = same.collect::<Result<Vec<_>, SqlError>>()?;
                        let branches = same.into_iter().zip(results).collect();
                        return Ok(Typed::new(Expr::Case(branches, otherwise), ty));
                    }
                }
                let (mut tests, compared) = self.unify(without_spaces(tests), "CASE/WHEN")?;
                check_comparable("=", compared)?;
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
                let found = self.bind_in_subquery(expr, query)?;
                boolean(negate(found, *negated))
            }
            _ => Err(SqlError::unsupported(format!("the expression {ast}"))),
        }
    }

    fn bind_in_subquery(
        &mut self,
        value: &ast::Expr,
        query: &ast::Query,
    ) -> Result<Expr, SqlError> {
        let value = self.bind(value)?;
        let (mut select, args) = self.plan_subquery(query)?;
        let ty = only_column(&select)?;
        let column = Typed::new(select.output.remove(0), ty);
        let (value, column) = self.pair("=", value, column)?;
        select.output.push(*column);
        let index = self.add_subquery(select, SubqueryKind::Set, args);
        Ok(Expr::InSubquery(value, index))
    }

    /// `ARRAY(SELECT …)`. Returns an expression for the array, and the type of its items.
    fn bind_array_of(&mut self, query: &ast::Query) -> Result<(Expr, Type), SqlError> {
        let (select, args) = self.plan_subquery(query)?;
        let ty = only_column(&select)?;
        array_of(ty)?;
        let index = self.add_subquery(select, SubqueryKind::Array, args);
        Ok((Expr::Subquery(index), ty))
    }

    /// `value op ANY (…)` or `value op ALL (…)`, with an array or a query.
    fn bind_quantified(
        &mut self,
        value: &ast::Expr,
        op: &BinaryOperator,
        array: &ast::Expr,
        is_all: bool,
    ) -> Result<Typed, SqlError> {
        let compare = compare_op(op);
        let of_patterns = pattern_op(op, is_all);
        if compare.is_none() && of_patterns.is_none() {
            let what = if is_all { "ALL" } else { "ANY" };
            return Err(SqlError::unsupported(format!("{op} {what}")));
        }
        if let ast::Expr::Subquery(query) = array
            && let (Some(CompareOp::Equal), false) | (Some(CompareOp::NotEqual), true) =
                (compare, is_all)
        {
            let found = self.bind_in_subquery(value, query)?;
            let found = if is_all {
                Expr::Not(Box::new(found))
            } else {
                found
            };
            return Ok(Typed::new(found, Type::Bool));
        }
        let value = self.bind(value)?;
        let (array, element) = match array {
            ast::Expr::Subquery(query) => self.bind_array_of(query)?,
            array => {
                let array = self.bind(array)?;
                let ty = match array.ty {
                    // It gets the type that fits the value.
                    None => array_of(value.ty.unwrap_or(Type::Text))?,
                    Some(ty) => ty,
                };
                let Some(element) = ty.element() else {
                    let message = "op ANY/ALL (array) requires array on right side";
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                };
                (self.convert(array, ty, false)?, element)
            }
        };
        let (a, b) = (value.ty.unwrap_or(element), element);
        let Some(compare) = compare else {
            let function = of_patterns.expect("it is one of both");
            // The text can have spaces at its end, as for a single pattern.
            let value = with_spaces(value);
            if value.ty.is_some_and(|ty| ty != Type::Text) || element != Type::Text {
                return Err(no_operator(&op.to_string(), Some(a), Some(b)));
            }
            let args = vec![self.convert(value, Type::Text, false)?, array];
            return Ok(Typed::new(Expr::Call(function, args), Type::Bool));
        };
        if !are_comparable(a, b) {
            return Err(no_operator(&op.to_string(), Some(a), Some(b)));
        }
        let ty = Self::common_type([Some(a), Some(b)], "=")?;
        let quantified = Expr::Quantified {
            op: compare,
            is_all,
            value: Box::new(self.convert(value, ty, false)?),
            array: Box::new(cast(array, array_of(element)?, array_of(ty)?)),
        };
        Ok(Typed::new(quantified, Type::Bool))
    }

    /// Converts to a type as a cast does.
    fn cast(&mut self, e: Typed, to: Type) -> Result<Expr, SqlError> {
        match e.ty {
            None => self.give_type(e.expr, to),
            Some(from) if Value::can_cast(from, to) => Ok(cast(e.expr, from, to)),
            Some(from) => {
                let message = format!("cannot cast type {from} to {to}");
                Err(SqlError::new("42846", message))
            }
        }
    }

    /// Binds a text and the pattern that it is compared with.
    fn pair_of_texts(
        &mut self,
        op: &str,
        text: &ast::Expr,
        pattern: &ast::Expr,
    ) -> Result<(Box<Expr>, Box<Expr>), SqlError> {
        // The pattern sees the spaces at the end of the text, but has none itself.
        let (text, pattern) = (with_spaces(self.bind(text)?), self.bind(pattern)?);
        let pattern = pattern.into_text();
        let mut types = [text.ty, pattern.ty].into_iter().flatten();
        if types.any(|ty| ty != Type::Text) {
            return Err(no_operator(op, text.ty, pattern.ty));
        }
        Ok((
            Box::new(self.convert(text, Type::Text, false)?),
            Box::new(self.convert(pattern, Type::Text, false)?),
        ))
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

    /// Resolves a query after `LATERAL`. `before` has the tables that it can use. Also returns an expression with its rows, see
    /// [`SubqueryKind::Table`], if it does that or if `by_row` is set.
    pub fn bind_lateral(
        &mut self,
        query: &ast::Query,
        before: Scope,
        by_row: bool,
    ) -> Result<(Select, Option<Expr>), SqlError> {
        self.scope = before;
        let (mut select, args) = self.plan_subquery(query)?;
        // What it needs can also all be from queries further out.
        let further = args.iter().map(|arg| match arg {
            Expr::Outer(index) => Some(*index),
            _ => None,
        });
        let further = further.collect::<Option<Vec<_>>>();
        if let Some(further) = further.filter(|_| !by_row) {
            select.renumber_outer(&further);
            return Ok((select, None));
        }
        if select.columns.is_empty() {
            return Err(SqlError::unsupported(
                "a query without columns after LATERAL",
            ));
        }
        let index = self.add_subquery(select.clone(), SubqueryKind::Table, args);
        Ok((select, Some(Expr::Subquery(index))))
    }

    /// Lets a query after `LATERAL` leave out the rows for which `on` isn't true, a condition on the tables before it and on its
    /// own columns, the first of which is `first`. Returns the condition if that isn't such a query.
    pub fn filter_lateral(
        &mut self,
        lateral: &Computed,
        mut on: Expr,
        first: usize,
    ) -> Result<Option<Expr>, SqlError> {
        let Some(index) = lateral.query() else {
            return Ok(Some(on));
        };
        if on == Expr::Const(Value::Bool(true)) {
            return Ok(None);
        }
        let mut args = std::mem::take(&mut self.subqueries[index].args);
        let mut select = self.subqueries[index].select.clone().within("query")?;
        // For the query, all but its own columns is around it.
        let mut enter = |e: &mut Expr| match e {
            Expr::Column(column) if *column >= first => *column -= first,
            Expr::Column(_) | Expr::Outer(_) => {
                let known = args.iter().position(|arg| arg == e);
                let place = known.unwrap_or_else(|| {
                    args.push(e.clone());
                    args.len() - 1
                });
                *e = Expr::Outer(place);
            }
            _ => {}
        };
        on.visit(&mut enter);
        select.filter = Some(on);
        select.take_subqueries(&self.subqueries);
        for subquery in &mut select.subqueries {
            // Within the query, it would run for each row.
            if !subquery.is_dependent() && subquery.select.is_random() {
                let what = "a subquery with random() or nextval() in the ON of LEFT JOIN LATERAL";
                return Err(SqlError::unsupported(what));
            }
            subquery.args.iter_mut().for_each(|e| e.visit(&mut enter));
        }
        self.subqueries[index].select = select;
        self.subqueries[index].args = args;
        Ok(None)
    }

    /// Binds a query whose only row has the new values of so many columns.
    ///
    /// It runs once for all of them. So its result is one array with the texts of the values, which give back
    /// the same values.
    pub fn bind_row_of(&mut self, query: &ast::Query) -> Result<Vec<Typed>, SqlError> {
        let (mut select, args) = self.plan_subquery(query)?;
        let types: Vec<_> = select.columns.iter().map(|column| column.ty).collect();
        // Those can name a column of the result.
        if !select.order.is_empty() {
            select = select.within("row")?;
        }
        let texts = select.output.drain(..).zip(&types);
        let texts = texts.map(|(value, ty)| cast(value, *ty, Type::Text));
        let row = Expr::Array(texts.collect());
        select.output.push(row);
        select.columns = vec![OutputColumn::new("row", array_of(Type::Text)?)];
        let index = self.add_subquery(select, SubqueryKind::Value, args);
        let value = |(i, ty): (usize, Type)| {
            let place = Expr::Const(Value::Int(i as i64 + 1));
            let text = Expr::Call(Function::Item, vec![Expr::Subquery(index), place]);
            Typed::new(cast(text, Type::Text, ty), ty)
        };
        Ok(types.into_iter().enumerate().map(value).collect())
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
            Some((schema, table)) => Ok(find_table(scope, schema, table)?.is_some()),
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

    /// The table with this name, which can also be one of a query around this one.
    pub fn table_around(&self, schema: Option<&str>, name: &str) -> Result<&NamedTable, SqlError> {
        if find_table(&self.scope, schema, name)?.is_none() {
            for around in self.around.iter().rev() {
                if let Some(table) = find_table(&around.scope, schema, name)? {
                    return Ok(table);
                }
            }
        }
        table_of(&self.scope, schema, name)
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
            let (ty, is_varchar) = (bound.ty, bound.is_varchar);
            let arg = known.unwrap_or_else(|| {
                around.args.push(bound);
                around.args.len() - 1
            });
            let expr = Expr::Outer(arg);
            bound = Typed {
                expr,
                ty,
                is_varchar,
            };
        }
        Ok(bound)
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
                let table = table_of(&self.scope, schema, table)?;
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
        let found = match (found, table) {
            (None, None) => self.scope.value_of(&name),
            (found, _) => found,
        };
        let Some(Found::Column(table, index)) = found else {
            let message = format!("column \"{name}\" does not exist");
            return Err(SqlError::new(code::NO_COLUMN, message));
        };
        if let Some(gone) = name_of_gone(&table.table.columns()[index].name) {
            let message = format!("a view uses the column \"{gone}\"");
            return Err(SqlError::new(code::NO_COLUMN, message));
        }
        if let Some(grouping) = &mut self.grouping {
            let column = Expr::Column(table.first + index);
            if let Relation::Table(of) = &table.table
                && let Some(key) = of.visible_key()
                && key.iter().all(|part| {
                    let part = Expr::Column(table.first + part);
                    let place = grouping.keys.iter().position(|key| key.expr == part);
                    place.is_some_and(|key| grouping.sets.iter().all(|set| set.contains(&key)))
                })
            {
                // All rows of a group have the same row of this table, so it has one value there.
                let of = &of.columns[index];
                let value = grouping.add(Aggregate {
                    kind: AggregateKind::Min,
                    arg: Some(column),
                    distinct: false,
                    listing: None,
                    ty: of.ty,
                });
                return Ok(Typed {
                    is_varchar: is_varchar(of),
                    ..value
                });
            }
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
        let column = &table.table.columns()[index];
        Ok(Typed {
            expr: Expr::Column(table.first + index),
            ty: Some(column.ty),
            is_varchar: is_varchar(column),
        })
    }

    fn bind_literal(&mut self, value: &ast::Value) -> Result<Typed, SqlError> {
        Ok(match value {
            ast::Value::Null => null(),
            ast::Value::Boolean(b) => Typed::new(Expr::Const(Value::Bool(*b)), Type::Bool),
            ast::Value::Number(text, false) => {
                let (value, ty) = Value::of_number(text)?;
                Typed::new(Expr::Const(value), ty)
            }
            ast::Value::SingleQuotedString(text) | ast::Value::EscapedStringLiteral(text) => {
                Typed::maybe(Expr::Const(Value::parse(text, Type::Text)?), None)
            }
            ast::Value::DollarQuotedString(s) => {
                Typed::maybe(Expr::Const(Value::parse(&s.value, Type::Text)?), None)
            }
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
                Typed::maybe(Expr::Param(index), self.params[index])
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
        let name = op.to_string();
        match op {
            BinaryOperator::And | BinaryOperator::Or => {
                let a = Box::new(self.bind_condition(left, &name)?);
                let b = Box::new(self.bind_condition(right, &name)?);
                let expr = match op {
                    BinaryOperator::And => Expr::And(a, b),
                    _ => Expr::Or(a, b),
                };
                return Ok(Typed::new(expr, Type::Bool));
            }
            BinaryOperator::PGCustomBinaryOperator(names) => {
                let op = named_operator(names);
                let op = op.ok_or_else(|| SqlError::unsupported(format!("the operator {name}")))?;
                return self.bind_binary(left, &op, right);
            }
            // This is how Postgres writes LIKE in the definitions that it shows.
            BinaryOperator::PGLikeMatch
            | BinaryOperator::PGILikeMatch
            | BinaryOperator::PGNotLikeMatch
            | BinaryOperator::PGNotILikeMatch => {
                let (text, pattern) = self.pair_of_texts(&name, left, right)?;
                let like = Expr::Like {
                    text,
                    pattern,
                    ignore_case: name.ends_with('*'),
                };
                let like = match name.starts_with('!') {
                    true => Expr::Not(Box::new(like)),
                    false => like,
                };
                return Ok(Typed::new(like, Type::Bool));
            }
            BinaryOperator::PGRegexMatch
            | BinaryOperator::PGRegexIMatch
            | BinaryOperator::PGRegexNotMatch
            | BinaryOperator::PGRegexNotIMatch => {
                let (text, pattern) = self.pair_of_texts(&name, left, right)?;
                let matches = Expr::Matches {
                    text,
                    pattern,
                    ignore_case: name.ends_with('*'),
                };
                let matches = match name.starts_with('!') {
                    true => Expr::Not(Box::new(matches)),
                    false => matches,
                };
                return Ok(Typed::new(matches, Type::Bool));
            }
            BinaryOperator::PGStartsWith => {
                let args = [self.bind(left)?, self.bind(right)?];
                let call = self.bind_pure("starts_with", &args)?;
                return call.ok_or_else(|| no_operator(&name, args[0].ty, args[1].ty));
            }
            BinaryOperator::Overlaps => return self.bind_overlaps(left, right),
            _ => {}
        }
        if let Some(compare) = compare_op(op) {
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
            BinaryOperator::BitwiseAnd => ArithOp::BitAnd,
            BinaryOperator::BitwiseOr => ArithOp::BitOr,
            BinaryOperator::PGBitwiseXor => ArithOp::BitXor,
            BinaryOperator::PGExp => {
                let args = [self.bind(left)?, self.bind(right)?];
                let power = self.bind_pure("power", &args)?;
                return power.ok_or_else(|| no_operator(&name, args[0].ty, args[1].ty));
            }
            BinaryOperator::AtArrow | BinaryOperator::ArrowAt | BinaryOperator::PGOverlap => {
                let (a, b) = (self.bind(left)?, self.bind(right)?);
                let ty = a.ty.or(b.ty);
                let is_array = ty.is_some_and(|ty| ty.element().is_some());
                if !is_array || [a.ty, b.ty].iter().flatten().any(|own| Some(*own) != ty) {
                    return self.bind_operator(&name, a, b);
                }
                let (list, _) = self.unify(vec![a, b], &name)?;
                let [a, b] = <[Expr; 2]>::try_from(list).expect("two went in");
                let (function, args) = match op {
                    BinaryOperator::AtArrow => (Function::ArrayContains, vec![a, b]),
                    BinaryOperator::ArrowAt => (Function::ArrayContains, vec![b, a]),
                    _ => (Function::ArraysOverlap, vec![a, b]),
                };
                return Ok(Typed::new(Expr::Call(function, args), Type::Bool));
            }
            BinaryOperator::PGBitwiseShiftLeft
            | BinaryOperator::PGBitwiseShiftRight
            | BinaryOperator::Arrow
            | BinaryOperator::LongArrow
            | BinaryOperator::HashArrow
            | BinaryOperator::HashLongArrow
            | BinaryOperator::HashMinus
            | BinaryOperator::Question
            | BinaryOperator::QuestionAnd
            | BinaryOperator::QuestionPipe => {
                let (a, b) = (self.bind(left)?, self.bind(right)?);
                return self.bind_operator(&name, a, b);
            }
            BinaryOperator::StringConcat => {
                let (a, b) = (self.bind(left)?.into_text(), self.bind(right)?.into_text());
                let is_json = |ty: Option<Type>| ty.is_none_or(|ty| ty == Type::Jsonb);
                if a.ty.or(b.ty) == Some(Type::Jsonb) && is_json(a.ty) && is_json(b.ty) {
                    return self.bind_operator(&name, a, b);
                }
                if let Some(array) = self.concat_arrays(&name, &a, &b)? {
                    return Ok(array);
                }
                let is_bytes = |ty: Option<Type>| ty.is_none_or(|ty| ty == Type::Bytea);
                if a.ty.or(b.ty) == Some(Type::Bytea) && is_bytes(a.ty) && is_bytes(b.ty) {
                    let args = vec![
                        self.convert(a, Type::Bytea, false)?,
                        self.convert(b, Type::Bytea, false)?,
                    ];
                    return Ok(Typed::new(Expr::Call(Function::Concat, args), Type::Bytea));
                }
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

    /// `||` if one side is an array. The other one can be an array or an item.
    fn concat_arrays(&mut self, op: &str, a: &Typed, b: &Typed) -> Result<Option<Typed>, SqlError> {
        let is_array = |e: &Typed| e.ty.is_some_and(|ty| ty.element().is_some());
        if !is_array(a) && !is_array(b) {
            return Ok(None);
        }
        // Like in Postgres, a literal is the text form of an array.
        let shapes = [a, b].map(|e| e.ty.is_none() || is_array(e));
        let array = self.concat([a, b], shapes)?;
        array.ok_or_else(|| no_operator(op, a.ty, b.ty)).map(Some)
    }

    /// An array of two parts, each of which is an array or, if its shape is false, an item.
    fn concat(&mut self, parts: [&Typed; 2], shapes: [bool; 2]) -> Result<Option<Typed>, SqlError> {
        let parts = parts.map(Typed::clone);
        let Some((args, element)) = self.of_one_element(&parts, &shapes)? else {
            return Ok(None);
        };
        let args = args
            .into_iter()
            .zip(shapes)
            .map(|(e, is_array)| match is_array {
                true => e,
                false => Expr::Array(vec![e]),
            });
        let call = Expr::Call(Function::ArrayConcat, args.collect());
        Ok(Some(Typed::new(call, array_of(element)?)))
    }

    /// The subscripts of a jsonb as texts, and whether the first one is a number.
    fn bind_json_path(&mut self, items: &[ast::AccessExpr]) -> Result<(Vec<Expr>, bool), SqlError> {
        let mut path = Vec::new();
        let mut begins_with_number = false;
        for item in items {
            let ast::AccessExpr::Subscript(ast::Subscript::Index { index }) = item else {
                let message = "jsonb subscript does not support slices";
                return Err(SqlError::new(code::UNSUPPORTED, message));
            };
            let index = self.bind(index)?;
            let is_number = matches!(index.ty, Some(Type::Int2 | Type::Int4));
            if !is_number && index.ty.is_some_and(|ty| ty != Type::Text) {
                let ty = type_name(index.ty);
                let message = format!("subscript type {ty} is not supported");
                return Err(SqlError::new(code::TYPE_MISMATCH, message)
                    .hint("jsonb subscript must be coercible to either integer or text."));
            }
            begins_with_number |= path.is_empty() && is_number;
            path.push(self.convert(index, Type::Text, true)?);
        }
        Ok((path, begins_with_number))
    }

    /// What becomes of an array or a jsonb if an item gets this value.
    pub(super) fn bind_put(
        &mut self,
        old: Typed,
        items: &[ast::AccessExpr],
        value: &ast::Expr,
    ) -> Result<Expr, SqlError> {
        let ty = old.ty.expect("it is a column");
        let value = self.bind(value)?;
        if ty == Type::Jsonb {
            let (mut path, begins_with_number) = self.bind_json_path(items)?;
            let mut args = vec![old.expr, self.convert(value, Type::Jsonb, true)?];
            args.append(&mut path);
            return Ok(Expr::Call(Function::PutJson(begins_with_number), args));
        }
        let Some(element) = ty.element() else {
            return Err(no_subscripts(old.ty));
        };
        let [ast::AccessExpr::Subscript(subscript)] = items else {
            let what = "an array with more than one dimension";
            return Err(SqlError::unsupported(what));
        };
        let bound = |binder: &mut Self, e: &ast::Expr| {
            let e = binder.bind(e)?;
            binder.convert(e, Type::Int4, true)
        };
        Ok(match subscript {
            ast::Subscript::Index { index } => {
                let index = bound(self, index)?;
                let value = self.convert(value, element, true)?;
                Expr::Call(Function::PutItem, vec![old.expr, index, value])
            }
            ast::Subscript::Slice {
                lower_bound,
                upper_bound,
                stride: None,
            } => {
                let mut args = vec![old.expr];
                for end in [lower_bound, upper_bound] {
                    args.push(match end {
                        Some(e) => bound(self, e)?,
                        None => Expr::Const(Value::Null),
                    });
                }
                args.push(self.convert(value, ty, true)?);
                let has = [lower_bound, upper_bound].map(Option::is_some);
                Expr::Call(Function::PutSlice(has[0], has[1]), args)
            }
            ast::Subscript::Slice { .. } => {
                return Err(SqlError::unsupported("a slice with steps"));
            }
        })
    }

    /// Gives arrays, and items if their shape is false, the element type that fits all of them. `None` if there is no
    /// such type.
    fn of_one_element(
        &mut self,
        args: &[Typed],
        shapes: &[bool],
    ) -> Result<Option<(Vec<Expr>, Type)>, SqlError> {
        let mut elements = Vec::new();
        for (arg, is_array) in args.iter().zip(shapes) {
            elements.push(match (arg.ty, is_array) {
                (Some(ty), true) => match ty.element() {
                    Some(element) => Some(element),
                    None => return Ok(None),
                },
                (ty, _) => ty,
            });
        }
        let Ok(element) = Self::common_type(elements, "ARRAY") else {
            return Ok(None);
        };
        let array = array_of(element)?;
        let args = args.iter().zip(shapes).map(|(arg, is_array)| {
            self.convert(arg.clone(), if *is_array { array } else { element }, false)
        });
        Ok(Some((args.collect::<Result<_, _>>()?, element)))
    }

    fn arith(&mut self, op: ArithOp, name: &str, a: Typed, b: Typed) -> Result<Typed, SqlError> {
        let types = (a.ty, b.ty);
        let types_have = |ty| [types.0, types.1].contains(&Some(ty));
        let is_of_moments = [
            Type::Interval,
            Type::Timestamp,
            Type::Timestamptz,
            Type::Time,
            Type::Jsonb,
        ]
        .into_iter()
        .any(types_have);
        let has_time = types_have(Type::Date) && types_have(Type::Time);
        if is_of_moments && !(has_time && op == ArithOp::Add) {
            return self.bind_operator(name, a, b);
        }
        if types_have(Type::Date) {
            return self.arith_with_date(op, name, a, b);
        }
        let known = a.ty.or(b.ty);
        let is_of_bits = matches!(op, ArithOp::BitAnd | ArithOp::BitOr | ArithOp::BitXor);
        let has_float = types_have(Type::Real) || types_have(Type::Double);
        if is_of_bits && types_have(Type::Numeric)
            || has_float && (is_of_bits || op == ArithOp::Modulo)
            || known.is_none()
            || [a.ty, b.ty].iter().flatten().any(|t| !t.is_number())
        {
            return Err(no_operator(name, types.0, types.1));
        }
        let (list, ty) = self.unify(vec![a, b], name)?;
        let [a, b] = <[Expr; 2]>::try_from(list).expect("two went in");
        Ok(Typed::new(
            Expr::Arith(op, Box::new(a), Box::new(b), ty),
            ty,
        ))
    }

    /// One of the [`OPERATORS`], which are for bits, moments, lengths of time and JSON.
    fn bind_operator(&mut self, name: &str, a: Typed, b: Typed) -> Result<Typed, SqlError> {
        let types = [a.ty, b.ty];
        let known = a.ty.or(b.ty);
        // Postgres first tries to take what has no type yet for the type of the other one.
        let is_same = |types: &[Type]| types.iter().all(|ty| Some(*ty) == known);
        let same = OPERATORS
            .iter()
            .find(|(known, types, ..)| *known == name && is_same(types));
        let found = match same.filter(|_| types.contains(&None)) {
            Some(same) => vec![same],
            None => best_signatures(OPERATORS, name, &types),
        };
        let [(_, wanted, result, function)] = found[..] else {
            if found.is_empty() {
                return Err(no_operator(name, a.ty, b.ty));
            }
            let (a, b) = (type_name(a.ty), type_name(b.ty));
            let message = format!("operator is not unique: {a} {name} {b}");
            return Err(SqlError::new(code::AMBIGUOUS_FUNCTION, message)
                .hint("Write a cast, such as CAST(x AS interval)."));
        };
        let args = [a, b].into_iter().zip(*wanted);
        let args = args.map(|(e, ty)| self.convert(e, *ty, false));
        let args = args.collect::<Result<_, _>>()?;
        let call = Expr::Call(Function::Pure(*function), args);
        Ok(fold(Typed::new(call, *result)))
    }

    /// `(start, end) OVERLAPS (start, length)`: whether two times have a part in common.
    fn bind_overlaps(&mut self, left: &ast::Expr, right: &ast::Expr) -> Result<Typed, SqlError> {
        let mut ends = Vec::new();
        for side in [left, right] {
            let ast::Expr::Tuple(both) = side else {
                let what = format!("OVERLAPS with {side}");
                return Err(SqlError::unsupported(what));
            };
            let [start, end] = &both[..] else {
                let message = "wrong number of parameters on side of OVERLAPS expression";
                return Err(SqlError::new(code::SYNTAX, message));
            };
            let (start, mut end) = (self.bind(start)?, self.bind(end)?);
            if end.ty == Some(Type::Interval) {
                // It is in both ends.
                if start.expr.has(Expr::is_random) {
                    let what = "OVERLAPS with a random number and an interval";
                    return Err(SqlError::unsupported(what));
                }
                end = self.arith(ArithOp::Add, "+", start.clone(), end)?;
            }
            ends.extend([start, end]);
        }
        let types: Vec<_> = ends.iter().map(|end| end.ty).collect();
        let is_time = |ty: Type| ty.is_moment() || ty == Type::Time;
        if types.iter().flatten().any(|ty| !is_time(*ty)) || types.iter().all(Option::is_none) {
            return Err(no_function_of("pg_catalog.overlaps", &types));
        }
        let (ends, _) = self.unify(ends, "OVERLAPS")?;
        Ok(Typed::new(Expr::Call(Function::Overlaps, ends), Type::Bool))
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
            (ArithOp::Add, _, Some(Type::Time)) => (
                Function::AtTime,
                [(a, Type::Date), (b, Type::Time)],
                Type::Timestamp,
            ),
            (ArithOp::Add, Some(Type::Time), _) => (
                Function::AtTime,
                [(b, Type::Date), (a, Type::Time)],
                Type::Timestamp,
            ),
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

    /// `JSON_OBJECT('a' VALUE 1, 'b': 2 RETURNING jsonb)` and `JSON_ARRAY(1, 2)`, which the SQL standard has.
    fn bind_standard_json(
        &mut self,
        function: &ast::Function,
        name: &str,
    ) -> Result<Option<Typed>, SqlError> {
        let FunctionArguments::List(list) = &function.args else {
            return Ok(None);
        };
        let is_object = name == "json_object";
        let is_other = is_object && matches!(list.args[..], [FunctionArg::Unnamed(_), ..]);
        let is_plain = function.over.is_none() && function.filter.is_none();
        if is_other || !is_plain || list.duplicate_treatment.is_some() {
            return Ok(None);
        }
        let mut keeps_nulls = is_object;
        let mut wanted = Type::Json;
        for clause in &list.clauses {
            match clause {
                ast::FunctionArgumentClause::JsonNullClause(clause) => {
                    keeps_nulls = *clause == ast::JsonNullClause::NullOnNull;
                }
                ast::FunctionArgumentClause::JsonReturningClause(clause) => {
                    wanted = column_type(&clause.data_type, self.types)?.0;
                }
                _ => return Err(SqlError::unsupported(format!("the call {function}"))),
            }
        }
        let mut parts = Vec::new();
        for arg in &list.args {
            let value = match arg {
                FunctionArg::ExprNamed {
                    name,
                    arg: FunctionArgExpr::Expr(value),
                    operator: ast::FunctionArgOperator::Value | ast::FunctionArgOperator::Colon,
                } if is_object => {
                    let name = self.bind(name)?;
                    parts.push(self.as_json_name(name)?);
                    value
                }
                FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) if !is_object => value,
                _ => return Err(SqlError::unsupported(format!("the call {function}"))),
            };
            let value = self.bind(value)?;
            parts.push(self.as_json_value(value)?);
        }
        let form = match (is_object, keeps_nulls) {
            (true, true) => JsonForm::Object,
            (true, false) => JsonForm::ObjectWithoutNulls,
            (false, true) => JsonForm::Array,
            (false, false) => JsonForm::ArrayWithoutNulls,
        };
        if !Value::can_cast(Type::Json, wanted) {
            let message = format!("cannot cast type json to {wanted}");
            return Err(SqlError::new("42846", message));
        }
        let json = Expr::Call(Function::JsonOf(form), parts);
        Ok(Some(Typed::new(cast(json, Type::Json, wanted), wanted)))
    }

    /// `GROUPING (a, b)`: a number with a bit for each of these keys, the last one lowest. It is set if the key doesn't count in
    /// the set of the group.
    fn bind_grouping(&mut self, args: &[FunctionArg]) -> Result<Typed, SqlError> {
        let refusal = || {
            let message =
                "arguments to GROUPING must be grouping expressions of the associated query level";
            SqlError::new(code::GROUPING, message)
        };
        if args.len() > 31 {
            let message = "GROUPING must have fewer than 32 arguments";
            return Err(SqlError::new("54023", message));
        }
        if args.is_empty() {
            return Err(SqlError::new(code::SYNTAX, "GROUPING needs arguments"));
        }
        let mut keys = Vec::new();
        for arg in args {
            let (FunctionArg::Unnamed(FunctionArgExpr::Expr(e)), Some(_)) = (arg, &self.grouping)
            else {
                return Err(refusal());
            };
            let bound = self.bind(e).map_err(|e| match &*e.code {
                code::GROUPING => refusal(),
                _ => e,
            })?;
            let count = self.grouping.as_ref().map_or(0, |g| g.keys.len());
            match bound.expr {
                Expr::Column(key) if key < count => keys.push(key),
                _ => return Err(refusal()),
            }
        }
        let grouping = self.grouping.as_ref().ok_or_else(refusal)?;
        let number = |n: usize| Expr::Const(Value::Int(n as i64));
        let value = if grouping.sets.is_empty() {
            number(0)
        } else {
            if let Some(tables) = self.tables {
                tables.take_for_sets(grouping.sets.len())?;
            }
            let bits = grouping.sets.iter().map(|set| {
                let bits = keys.iter().map(|key| usize::from(!set.contains(key)));
                bits.fold(0, |all, bit| 2 * all + bit)
            });
            let branches = bits
                .enumerate()
                .map(|(set, bits)| (number(set), number(bits)));
            let set = Expr::Column(grouping.keys.len() - 1);
            Expr::Switch(set.into(), branches.collect(), number(0).into())
        };
        Ok(Typed::new(value, Type::Int4))
    }

    /// `make_interval(days => 3)`. What isn't there is 0.
    fn bind_make_interval(&mut self, args: &[FunctionArg]) -> Result<Typed, SqlError> {
        const NAMES: [&str; 7] = ["years", "months", "weeks", "days", "hours", "mins", "secs"];
        let place_of = |name: &Ident| {
            let name = name_of(name);
            NAMES.iter().position(|known| *known == name)
        };
        let mut parts: [Option<Typed>; 7] = Default::default();
        let mut types = Vec::new();
        for (index, arg) in args.iter().enumerate() {
            let (index, e) = match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => (Some(index), e),
                FunctionArg::Named {
                    name,
                    arg: FunctionArgExpr::Expr(e),
                    ..
                } => (place_of(name), e),
                FunctionArg::ExprNamed {
                    name: ast::Expr::Identifier(name),
                    arg: FunctionArgExpr::Expr(e),
                    ..
                } => (place_of(name), e),
                _ => return Err(SqlError::unsupported("such a call of make_interval")),
            };
            let e = self.bind(e)?;
            types.push(e.ty);
            let part = index.and_then(|index| parts.get_mut(index));
            match part {
                Some(part) if part.is_none() => *part = Some(e),
                _ => return Err(no_function_of("make_interval", &types)),
            }
        }
        let zero = |e: Option<Typed>| {
            e.unwrap_or_else(|| Typed::new(Expr::Const(Value::Int(0)), Type::Int4))
        };
        let call = self.bind_pure("make_interval", &parts.map(zero))?;
        call.ok_or_else(|| no_function_of("make_interval", &types))
    }

    fn bind_function(&mut self, function: &ast::Function) -> Result<Typed, SqlError> {
        let name = function_name(&function.name).unwrap_or_default();
        if matches!(name.as_str(), "json_object" | "json_array")
            && let Some(json) = self.bind_standard_json(function, &name)?
        {
            return Ok(json);
        }
        let plain = function.null_treatment.is_none()
            && !function.uses_odbc_syntax
            && matches!(function.parameters, FunctionArguments::None);
        let (args, distinct, order) = match &function.args {
            FunctionArguments::None => (&[][..], false, &[][..]),
            FunctionArguments::List(list) => {
                let distinct = list.duplicate_treatment == Some(ast::DuplicateTreatment::Distinct);
                let order = match &list.clauses[..] {
                    [] => &[][..],
                    [ast::FunctionArgumentClause::OrderBy(order)] => order,
                    _ => return Err(SqlError::unsupported(format!("the call {function}"))),
                };
                (&list.args[..], distinct, order)
            }
            // `ARRAY(SELECT …)` is no function, but the parser takes it for one.
            FunctionArguments::Subquery(query)
                if plain && function.name.to_string().eq_ignore_ascii_case("array") =>
            {
                let (array, element) = self.bind_array_of(query)?;
                return Ok(Typed::new(array, array_of(element)?));
            }
            _ => return Err(SqlError::unsupported(format!("the call {function}"))),
        };
        if !plain {
            return Err(SqlError::unsupported(format!("the call {function}")));
        }
        if !function.within_group.is_empty() {
            if distinct || !order.is_empty() {
                return Err(SqlError::unsupported(format!("the call {function}")));
            }
            return self.bind_ordered(function, args);
        }
        let filter = function.filter.as_deref();
        let call = AggregateCall {
            args,
            distinct,
            order,
            filter,
        };
        if let Some(over) = &function.over {
            return self.bind_window_function(function, over, call);
        }
        if let Some(name) = aggregate_name(&function.name) {
            if let AggregateName::Ordered(ordered) = name {
                let name = ordered.name();
                let message = format!("WITHIN GROUP is required for ordered-set aggregate {name}");
                return Err(SqlError::new(code::WRONG_OBJECT, message));
            }
            return self.bind_aggregate(name, call);
        }
        let only_for_aggregates = match (distinct, filter, order) {
            (true, _, _) => Some("DISTINCT"),
            (_, Some(_), _) => Some("FILTER"),
            (_, _, [_, ..]) => Some("ORDER BY"),
            _ => None,
        };
        if let Some(what) = only_for_aggregates {
            let name = &function.name;
            let message = format!("{what} specified, but {name} is not an aggregate function");
            return Err(SqlError::new(code::WRONG_OBJECT, message));
        }
        let name = function_name(&function.name).unwrap_or_default();
        if name == "grouping" {
            return self.bind_grouping(args);
        }
        if name == "make_interval" {
            return self.bind_make_interval(args);
        }
        let sets = match set_function(&name) {
            Some(_) => self.sets.take(),
            None => None,
        };
        let mut bound = Vec::new();
        for arg in args {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg else {
                return Err(SqlError::unsupported(format!("the call {function}")));
            };
            let e = self.bind_argument(e, &name)?;
            bound.push(match name.as_str() {
                "coalesce" | "greatest" | "least" | "nullif" | "pg_typeof" => e,
                "to_json" | "to_jsonb" | "json_build_array" | "jsonb_build_array" => e,
                "json_build_object" | "jsonb_build_object" => e,
                "concat" | "concat_ws" | "format" | "octet_length" | "bit_length" => with_spaces(e),
                // Most others know no such type, and take it for a text without these spaces.
                _ => e.into_text(),
            });
        }
        if let Some(sets) = sets {
            return self.bind_set_in_output(&name, bound, sets);
        }
        if let Some(call) = self.bind_array_function(&name, &bound)? {
            return Ok(call);
        }
        if let Some(call) = self.bind_catalog_function(&name, &bound)? {
            return Ok(call);
        }
        if let Some(call) = self.bind_pure(&name, &bound)? {
            return Ok(call);
        }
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
            ("localtimestamp" | "localtime", 0) => {
                let ty = match name.as_str() {
                    "localtime" => Type::Time,
                    _ => Type::Timestamp,
                };
                let now = Expr::Call(Function::Now, Vec::new());
                Ok(Typed::new(cast(now, Type::Timestamptz, ty), ty))
            }
            ("uuidv7", 0) => call(bound, Function::UuidV7, &[], Type::Uuid),
            ("gen_random_uuid" | "uuidv4", 0) => call(bound, Function::UuidV4, &[], Type::Uuid),
            ("uuidv7_beside", 1) => call(bound, Function::UuidV7Beside, &[Type::Uuid], Type::Uuid),
            ("lower", 1) => call(bound, Function::Lower, &[Type::Text], Type::Text),
            ("upper", 1) => call(bound, Function::Upper, &[Type::Text], Type::Text),
            // The shards and the definitions of tables know those that are always the same.
            ("current_setting", 1 | 2) if names_fixed_setting(&bound) => {
                let types = &[Type::Text, Type::Bool][..bound.len()];
                call(bound, Function::Setting, types, Type::Text)
            }
            ("quote_ident", 1) => call(bound, Function::QuoteIdent, &[Type::Text], Type::Text),
            ("quote_literal" | "quote_nullable", 1) => {
                let value = bound.pop().expect("there is one");
                let text = match value.ty {
                    Some(ty) if ty != Type::Text => cast(value.expr, ty, Type::Text),
                    _ => self.convert(value, Type::Text, false)?,
                };
                let quoted = Expr::Call(Function::QuoteLiteral, vec![text]);
                let quoted = match name.as_str() {
                    "quote_literal" => quoted,
                    _ => {
                        let null = Expr::Const(Value::Text("NULL".into()));
                        Expr::Coalesce(vec![quoted, null])
                    }
                };
                Ok(Typed::new(quoted, Type::Text))
            }
            ("length" | "octet_length", 1) if bound[0].ty == Some(Type::Bytea) => {
                call(bound, Function::ByteLength, &[Type::Bytea], Type::Int4)
            }
            ("octet_length", 1) => call(bound, Function::ByteLength, &[Type::Text], Type::Int4),
            ("bit_length", 1) => {
                let ty = match bound[0].ty {
                    Some(Type::Bytea) => Type::Bytea,
                    _ => Type::Text,
                };
                let bytes = call(bound, Function::ByteLength, &[ty], Type::Int4)?;
                let eight = Typed::new(Expr::Const(Value::Int(8)), Type::Int4);
                self.arith(ArithOp::Multiply, "*", bytes, eight)
            }
            ("string_to_array", 2 | 3) => {
                let types = &[Type::Text; 3][..bound.len()];
                call(bound, Function::TextToArray, types, Type::TEXTS)
            }
            ("num_nulls" | "num_nonnulls", 1..) => {
                let args = bound.into_iter().map(|e| {
                    let ty = e.ty.unwrap_or(Type::Text);
                    self.convert(e, ty, false)
                });
                let args = args.collect::<Result<_, _>>()?;
                let function = Function::CountNulls(name == "num_nulls");
                Ok(Typed::new(Expr::Call(function, args), Type::Int4))
            }
            ("encode", 2) => {
                let types = [Type::Bytea, Type::Text];
                call(bound, Function::Encode, &types, Type::Text)
            }
            ("decode", 2) => {
                let types = [Type::Text, Type::Text];
                call(bound, Function::Decode, &types, Type::Bytea)
            }
            ("length" | "char_length" | "character_length", 1) => {
                call(bound, Function::Length, &[Type::Text], Type::Int4)
            }
            ("abs", 1) if bound[0].ty.is_some_and(Type::is_number) => {
                let ty = bound[0].ty.expect("just checked");
                call(bound, Function::Abs(ty), &[ty], ty)
            }
            ("coalesce", 1..) => {
                refuse_sets(&bound, "COALESCE")?;
                let (list, ty) = self.unify(bound, "COALESCE")?;
                Ok(Typed::new(Expr::Coalesce(list), ty))
            }
            ("json_build_object" | "jsonb_build_object", _) => {
                if !bound.len().is_multiple_of(2) {
                    let message = "argument list must have even number of elements";
                    return Err(SqlError::new(code::INVALID_PARAMETER, message));
                }
                let args =
                    bound
                        .into_iter()
                        .enumerate()
                        .map(|(index, e)| match index.is_multiple_of(2) {
                            true => self.as_json_name(e),
                            false => self.as_json_value(e),
                        });
                let args = args.collect::<Result<_, SqlError>>()?;
                let json = Expr::Call(Function::JsonOf(JsonForm::Object), args);
                Ok(as_json(json, &name))
            }
            ("json_build_array" | "jsonb_build_array", _) => {
                let args = bound.into_iter().map(|e| self.as_json_value(e));
                let args = args.collect::<Result<_, SqlError>>()?;
                let json = Expr::Call(Function::JsonOf(JsonForm::Array), args);
                Ok(as_json(json, &name))
            }
            ("to_json" | "to_jsonb" | "row_to_json" | "array_to_json", 1) => {
                let e = bound.pop().expect("there is one");
                let fits = match name.as_str() {
                    // A row is JSON already, see `bind_row_as_json`.
                    "row_to_json" => {
                        matches!(e.expr, Expr::Call(Function::JsonOf(JsonForm::Row), _))
                    }
                    "array_to_json" => e.ty.and_then(Type::element).is_some(),
                    _ => true,
                };
                if !fits {
                    return Err(no_function());
                }
                Ok(as_json(self.as_json_value(e)?, &name))
            }
            (
                "json_extract_path"
                | "jsonb_extract_path"
                | "json_extract_path_text"
                | "jsonb_extract_path_text",
                2..,
            ) => {
                let wanted = match name.starts_with("jsonb") {
                    true => Type::Jsonb,
                    false => Type::Json,
                };
                let mut args = bound.into_iter();
                let json = args.next().expect("there are two");
                let json = Typed::new(self.convert(json, wanted, false)?, wanted);
                let path = args.map(|e| self.convert(e, Type::Text, false));
                let path = Expr::Array(path.collect::<Result<_, _>>()?);
                let op = if name.ends_with("text") { "#>>" } else { "#>" };
                self.bind_operator(op, json, Typed::new(path, Type::TEXTS))
            }
            ("version", 0) => text(super::VERSION),
            ("pg_typeof", 1) if let Some(ty) = bound[0].ty => {
                let oid = Expr::Const(Value::Int(ty.oid().into()));
                Ok(Typed::new(oid, Type::Named(Named::Type)))
            }
            ("enum_first" | "enum_last" | "enum_range", 1)
                if let Some(Type::Enum(ty)) = bound[0].ty =>
            {
                self.lists_labels = true;
                if let Some(Err(e)) = bound[0].expr.constant() {
                    return Err(e);
                }
                let labels = ty.definition().labels.iter().cloned().map(Value::Enum);
                let (value, ty) = match name.as_str() {
                    "enum_range" => (Value::Array(labels.collect()), Type::Enum(ty).array()),
                    _ => {
                        let mut labels = labels;
                        let label = match name.as_str() {
                            "enum_first" => labels.next(),
                            _ => labels.next_back(),
                        };
                        (label.unwrap_or(Value::Null), Some(Type::Enum(ty)))
                    }
                };
                Ok(Typed::new(
                    Expr::Const(value),
                    ty.expect("there are arrays of it"),
                ))
            }
            ("enum_range", 2) if let Some(Type::Enum(ty)) = bound.iter().find_map(|end| end.ty) => {
                self.lists_labels = true;
                let mut ends = Vec::new();
                for end in bound {
                    let end = self.convert(end, Type::Enum(ty), false)?;
                    let end = end.constant().ok_or_else(|| {
                        SqlError::unsupported("enum_range with something that isn't a constant")
                    })?;
                    ends.push(match end? {
                        Value::Enum(label) => Some(label),
                        _ => None,
                    });
                }
                let labels = ty.definition().labels.iter().filter(|label| {
                    ends[0].as_ref().is_none_or(|first| first <= label)
                        && ends[1].as_ref().is_none_or(|last| *label <= last)
                });
                let labels = labels.cloned().map(Value::Enum).collect();
                let ty = Type::Enum(ty).array().expect("there are arrays of it");
                Ok(Typed::new(Expr::Const(Value::Array(labels)), ty))
            }
            ("current_database" | "current_catalog", 0) => text(super::catalog::DATABASE_NAME),
            ("current_schema", 0) => Ok(name_of_role(CatalogFunction::CurrentSchema)),
            // Tools ask before they write, because a copy of a Postgres server can't.
            ("pg_is_in_recovery", 0) => Ok(Typed::new(Expr::Const(Value::Bool(false)), Type::Bool)),
            ("current_user" | "current_role" | "user", 0) => {
                Ok(name_of_role(CatalogFunction::CurrentUser))
            }
            ("session_user", 0) => Ok(name_of_role(CatalogFunction::SessionUser)),
            (name, _) if set_function(name).is_some() => Err(SqlError::unsupported(format!(
                "{name}, which returns rows, in an expression"
            ))
            .hint("Use it in FROM.")),
            (name, _) if window::is_window_function(name) => {
                let message = format!("window function {name} requires an OVER clause");
                Err(SqlError::new(code::WRONG_OBJECT, message))
            }
            _ => Err(no_function()),
        }
    }

    /// Resolves a function that needs nothing but its arguments. `None` if there is no such function for them.
    fn bind_pure(&mut self, name: &str, args: &[Typed]) -> Result<Option<Typed>, SqlError> {
        let common = |binder: &mut Self, function, what: &str| {
            refuse_sets(args, what)?;
            let (list, ty) = binder.unify(args.to_vec(), what)?;
            Ok(Some(Typed::new(Expr::Call(function, list), ty)))
        };
        match (name, args) {
            ("greatest", [_, ..]) => return common(self, Function::Greatest, "GREATEST"),
            ("least", [_, ..]) => return common(self, Function::Least, "LEAST"),
            ("nullif", [a, b]) => {
                let own = a.ty;
                let (x, y) = self.pair("=", a.clone(), b.clone())?;
                let ty = Self::common_type([a.ty, b.ty], "=")?;
                // There are operators for these pairs, so that the first one isn't converted.
                let stays = |own: Type| {
                    let both = |f: fn(Type) -> bool| f(own) && f(ty);
                    both(Type::is_integer) || both(Type::is_moment) || own == Type::Real
                };
                let to = own.filter(|own| stays(*own)).unwrap_or(ty);
                let call = Expr::Call(Function::NullIf(ty, to), vec![*x, *y]);
                return Ok(Some(Typed::new(call, to)));
            }
            ("concat", [_, ..]) | ("concat_ws", [_, _, ..]) | ("format", [_, ..]) => {
                let mut list = Vec::new();
                if name == "concat" {
                    list.push(Expr::Const(Value::Text(String::new())));
                }
                for e in args {
                    let ty = e.ty.unwrap_or(Type::Text);
                    let is_first = list.is_empty();
                    let e = self.convert(e.clone(), ty, false)?;
                    // Others look the same without knowing their type.
                    let has_names = matches!(ty, Type::Named(_) | Type::Vector(_));
                    list.push(match is_first || has_names {
                        true if is_first && ty != Type::Text => return Ok(None),
                        true => cast(e, ty, Type::Text),
                        false => e,
                    });
                }
                let function = match name {
                    "format" => Function::FormatText,
                    _ => Function::ConcatAll,
                };
                let call = Expr::Call(function, list);
                return Ok(Some(Typed::new(call, Type::Text)));
            }
            // Until the day of the transaction.
            ("age", [of]) => {
                let now = Expr::Call(Function::Now, Vec::new());
                let today = cast(now, Type::Timestamptz, Type::Date);
                return self.bind_pure("age", &[Typed::new(today, Type::Date), of.clone()]);
            }
            ("mod", [a, b]) => {
                let is_exact = |e: &Typed| e.ty.is_none_or(Type::is_exact);
                if !is_exact(a) || !is_exact(b) || a.ty.or(b.ty).is_none() {
                    return Ok(None);
                }
                let result = self.arith(ArithOp::Modulo, "%", a.clone(), b.clone())?;
                return Ok(Some(result));
            }
            ("random", []) => {
                let call = Expr::Call(Function::Random, Vec::new());
                return Ok(Some(Typed::new(call, Type::Double)));
            }
            ("clock_timestamp" | "statement_timestamp", []) => {
                let function = match name {
                    "clock_timestamp" => Function::Clock,
                    _ => Function::StatementNow,
                };
                let call = Expr::Call(function, Vec::new());
                return Ok(Some(Typed::new(call, Type::Timestamptz)));
            }
            _ => {}
        }
        // With `FOR`, a text would be a pattern of `SIMILAR TO`.
        let is_text = |e: &Typed| e.ty.is_none() && e.expr != Expr::Const(Value::Null);
        if name == "substring" && args.len() == 3 && args[1..].iter().all(is_text) {
            return Err(SqlError::unsupported(
                "substring with a pattern of SIMILAR TO",
            ));
        }
        let own: Vec<_> = args.iter().map(|e| e.ty).collect();
        let best = best_signatures(SIGNATURES, name, &own);
        let Some((_, types, result, function)) = best.first().copied().copied() else {
            return Ok(None);
        };
        let args = args.iter().zip(types);
        let args = args.map(|(e, ty)| self.convert(e.clone(), *ty, false));
        let args = args.collect::<Result<_, _>>()?;
        let call = Expr::Call(Function::Pure(function), args);
        Ok(Some(Typed::new(call, result)))
    }

    /// Resolves a function with a syntax of its own, such as `extract(year FROM x)`.
    fn bind_special(&mut self, name: &str, args: &[&ast::Expr]) -> Result<Typed, SqlError> {
        let args = args.iter().map(|e| self.bind(e));
        let args = args.collect::<Result<Vec<_>, _>>()?;
        let call = self.bind_pure(name, &args)?;
        call.ok_or_else(|| {
            let types: Vec<_> = args.iter().map(|e| type_name(e.ty)).collect();
            let types = types.join(", ");
            let message = format!("function pg_catalog.{name}({types}) does not exist");
            SqlError::new(code::NO_FUNCTION, message)
        })
    }

    /// Resolves a function that takes an array. `None` if it isn't one, or doesn't take these.
    fn bind_array_function(
        &mut self,
        name: &str,
        args: &[Typed],
    ) -> Result<Option<Typed>, SqlError> {
        let (function, types, result) = match (name, args.len()) {
            ("cardinality", 1) => (Function::Cardinality, &[][..], Type::Int4),
            // All arrays are numbered from 1, so the last number is the length.
            ("array_length" | "array_upper", 2) => {
                (Function::ArrayLength, &[Type::Int4][..], Type::Int4)
            }
            ("array_lower", 2) => (Function::ArrayLower, &[Type::Int4][..], Type::Int4),
            ("array_to_string", 2 | 3) => {
                let types = &[Type::Text, Type::Text][..args.len() - 1];
                (Function::ArrayToText, types, Type::Text)
            }
            ("trim_array", 2) => {
                let ty = args[0].ty.unwrap_or(Type::TEXTS);
                (Function::TrimArray, &[Type::Int4][..], ty)
            }
            ("array_ndims", 1) => (Function::ArrayDimensions, &[][..], Type::Int4),
            ("array_dims", 1) => (Function::ArrayDims, &[][..], Type::Text),
            ("array_fill", 2) => {
                let Some(ty) = args[0].ty else {
                    let message =
                        "could not determine polymorphic type because input has type unknown";
                    return Err(SqlError::new(code::TYPE_MISMATCH, message));
                };
                let sizes = array_of(Type::Int4)?;
                if args[1].ty.is_some_and(|ty| !converts(ty, sizes, false)) {
                    return Ok(None);
                }
                let sizes = self.convert(args[1].clone(), sizes, false)?;
                let args = vec![args[0].expr.clone(), sizes];
                let call = Expr::Call(Function::ArrayFill, args);
                return Ok(Some(Typed::new(call, array_of(ty)?)));
            }
            ("width_bucket", 2) => {
                let Some((args, _)) = self.of_one_element(args, &[false, true])? else {
                    return Ok(None);
                };
                let call = Expr::Call(Function::BucketOf, args);
                return Ok(Some(Typed::new(call, Type::Int4)));
            }
            ("array_append" | "array_prepend" | "array_cat", 2) => {
                let shapes = [name != "array_prepend", name != "array_append"];
                return self.concat([&args[0], &args[1]], shapes);
            }
            ("array_position", 2 | 3)
            | ("array_positions" | "array_remove", 2)
            | ("array_replace", 3) => {
                let is_position = name == "array_position";
                let (args, start) = args.split_at(if is_position { 2 } else { args.len() });
                let found = self.of_one_element(args, &[true, false, false])?;
                let Some((mut converted, element)) = found else {
                    return Ok(None);
                };
                for start in start {
                    if start.ty.is_some_and(|ty| !converts(ty, Type::Int4, false)) {
                        return Ok(None);
                    }
                    converted.push(self.convert(start.clone(), Type::Int4, false)?);
                }
                let (function, result) = match name {
                    "array_position" => (Function::ArrayPosition, Type::Int4),
                    "array_positions" => (Function::ArrayPositions, array_of(Type::Int4)?),
                    "array_remove" => (Function::ArrayRemove, array_of(element)?),
                    _ => (Function::ArrayReplace, array_of(element)?),
                };
                return Ok(Some(Typed::new(Expr::Call(function, converted), result)));
            }
            _ => return Ok(None),
        };
        if args[0].ty.and_then(Type::element).is_none() {
            return Ok(None);
        }
        let mut converted = vec![args[0].expr.clone()];
        for (arg, ty) in args[1..].iter().zip(types) {
            if arg.ty.is_some_and(|own| own != *ty && own != Type::Int2) {
                return Ok(None);
            }
            converted.push(self.convert(arg.clone(), *ty, false)?);
        }
        let mut call = Expr::Call(function, converted);
        if matches!(args[0].ty, Some(Type::Vector(_)))
            && ["array_lower", "array_upper"].contains(&name)
        {
            call = plus(call, -1, Type::Int4);
        }
        Ok(Some(Typed::new(call, result)))
    }

    /// Resolves a function that says something about the tables. `None` if it isn't one, or doesn't take these.
    fn bind_catalog_function(
        &mut self,
        name: &str,
        args: &[Typed],
    ) -> Result<Option<Typed>, SqlError> {
        use CatalogFunction as F;
        const OID: Type = Type::Oid;
        const TEXT: Type = Type::Text;
        const RELATION: Type = Type::Named(Named::Relation);
        const TYPE: Type = Type::Named(Named::Type);
        /// What a call becomes.
        enum Call {
            Of(CatalogFunction),
            /// The same for all arguments, because there is nothing of the kind.
            Always(Value),
            First,
        }
        let nothing = || Call::Always(Value::Null);
        // What a function about privileges gets. Each user, table and so on can be a name or an oid.
        let either = |i: usize, name: Type| match args[i].ty {
            None | Some(TEXT) => name,
            Some(_) => OID,
        };
        let mut asked = Vec::new();
        let privilege = Privilege::of_function(name);
        let current;
        let (call, types, result) = match (name, args.len()) {
            (_, count)
                if let Some(what) = privilege
                    && let least = 2 + usize::from(what == Privilege::Column)
                    && (count == least || count == least + 1) =>
            {
                // Without a user, it is about the current one.
                let has_user = count > least;
                asked.push(if has_user { either(0, TEXT) } else { TEXT });
                let object = usize::from(has_user);
                asked.push(match what {
                    Privilege::Schema => either(object, Type::Named(Named::Schema)),
                    Privilege::Database | Privilege::Role => either(object, TEXT),
                    _ => either(object, RELATION),
                });
                if what == Privilege::Column {
                    asked.push(match either(object + 1, TEXT) {
                        OID => Type::Int2,
                        name => name,
                    });
                }
                asked.push(TEXT);
                (Call::Of(F::HasPrivilege(what)), &asked[..], Type::Bool)
            }
            ("to_regtype", 1) => (Call::Of(F::TypeOrNull), &[TEXT][..], TYPE),
            ("to_regclass", 1) => (Call::Of(F::RelationOrNull), &[TEXT][..], RELATION),
            ("pg_my_temp_schema", 0) => (Call::Of(F::OwnTemporary), &[][..], Type::Oid),
            ("pg_is_other_temp_schema", 1) => {
                (Call::Of(F::IsOtherTemporary), &[OID][..], Type::Bool)
            }
            ("pg_table_is_visible", 1) => (Call::Of(F::IsVisible), &[OID][..], Type::Bool),
            ("pg_type_is_visible", 1) => (Call::Of(F::TypeIsVisible), &[OID][..], Type::Bool),
            ("pg_function_is_visible" | "pg_collation_is_visible" | "pg_opclass_is_visible", 1) => {
                (Call::Always(Value::Bool(true)), &[OID][..], Type::Bool)
            }
            ("pg_get_indexdef", 1 | 3) => {
                let types = &[OID, Type::Int4, Type::Bool][..args.len()];
                (Call::Of(F::IndexDefinition), types, TEXT)
            }
            ("pg_get_constraintdef", 1 | 2) => {
                let types = &[OID, Type::Bool][..args.len()];
                (Call::Of(F::ConstraintDefinition), types, TEXT)
            }
            ("pg_get_viewdef", 1 | 2) => {
                // In Postgres, a text is the name of the view.
                let types = match args[0].ty {
                    None | Some(Type::Text) => &[RELATION, Type::Bool][..args.len()],
                    Some(_) => &[OID, Type::Bool][..args.len()],
                };
                (Call::Of(F::ViewDefinition), types, TEXT)
            }
            ("format_type", 2) => (Call::Of(F::FormatType), &[OID, Type::Int4][..], TEXT),
            ("pg_get_userbyid", 1) => (Call::Of(F::RoleName), &[OID][..], TEXT),
            ("pg_encoding_to_char", 1) => (Call::Of(F::EncodingName), &[Type::Int4][..], TEXT),
            ("pg_size_pretty", 1) => (Call::Of(F::PrettySize), &[Type::Int8][..], TEXT),
            // The system tables have the text already.
            ("pg_get_expr", 2 | 3) => (Call::First, &[TEXT, OID, Type::Bool][..args.len()], TEXT),
            ("obj_description", 1 | 2) => {
                let types = &[OID, TEXT][..args.len()];
                (Call::Of(F::Comment), types, TEXT)
            }
            ("col_description", 2) => (Call::Of(F::CommentOnColumn), &[OID, Type::Int4][..], TEXT),
            // The database and its users have none.
            ("shobj_description", 2) => (nothing(), &[OID, TEXT][..], TEXT),
            ("pg_get_serial_sequence", 2) => (Call::Of(F::SequenceOf), &[TEXT, TEXT][..], TEXT),
            ("nextval", 1) => (Call::Of(F::NextNumber), &[RELATION][..], Type::Int8),
            ("currval", 1) => (Call::Of(F::LastNumber), &[RELATION][..], Type::Int8),
            ("lastval", 0) => (Call::Of(F::LastNumber), &[][..], Type::Int8),
            ("setval", 2 | 3) => {
                let types = &[RELATION, Type::Int8, Type::Bool][..args.len()];
                (Call::Of(F::SetNumber), types, Type::Int8)
            }
            ("acldefault", 2) => (
                Call::Of(F::DefaultPrivileges),
                &[TEXT, OID][..],
                Type::TEXTS,
            ),
            ("pg_export_snapshot", 0) => (Call::Of(F::ExportSnapshot), &[][..], TEXT),
            ("current_schemas", 1) => (Call::Of(F::Schemas), &[Type::Bool][..], Type::TEXTS),
            // For the fixed ones, there is a function that needs nothing from the connection.
            ("current_setting", 1 | 2) if !names_fixed_setting(args) => {
                let types = &[TEXT, Type::Bool][..args.len()];
                (Call::Of(F::Setting), types, TEXT)
            }
            ("set_config", 3) => (Call::Of(F::SetSetting), &[TEXT, TEXT, Type::Bool][..], TEXT),
            ("pg_notify", 2) => (Call::Of(F::Notify), &[TEXT, TEXT][..], TEXT),
            ("pg_advisory_unlock_all", 0) => (Call::Of(F::UnlockAll), &[][..], TEXT),
            (_, 1 | 2) if let Some(function) = LockFunction::named(name) => {
                let types = match args.len() {
                    1 => &[Type::Int8][..],
                    _ => &[Type::Int4, Type::Int4],
                };
                let result = match function.call {
                    LockCall::Take => TEXT,
                    LockCall::Try | LockCall::Release => Type::Bool,
                };
                (Call::Of(F::Lock(function)), types, result)
            }
            ("pg_sleep", 1) => (Call::Of(F::Sleep), &[Type::Double][..], TEXT),
            ("pg_backend_pid", 0) => (Call::Of(F::ClientNumber), &[][..], Type::Int4),
            ("pg_cancel_backend", 1) => (Call::Of(F::Cancel), &[Type::Int4][..], Type::Bool),
            ("pg_terminate_backend", 1 | 2) => {
                let types = &[Type::Int4, Type::Int8][..args.len()];
                (Call::Of(F::Terminate), types, Type::Bool)
            }
            ("pg_table_size" | "pg_relation_size", 1) => (
                Call::Of(F::Size(SizeOf::Relation)),
                &[RELATION][..],
                Type::Int8,
            ),
            // The other parts that a table has in Postgres aren't here.
            ("pg_relation_size", 2) => (
                Call::Of(F::Size(SizeOf::Relation)),
                &[RELATION, TEXT][..],
                Type::Int8,
            ),
            ("pg_indexes_size", 1) => (
                Call::Of(F::Size(SizeOf::Indexes)),
                &[RELATION][..],
                Type::Int8,
            ),
            ("pg_total_relation_size", 1) => (
                Call::Of(F::Size(SizeOf::Everything)),
                &[RELATION][..],
                Type::Int8,
            ),
            ("pg_database_size", 1) => {
                asked.push(either(0, TEXT));
                (Call::Of(F::Size(SizeOf::Database)), &asked[..], Type::Int8)
            }
            // There are no triggers, views and so on.
            ("pg_get_triggerdef" | "pg_get_ruledef", 1 | 2) => {
                (nothing(), &[OID, Type::Bool][..args.len()], TEXT)
            }
            (
                "pg_get_functiondef"
                | "pg_get_function_result"
                | "pg_get_function_arguments"
                | "pg_get_function_identity_arguments"
                | "pg_get_statisticsobjdef_columns"
                | "pg_get_partkeydef"
                | "pg_tablespace_location",
                1,
            ) => (nothing(), &[OID][..], TEXT),
            ("pg_relation_is_publishable", 1) => (
                Call::Always(Value::Bool(false)),
                &[RELATION][..],
                Type::Bool,
            ),
            _ => return Ok(None),
        };
        let mut converted = Vec::new();
        let args = match privilege {
            Some(_) if args.len() < types.len() => {
                let user = name_of_role(CatalogFunction::CurrentUser);
                current = [&[user], args].concat();
                &current[..]
            }
            _ => args,
        };
        for (arg, ty) in args.iter().zip(types) {
            // Postgres looks for a table with this name too, such as the result of `pg_get_serial_sequence`.
            if (arg.ty, *ty) == (Some(TEXT), RELATION) {
                converted.push(cast(arg.expr.clone(), TEXT, RELATION));
                continue;
            }
            match self.convert(arg.clone(), *ty, false) {
                Ok(arg) => converted.push(arg),
                Err(e) if e.code == code::TYPE_MISMATCH => return Ok(None),
                Err(e) => return Err(e),
            }
        }
        let expr = match call {
            Call::Of(function) => Expr::Catalog(function, converted, Known::default()),
            Call::Always(_) | Call::First => {
                // Whether the expression is wanted without its outer parentheses.
                let pretty = match call {
                    Call::First => converted.get(2).is_some().then(|| converted.remove(2)),
                    _ => None,
                };
                // Null if one of them is, which also looks for a table that isn't there.
                let mut has_null = Expr::Const(Value::Bool(false));
                for arg in &converted {
                    has_null = Expr::Or(has_null.into(), Expr::IsNull(arg.clone().into()).into());
                }
                let otherwise = match (call, pretty) {
                    (Call::Always(value), _) => Expr::Const(value),
                    (_, Some(pretty)) => {
                        Expr::Call(Function::Unwrap, vec![converted.swap_remove(0), pretty])
                    }
                    _ => converted.swap_remove(0),
                };
                let null = Expr::Const(Value::Null);
                fold(Typed::new(
                    Expr::Case(vec![(has_null, null)], otherwise.into()),
                    result,
                ))
                .expr
            }
        };
        Ok(Some(Typed::new(expr, result)))
    }

    /// Resolves a function that returns rows in the output of a query, where `found` are those before it.
    fn bind_set_in_output(
        &mut self,
        name: &str,
        args: Vec<Typed>,
        mut found: Vec<SetCall<Typed>>,
    ) -> Result<Typed, SqlError> {
        let of_window = |e: &Expr| e.columns().iter().any(|index| *index >= FIRST_WINDOW);
        if args.iter().any(|e| of_window(&e.expr)) {
            let what = format!("{name} with the result of a window function");
            return Err(SqlError::unsupported(what));
        }
        let function = set_function(name).expect("the caller has looked");
        let (function, args, types) = self.bind_set_function(name, function, args)?;
        let [ty] = types[..] else {
            let what = format!("{name} with several arguments outside of FROM");
            return Err(SqlError::unsupported(what));
        };
        let args = args.into_iter().map(|expr| Typed::maybe(expr, None));
        let call = SetCall {
            function,
            args: args.collect(),
            ty,
        };
        let known = found.iter().position(|c| c.is_identical(&call));
        let index = known.unwrap_or(found.len());
        if known.is_none() {
            found.push(call);
        }
        self.sets = Some(found);
        Ok(Typed::new(Expr::Column(FIRST_SET + index), ty))
    }

    /// Checks the arguments of a function that returns rows. Also returns the types of its columns.
    pub fn bind_set_function(
        &mut self,
        name: &str,
        function: SetFunction,
        mut args: Vec<Typed>,
    ) -> Result<(SetFunction, Vec<Expr>, Vec<Type>), SqlError> {
        if name == LISTENING && args.is_empty() {
            let channels = CatalogFunction::Channels;
            let channels = Expr::Catalog(channels, Vec::new(), Known::default());
            args.push(Typed::new(channels, Type::TEXTS));
        } else if name == LISTENING {
            args.clear();
        }
        let types: Vec<_> = args.iter().map(|e| e.ty).collect();
        let no_function = || {
            let types: Vec<_> = types.iter().map(|ty| type_name(*ty)).collect();
            let message = format!("function {name}({}) does not exist", types.join(", "));
            SqlError::new(code::NO_FUNCTION, message)
        };
        match function {
            SetFunction::Series => {
                if args.len() == 2 {
                    args.push(Typed::new(Expr::Const(Value::Int(1)), Type::Int4));
                }
                let has = |test: fn(Type) -> bool| types.iter().flatten().any(|ty| test(*ty));
                if has(Type::is_moment) || types.get(2) == Some(&Some(Type::Interval)) {
                    if types.len() != 3 {
                        return Err(no_function());
                    }
                    let ends = [types[0], types[1]];
                    let is_plain = ends.contains(&Some(Type::Timestamp))
                        && !ends.contains(&Some(Type::Timestamptz));
                    let ty = match is_plain {
                        true => Type::Timestamp,
                        false => Type::Timestamptz,
                    };
                    let wanted = [ty, ty, Type::Interval];
                    let fits = |(own, to): (&Option<Type>, Type)| {
                        own.is_none_or(|own| converts(own, to, false))
                    };
                    if !types.iter().zip(wanted).all(fits) {
                        return Err(no_function());
                    }
                    let args = args.into_iter().zip(wanted);
                    let args = args.map(|(e, ty)| self.convert(e, ty, false));
                    return Ok((function, args.collect::<Result<_, _>>()?, vec![ty]));
                }
                let is_known = |ty: &Type| ty.is_integer();
                if args.len() != 3 || !types.iter().flatten().all(is_known) {
                    return Err(no_function());
                }
                let ty = match types.contains(&Some(Type::Int8)) {
                    true => Type::Int8,
                    false => Type::Int4,
                };
                let args = args.into_iter().map(|e| self.convert(e, ty, false));
                Ok((function, args.collect::<Result<_, _>>()?, vec![ty]))
            }
            SetFunction::Json(function) => {
                use JsonRows::{EachMember, EachText, ItemTexts, Items, Names};
                let json = match name.starts_with("jsonb") {
                    true => Type::Jsonb,
                    false => Type::Json,
                };
                let [arg] = <[Typed; 1]>::try_from(args).map_err(|_| no_function())?;
                let arg = self.convert(arg, json, false).map_err(|e| match &*e.code {
                    code::TYPE_MISMATCH => no_function(),
                    _ => e,
                })?;
                if matches!(function, EachMember | EachText) {
                    check_same_each_time(name, &arg)?;
                }
                let columns = match function {
                    Items => vec![(Pure::JsonItems, json)],
                    ItemTexts => vec![(Pure::JsonItemTexts, Type::Text)],
                    Names => vec![(Pure::JsonNames, Type::Text)],
                    EachMember => vec![
                        (Pure::JsonMemberNames, Type::Text),
                        (Pure::JsonMemberValues, json),
                    ],
                    EachText => vec![
                        (Pure::JsonMemberNames, Type::Text),
                        (Pure::JsonMemberTexts, Type::Text),
                    ],
                };
                let calls = columns.iter();
                let calls = calls.map(|(f, _)| Expr::Call(Function::Pure(*f), vec![arg.clone()]));
                let types = columns.iter().map(|(_, ty)| *ty).collect();
                Ok((SetFunction::Unnest, calls.collect(), types))
            }
            SetFunction::Pattern(rows) => {
                if !(2..=3).contains(&args.len()) {
                    return Err(no_function());
                }
                let args = args.into_iter().map(|arg| {
                    self.convert(arg, Type::Text, false)
                        .map_err(|e| match &*e.code {
                            code::TYPE_MISMATCH => no_function(),
                            _ => e,
                        })
                });
                let (function, ty) = match rows {
                    PatternRows::Matches => (Function::Pure(Pure::RegexMatches), Type::TEXTS),
                    PatternRows::Parts => (Function::Pure(Pure::RegexSplitRows), Type::Text),
                    PatternRows::Texts => (Function::TextToArray, Type::Text),
                };
                let call = Expr::Call(function, args.collect::<Result<_, _>>()?);
                Ok((SetFunction::Unnest, vec![call], vec![ty]))
            }
            SetFunction::Options => {
                let [arg] = <[Typed; 1]>::try_from(args).map_err(|_| no_function())?;
                let arg = self.convert(arg, Type::TEXTS, false)?;
                check_same_each_time(name, &arg)?;
                let columns = [Pure::OptionNames, Pure::OptionValues].into_iter();
                let calls = columns.map(|f| Expr::Call(Function::Pure(f), vec![arg.clone()]));
                Ok((
                    SetFunction::Unnest,
                    calls.collect(),
                    vec![Type::Text, Type::Text],
                ))
            }
            SetFunction::Position | SetFunction::Rows | SetFunction::Field(_) => {
                unreachable!("no name stands for it")
            }
            SetFunction::Nothing => {
                let relation = Type::Named(Named::Relation);
                let [arg] = <[Typed; 1]>::try_from(args).map_err(|_| no_function())?;
                let args = vec![self.convert(arg, relation, false)?];
                Ok((function, args, vec![relation]))
            }
            SetFunction::Unnest => {
                let elements = types.iter().map(|ty| ty.and_then(Type::element));
                let elements = elements.collect::<Option<Vec<_>>>();
                let elements = elements.filter(|list| !list.is_empty());
                let elements = elements.ok_or_else(no_function)?;
                let args = args.into_iter().map(|e| e.expr).collect();
                Ok((function, args, elements))
            }
            // They are the numbers from the first to the last one.
            SetFunction::Subscripts => {
                if args.len() > 3 {
                    return Err(no_function());
                }
                let is_reverse = match args.get(2).map(|e| &e.expr) {
                    None | Some(Expr::Const(Value::Bool(false))) => false,
                    Some(Expr::Const(Value::Bool(true))) => true,
                    Some(_) => {
                        let what = "generate_subscripts with an expression for the direction";
                        return Err(SqlError::unsupported(what));
                    }
                };
                args.truncate(2);
                let mut bound = |name| {
                    self.bind_array_function(name, &args)?
                        .ok_or_else(no_function)
                };
                let mut ends = vec![bound("array_lower")?.expr, bound("array_upper")?.expr];
                if is_reverse {
                    ends.reverse();
                }
                ends.push(Expr::Const(Value::Int(if is_reverse { -1 } else { 1 })));
                Ok((SetFunction::Series, ends, vec![Type::Int4]))
            }
        }
    }

    /// Whether an aggregate has columns, but only of queries around this one. Then it belongs to one of those.
    fn is_of_rows_around(&self, aggregate: &mut Aggregate) -> bool {
        let (mut has_own, mut has_outer) = (false, false);
        let mut look = |e: &Expr| {
            has_own |= !e.columns().is_empty();
            has_outer |= e.has(|e| matches!(e, Expr::Outer(_)));
        };
        for e in aggregate.exprs() {
            look(e);
            for index in e.subqueries() {
                self.subqueries[index].args.iter().for_each(&mut look);
            }
        }
        has_outer && !has_own
    }

    fn bind_aggregate(
        &mut self,
        name: AggregateName,
        call: AggregateCall,
    ) -> Result<Typed, SqlError> {
        // Inside the call, names mean rows again.
        let Some(mut grouping) = self.grouping.take() else {
            let message = "aggregate functions are not allowed here";
            return Err(SqlError::new(code::GROUPING, message));
        };
        let windows = self.windows.take();
        let sets = self.sets.take();
        let parts = self.parts_of(name, call);
        self.windows = windows;
        self.sets = sets;
        let parts = parts.map_err(|e| match &*e.code {
            code::WINDOWING if call.filter.is_none() => {
                let message = "aggregate function calls cannot contain window function calls";
                SqlError::new(code::GROUPING, message)
            }
            _ => e,
        });
        let result = parts.and_then(|(mut parts, making)| {
            if parts
                .iter_mut()
                .any(|(part, _)| self.is_of_rows_around(part))
            {
                return Err(SqlError::unsupported(
                    "an aggregate function of the rows of the query around it",
                ));
            }
            let parts = parts.into_iter().map(|(part, _)| grouping.add(part));
            Ok(making.make(parts.collect()))
        });
        self.grouping = Some(grouping);
        result
    }

    /// Resolves what is in the parentheses of an aggregate function, and in `FILTER` behind it. Also returns the type
    /// of its argument.
    fn aggregate_of(
        &mut self,
        name: AggregateName,
        call: AggregateCall,
    ) -> Result<(Aggregate, Option<Type>), SqlError> {
        let AggregateCall {
            args,
            distinct,
            order,
            filter,
        } = call;
        let kind = match name {
            AggregateName::Of(kind) => kind,
            AggregateName::BoolAnd | AggregateName::AnyValue => AggregateKind::Min,
            AggregateName::BoolOr => AggregateKind::Max,
            _ => return self.list_of(name, call),
        };
        let is_of_bools = matches!(name, AggregateName::BoolAnd | AggregateName::BoolOr);
        // It doesn't change these, but there may be a mistake in it.
        for o in order {
            self.bind_output(&o.expr)?;
            order_options(o)?;
        }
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
            [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))] => {
                let e = self.bind(e)?;
                let ty = e.ty.unwrap_or(match is_of_bools {
                    true => Type::Bool,
                    false => Type::Text,
                });
                Some((self.convert(e, ty, false)?, ty))
            }
            _ => {
                let message = "an aggregate function takes one argument";
                return Err(SqlError::new(code::NO_FUNCTION, message));
            }
        };
        let arg_ty = arg.as_ref().map(|(_, ty)| *ty);
        let ty = match (kind, arg_ty) {
            _ if is_of_bools && arg_ty != Some(Type::Bool) => {
                return Err(no_aggregate(name, &[arg_ty]));
            }
            (AggregateKind::Count, _) => Type::Int8,
            (AggregateKind::Sum, Some(Type::Int2 | Type::Int4)) => Type::Int8,
            (AggregateKind::Sum, Some(ty)) if ty.is_float() => ty,
            (AggregateKind::Avg, Some(ty)) if ty.is_float() => Type::Double,
            (AggregateKind::Sum | AggregateKind::Avg, Some(ty)) if ty.is_number() => Type::Numeric,
            (AggregateKind::Sum | AggregateKind::Avg, Some(Type::Interval | Type::Time)) => {
                Type::Interval
            }
            (AggregateKind::Min | AggregateKind::Max, Some(ty))
                if !matches!(ty, Type::Json | Type::Jsonb)
                    || matches!(name, AggregateName::AnyValue) =>
            {
                ty
            }
            _ => return Err(no_aggregate(name, &[arg_ty])),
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
            listing: None,
            ty,
        };
        Ok((aggregate, arg_ty))
    }

    /// Binds what is in the parentheses of a function. The name of a table stands for its row there, which is only
    /// possible for functions that make JSON of it.
    fn bind_argument(&mut self, e: &ast::Expr, function: &str) -> Result<Typed, SqlError> {
        let takes_rows = matches!(
            function,
            "to_json" | "to_jsonb" | "row_to_json" | "json_agg" | "jsonb_agg"
        );
        match e {
            ast::Expr::Identifier(name) if takes_rows => {
                let row = self.bind_row_as_json(name)?;
                row.map_or_else(|| self.bind(e), Ok)
            }
            e => self.bind(e),
        }
    }

    fn bind_row_as_json(&mut self, name: &Ident) -> Result<Option<Typed>, SqlError> {
        let table = name_of(name);
        if self.scope.find(&table)?.is_some() || self.scope.value_of(&table).is_some() {
            return Ok(None);
        }
        let Some(found) = self.scope.table(&table) else {
            return Ok(None);
        };
        let columns = found.table.columns().iter();
        // Two columns of a subquery can have the same name.
        let columns: Vec<_> = columns
            .enumerate()
            .filter(|(_, c)| !c.is_dropped())
            .map(|(index, c)| (c.name.clone(), found.table.name_of_position(index)))
            .collect();
        let mut parts = Vec::new();
        for (column, position) in columns {
            let path = vec![name.clone(), Ident::with_quote('"', position)];
            let value = self.bind(&ast::Expr::CompoundIdentifier(path))?;
            parts.push(Expr::Const(Value::Text(column)));
            parts.push(self.as_json_value(value)?);
        }
        let row = Expr::Call(Function::JsonOf(JsonForm::Row), parts);
        Ok(Some(Typed::new(row, Type::Json)))
    }

    /// Makes a text of the name of a member.
    fn as_json_name(&mut self, e: Typed) -> Result<Expr, SqlError> {
        let ty = e.ty.unwrap_or(Type::Text);
        if matches!(ty, Type::Json | Type::Jsonb) || ty.element().is_some() {
            let message = "key value must be scalar, not array, composite, or json";
            return Err(SqlError::new(code::INVALID_PARAMETER, message));
        }
        let e = with_spaces(Typed::new(self.convert(e, ty, false)?, ty));
        let (e, ty) = (e.expr, e.ty.unwrap_or(ty));
        Ok(match ty {
            // They have a T in the middle here too.
            Type::Timestamp | Type::Timestamptz => {
                let json = Expr::Call(Function::ToJson(ty), vec![e]);
                let nowhere = Expr::Const(Value::array(Vec::new())?);
                Expr::Call(Function::Pure(Pure::JsonTextAt), vec![json, nowhere])
            }
            ty => cast(e, ty, Type::Text),
        })
    }

    /// Makes JSON of a value of any type.
    fn as_json_value(&mut self, e: Typed) -> Result<Expr, SqlError> {
        let ty = e.ty.unwrap_or(Type::Text);
        let e = self.convert(e, ty, false)?;
        Ok(match ty {
            Type::Json => e,
            // Only the system tables know the names.
            Type::Named(_) => {
                let name = cast(e, ty, Type::Text);
                Expr::Call(Function::ToJson(Type::Text), vec![name])
            }
            ty => Expr::Call(Function::ToJson(ty), vec![e]),
        })
    }

    /// Resolves an aggregate function that puts all values together.
    fn list_of(
        &mut self,
        name: AggregateName,
        call: AggregateCall,
    ) -> Result<(Aggregate, Option<Type>), SqlError> {
        let mut args = Vec::new();
        for arg in call.args {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg else {
                return Err(no_aggregate(name, &[]));
            };
            args.push(self.bind_argument(e, name.name())?);
        }
        let types: Vec<_> = args.iter().map(|e| e.ty).collect();
        let (arg, delimiter, ty) = match (name, &mut args[..]) {
            (AggregateName::Bits(_), [Typed { ty, .. }]) if !ty.is_some_and(Type::is_integer) => {
                return Err(no_aggregate(name, &types));
            }
            (AggregateName::Statistic(..), [Typed { ty, .. }])
                if !ty.is_some_and(Type::is_number) =>
            {
                return Err(no_aggregate(name, &types));
            }
            // These are computed as double precision, except for lengths of time.
            (AggregateName::Ordered(Ordered::Between) | AggregateName::Statistic(..), [value])
                if value.ty != Some(Type::Interval)
                    && (matches!(name, AggregateName::Ordered(_))
                        || value.ty.is_some_and(Type::is_float)) =>
            {
                if value.ty.is_some_and(|ty| !ty.is_number()) {
                    return Err(no_aggregate(name, &types));
                }
                let value = self.convert(value.clone(), Type::Double, false)?;
                (value, None, array_of(Type::Double)?)
            }
            (
                AggregateName::ArrayAgg
                | AggregateName::Bits(_)
                | AggregateName::Ordered(_)
                | AggregateName::Statistic(..),
                [value],
            ) => {
                let ty = value.ty.unwrap_or(Type::Text);
                (self.convert(value.clone(), ty, false)?, None, array_of(ty)?)
            }
            (AggregateName::StringAgg, [value, delimiter])
                if types.iter().flatten().all(|ty| ty.is_text()) =>
            {
                let value = self.convert(value.clone(), Type::Text, false)?;
                let delimiter = self.convert(delimiter.clone(), Type::Text, false)?;
                (value, Some(delimiter), Type::Text)
            }
            (AggregateName::JsonAgg(_), [value]) => {
                let ty = value.ty.unwrap_or(Type::Text);
                match ty.array() {
                    Some(array) if ty != Type::Json => {
                        (self.convert(value.clone(), ty, false)?, None, array)
                    }
                    _ if call.distinct => {
                        return Err(SqlError::unsupported(format!(
                            "{} with DISTINCT of {ty}",
                            name.name()
                        )));
                    }
                    _ => (
                        self.as_json_value(value.clone())?,
                        None,
                        array_of(Type::Json)?,
                    ),
                }
            }
            (AggregateName::JsonObjectAgg(_), [key, value]) if !call.distinct => {
                let args = vec![
                    self.as_json_name(key.clone())?,
                    self.as_json_value(value.clone())?,
                ];
                let member = Expr::Call(Function::JsonMember, args);
                (member, None, array_of(Type::Json)?)
            }
            _ => return Err(no_aggregate(name, &types)),
        };
        // The row of a table has no type here. It is JSON at once, but not for who writes it.
        let is_row = matches!(&arg, Expr::Call(Function::JsonOf(JsonForm::Row), _))
            && matches!(
                call.args[0],
                FunctionArg::Unnamed(FunctionArgExpr::Expr(ast::Expr::Identifier(_)))
            );
        let arg_ty = if is_row { Some(Type::TEXTS) } else { types[0] };
        let mut order = Vec::new();
        for o in call.order {
            let (descending, nulls_first) = order_options(o)?;
            if call.distinct {
                // Compared as text first, because a subquery is not identical to another one.
                let first = FunctionArg::Unnamed(FunctionArgExpr::Expr(o.expr.clone()));
                let is_value =
                    call.args[0] == first || self.bind_output(&o.expr)?.0.is_identical(&arg);
                if is_value {
                    order.push((Expr::Const(Value::Null), descending, nulls_first));
                    continue;
                }
                let message = "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list";
                return Err(SqlError::new(code::BAD_REFERENCE, message));
            }
            let (e, _) = self.bind_output(&o.expr)?;
            order.push((e, descending, nulls_first));
        }
        if call.distinct && order.is_empty() {
            order.push((Expr::Const(Value::Null), false, false));
        }
        let filter = call.filter;
        let filter = filter.map(|e| self.bind_condition(e, "FILTER"));
        let aggregate = Aggregate {
            kind: AggregateKind::List,
            arg: Some(arg),
            distinct: call.distinct,
            listing: Some(ListPlan {
                order,
                delimiter,
                filter: filter.transpose()?,
            }),
            ty,
        };
        Ok((aggregate, arg_ty))
    }
}

/// What stands in a call of an aggregate function, and behind it.
#[derive(Clone, Copy)]
struct AggregateCall<'a> {
    args: &'a [FunctionArg],
    distinct: bool,
    order: &'a [ast::OrderByExpr],
    filter: Option<&'a ast::Expr>,
}

fn no_aggregate(name: AggregateName, types: &[Option<Type>]) -> SqlError {
    no_function_of(name.name(), types)
}

/// A call of a function that returns rows in the output of a query. `E` is how it finds its arguments in a row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SetCall<E> {
    pub function: SetFunction,
    pub args: Vec<E>,
    pub ty: Type,
}

impl SetCall<Typed> {
    /// Whether one can stand for the other.
    fn is_identical(&self, other: &Self) -> bool {
        self == other
            && self
                .args
                .iter()
                .zip(&other.args)
                .all(|(a, b)| a.is_identical(b))
            && !self.args.iter().any(|e| e.expr.has(Expr::is_random))
    }
}

/// Postgres doesn't have them where not all expressions are computed.
fn refuse_sets(list: &[Typed], what: &str) -> Result<(), SqlError> {
    let is_set = |e: &Expr| e.columns().iter().any(|index| *index >= FIRST_SET);
    if list.iter().any(|e| is_set(&e.expr)) {
        let message = format!("set-returning functions are not allowed in {what}");
        return Err(SqlError::new(code::UNSUPPORTED, message));
    }
    Ok(())
}

/// The columns from this one on stand for the results of [`SetCall`]s.
pub(crate) const FIRST_SET: usize = FIRST_WINDOW + usize::MAX / 4;

/// Its rows are the items of an array.
const LISTENING: &str = "pg_listening_channels";

/// The functions that return rows, by their names.
pub(crate) fn set_function(name: &str) -> Option<SetFunction> {
    Some(match name {
        "generate_series" => SetFunction::Series,
        "generate_subscripts" => SetFunction::Subscripts,
        "unnest" | LISTENING => SetFunction::Unnest,
        "json_array_elements" | "jsonb_array_elements" => SetFunction::Json(JsonRows::Items),
        "json_array_elements_text" | "jsonb_array_elements_text" => {
            SetFunction::Json(JsonRows::ItemTexts)
        }
        "json_object_keys" | "jsonb_object_keys" => SetFunction::Json(JsonRows::Names),
        "json_each" | "jsonb_each" => SetFunction::Json(JsonRows::EachMember),
        "json_each_text" | "jsonb_each_text" => SetFunction::Json(JsonRows::EachText),
        "regexp_matches" => SetFunction::Pattern(PatternRows::Matches),
        "regexp_split_to_table" => SetFunction::Pattern(PatternRows::Parts),
        "string_to_table" => SetFunction::Pattern(PatternRows::Texts),
        "pg_partition_ancestors" => SetFunction::Nothing,
        "pg_options_to_table" => SetFunction::Options,
        _ => return None,
    })
}

/// Finds a table by the name in front of a column, such as `accounts` or `public.accounts`.
pub(crate) fn table_of<'a>(
    scope: &'a Scope,
    schema: Option<&str>,
    name: &str,
) -> Result<&'a NamedTable, SqlError> {
    find_table(scope, schema, name)?.ok_or_else(|| {
        let schema = schema.map(|s| format!("{s}.")).unwrap_or_default();
        let message = format!("missing FROM-clause entry for table \"{schema}{name}\"");
        SqlError::new(code::NO_TABLE, message)
    })
}

/// Finds a table by the name in front of a column.
fn find_table<'s>(
    scope: &'s Scope,
    schema: Option<&str>,
    name: &str,
) -> Result<Option<&'s NamedTable>, SqlError> {
    let is_it = |t: &&NamedTable| {
        t.name == name && schema.is_none_or(|schema| t.schema.as_deref() == Some(schema))
    };
    let mut found = scope.tables().filter(is_it);
    let first = found.next();
    match found.next() {
        Some(_) => {
            let message = format!("table reference \"{name}\" is ambiguous");
            Err(SqlError::new(code::AMBIGUOUS_ALIAS, message))
        }
        None => Ok(first),
    }
}

fn null() -> Typed {
    Typed::maybe(Expr::Const(Value::Null), None)
}

/// Refuses the argument of a function with two columns, such as names and values, if it isn't the same each time. These
/// are computed one after the other.
fn check_same_each_time(function: &str, arg: &Expr) -> Result<(), SqlError> {
    let mut varies = false;
    arg.clone().visit(&mut |e| {
        varies |= matches!(
            e,
            Expr::Call(
                Function::Random
                    | Function::Clock
                    | Function::UuidV4
                    | Function::UuidV7
                    | Function::UuidV7Beside,
                _
            )
        ) || matches!(e, Expr::Catalog(function, ..) if function.has_effect());
    });
    match varies {
        true => {
            let what = format!("{function} of a value that is different each time");
            Err(SqlError::unsupported(what))
        }
        false => Ok(()),
    }
}

fn plus(e: Expr, n: i64, ty: Type) -> Expr {
    let n = Expr::Const(Value::Int(n));
    Expr::Arith(ArithOp::Add, e.into(), n.into(), ty)
}

/// If `SET (a, b) = …` has more or fewer values than columns.
pub(crate) fn wrong_number_of_values() -> SqlError {
    let message = "number of columns does not match number of values";
    SqlError::new(code::SYNTAX, message)
}

pub(crate) fn cast(expr: Expr, from: Type, to: Type) -> Expr {
    if from == to {
        return expr;
    }
    // They only differ in what the client gets.
    if let (Type::Char(_), Type::Text | Type::Char(_)) | (Type::Letter, Type::Text) = (from, to) {
        return expr;
    }
    // The number of a letter isn't what it says.
    let from = match (from, to) {
        (Type::Letter, Type::Int4) => from,
        _ => from.without_length(),
    };
    // Only the system tables know the names.
    let by_name = match (from, to) {
        (Type::Named(of), Type::Text) => Some(match of {
            Named::Relation => CatalogFunction::RelationName,
            Named::Type => CatalogFunction::TypeName,
            Named::Schema => CatalogFunction::SchemaName,
            Named::Role => CatalogFunction::RoleTitle,
            Named::Function => CatalogFunction::FunctionName,
        }),
        (Type::Text, Type::Named(of)) => Some(match of {
            Named::Relation => CatalogFunction::Relation,
            Named::Type => CatalogFunction::TypeNamed,
            Named::Schema => CatalogFunction::SchemaNamed,
            Named::Role => CatalogFunction::RoleNamed,
            Named::Function => CatalogFunction::FunctionNamed,
        }),
        _ => None,
    };
    if let Some(function) = by_name {
        return Expr::Catalog(function, vec![expr], Known::default());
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
        Expr::Call(Function::Pure(_), args) => args.iter().all(|e| matches!(e, Expr::Const(_))),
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

/// A `char(n)` as a text with the spaces up to its length.
fn with_spaces(e: Typed) -> Typed {
    if e.ty == Some(Type::Letter) {
        return e.into_text();
    }
    let Some(Type::Char(length)) = e.ty else {
        return e;
    };
    if length == 0 {
        return e.into_text();
    }
    let args = vec![e.expr, Expr::Const(Value::Int(length.into()))];
    Typed::new(Expr::Call(Function::Pure(Pure::PadRight), args), Type::Text)
}

fn type_name(ty: Option<Type>) -> &'static str {
    ty.map_or("unknown", Type::name)
}

/// Those of a name that take arguments of these types, if they have the most equal types.
fn best_signatures(
    all: &'static [Signature],
    name: &str,
    args: &[Option<Type>],
) -> Vec<&'static Signature> {
    let mut best: Vec<&Signature> = Vec::new();
    let mut most = 0;
    for signature in all {
        let (known, types, ..) = signature;
        let pairs = || args.iter().zip(*types);
        let fits =
            |(own, ty): (&Option<Type>, &Type)| own.is_none_or(|own| converts(own, *ty, false));
        if *known != name || types.len() != args.len() || !pairs().all(fits) {
            continue;
        }
        let count = pairs().filter(|(own, ty)| **own == Some(**ty)).count();
        if count > most {
            best.clear();
            most = count;
        }
        if count == most {
            best.push(signature);
        }
    }
    // What has no type yet is taken for a text if that is possible.
    for (index, _) in args.iter().enumerate().filter(|(_, ty)| ty.is_none()) {
        let takes_text = |(_, types, ..): &&Signature| types[index] == Type::Text;
        if best.len() > 1 && best.iter().any(takes_text) {
            best.retain(takes_text);
        }
    }
    best
}

/// JSON that a function of this name makes, which is a `jsonb` or a `json`.
fn as_json(json: Expr, function: &str) -> Typed {
    match function.starts_with("jsonb") || function == "to_jsonb" {
        true => Typed::new(cast(json, Type::Json, Type::Jsonb), Type::Jsonb),
        false => Typed::new(json, Type::Json),
    }
}

/// Whether a value becomes one of another type without a cast. `assign` is for storing it in a column.
fn converts(from: Type, to: Type, assign: bool) -> bool {
    if let (Type::Array(from), Type::Array(to)) = (from, to) {
        return converts(from.ty(), to.ty(), assign);
    }
    let rank = |ty| match ty {
        Type::Int2 => Some(0),
        Type::Int4 => Some(1),
        Type::Int8 => Some(2),
        Type::Numeric => Some(3),
        Type::Real => Some(4),
        Type::Double => Some(5),
        _ => None,
    };
    match (rank(from), rank(to)) {
        _ if from == to => true,
        _ if let Type::Char(_) | Type::Letter = from => to.is_text(),
        _ if let Type::Char(_) | Type::Letter = to => assign,
        (Some(from), Some(to)) => assign || from < to,
        _ if from.is_moment() && to.is_moment() => assign || wider_moment(from, to) == to,
        _ if to == Type::Time => {
            assign && (from == Type::Interval || from.is_moment() && from != Type::Date)
        }
        _ if to == Type::Interval => from == Type::Time,
        (_, _) if from == Type::Jsonb && to == Type::Json => assign,
        (_, _) if from == Type::Json && to == Type::Jsonb => assign,
        _ if to.is_oid() => from.is_oid() || from.is_integer(),
        _ if from.is_oid() && matches!(to, Type::Int4 | Type::Int8) => assign,
        _ => assign && to == Type::Text,
    }
}

fn no_subscripts(ty: Option<Type>) -> SqlError {
    let ty = type_name(ty);
    let message = format!("cannot subscript type {ty} because it does not support subscripting");
    SqlError::new(code::TYPE_MISMATCH, message)
}

/// The one of two dates or times that the other one becomes when they are compared.
fn wider_moment(a: Type, b: Type) -> Type {
    let order = [Type::Timestamptz, Type::Timestamp];
    let wider = order.into_iter().find(|ty| [a, b].contains(ty));
    wider.unwrap_or(Type::Date)
}

/// Whether an exact number is compared with exact and floating point numbers. If all became floating point numbers, large
/// exact ones that differ could be equal. Or a `varchar` is compared with a `char(n)` and another text, because the spaces
/// at its end only count for the second one. A random value can't be computed for each of them, so it stays as it is.
fn needs_pairs(list: &mut [Typed]) -> bool {
    let [value, others @ ..] = list else {
        return false;
    };
    let has = |is: fn(Type) -> bool| others.iter().any(|e| e.ty.is_some_and(is));
    let is_mixed =
        value.ty.is_some_and(Type::is_exact) && has(Type::is_exact) && has(Type::is_float)
            || value.is_varchar && others.iter().any(is_char) && !others.iter().all(is_char);
    let mut is_random = false;
    if is_mixed {
        value.expr.visit(&mut |e| is_random |= e.is_random());
    }
    is_mixed && !is_random
}

/// Whether a column was made as `varchar(n)`.
pub(crate) fn is_varchar(column: &Column) -> bool {
    matches!(column.limit, Limit::Length(_)) && column.ty == Type::Text
}

fn is_char(e: &Typed) -> bool {
    matches!(e.ty, Some(Type::Char(_)))
}

/// Removes the spaces at the end of each `varchar` that is compared with a `char(n)`, because they count for nothing
/// there. The first one is compared with each of the others. See [`needs_pairs`] for a `varchar` between others.
fn without_spaces(mut list: Vec<Typed>) -> Vec<Typed> {
    let Some((first, others)) = list.split_first_mut() else {
        return list;
    };
    let trim = |e: &mut Typed| {
        let ty = Type::Char(0);
        let expr = std::mem::replace(&mut e.expr, Expr::Const(Value::Null));
        *e = Typed::new(cast(expr, Type::Text, ty), ty);
    };
    if is_char(first) {
        others.iter_mut().filter(|e| e.is_varchar).for_each(trim);
    } else if first.is_varchar && !others.is_empty() && others.iter().all(is_char) {
        trim(first);
    }
    list
}

/// Whether both are numbers in the system tables, or one is and the other an integer.
fn are_oids(a: Type, b: Type) -> bool {
    let fits = |ty: Type| ty.is_oid() || ty.is_integer();
    (a.is_oid() || b.is_oid()) && fits(a) && fits(b)
}

/// Whether values of these types can be compared with each other.
fn are_comparable(a: Type, b: Type) -> bool {
    a == b
        || a.is_text() && b.is_text()
        || a.is_number() && b.is_number()
        || a.is_moment() && b.is_moment()
        || are_oids(a, b)
}

/// The type of arrays with items of this type.
fn array_of(ty: Type) -> Result<Type, SqlError> {
    ty.array().ok_or_else(|| match ty {
        Type::Named(_) => SqlError::unsupported(format!("an array of {ty}"))
            .hint("Make a text or an oid of each item."),
        _ => SqlError::unsupported("an array with more than one dimension"),
    })
}

/// The type of the only column of a subquery.
fn only_column(select: &Select) -> Result<Type, SqlError> {
    let message = match &select.columns[..] {
        [column] => return Ok(column.ty),
        [] => "subquery has too few columns",
        _ => "subquery has too many columns",
    };
    Err(SqlError::new(code::SYNTAX, message))
}

fn compare_op(op: &BinaryOperator) -> Option<CompareOp> {
    Some(match op {
        BinaryOperator::Eq => CompareOp::Equal,
        BinaryOperator::NotEq => CompareOp::NotEqual,
        BinaryOperator::Lt => CompareOp::Less,
        BinaryOperator::LtEq => CompareOp::LessOrEqual,
        BinaryOperator::Gt => CompareOp::Greater,
        BinaryOperator::GtEq => CompareOp::GreaterOrEqual,
        _ => return None,
    })
}

/// What compares a text with an array of patterns, if the operator is for patterns.
fn pattern_op(op: &BinaryOperator, is_all: bool) -> Option<Function> {
    let name = op.to_string();
    let is_negated = name.starts_with('!');
    let is_regex = match name.trim_start_matches('!').trim_end_matches('*') {
        "~" => true,
        "~~" => false,
        _ => return None,
    };
    Some(Function::MatchesAny {
        is_regex,
        ignore_case: name.ends_with('*'),
        is_negated,
        is_all,
    })
}

/// The operator that `OPERATOR(pg_catalog.~)` means. `None` if it isn't one of those that can be written so.
fn named_operator(names: &[String]) -> Option<BinaryOperator> {
    let name = match names {
        [name] => name,
        [schema, name] if schema == "pg_catalog" => name,
        _ => return None,
    };
    Some(match name.as_str() {
        "=" => BinaryOperator::Eq,
        "<>" | "!=" => BinaryOperator::NotEq,
        "<" => BinaryOperator::Lt,
        "<=" => BinaryOperator::LtEq,
        ">" => BinaryOperator::Gt,
        ">=" => BinaryOperator::GtEq,
        "+" => BinaryOperator::Plus,
        "-" => BinaryOperator::Minus,
        "*" => BinaryOperator::Multiply,
        "/" => BinaryOperator::Divide,
        "%" => BinaryOperator::Modulo,
        "||" => BinaryOperator::StringConcat,
        "~~" => BinaryOperator::PGLikeMatch,
        "~~*" => BinaryOperator::PGILikeMatch,
        "!~~" => BinaryOperator::PGNotLikeMatch,
        "!~~*" => BinaryOperator::PGNotILikeMatch,
        "~" => BinaryOperator::PGRegexMatch,
        "~*" => BinaryOperator::PGRegexIMatch,
        "!~" => BinaryOperator::PGRegexNotMatch,
        "!~*" => BinaryOperator::PGRegexNotIMatch,
        _ => return None,
    })
}

/// Nobody can say whether two texts of JSON are the same.
fn check_comparable(op: &str, ty: Type) -> Result<(), SqlError> {
    match ty {
        Type::Json => Err(no_operator(op, Some(ty), Some(ty)).hint("Use jsonb.")),
        _ => Ok(()),
    }
}

fn no_operator(op: &str, a: Option<Type>, b: Option<Type>) -> SqlError {
    let (a, b) = (type_name(a), type_name(b));
    let message = format!("operator does not exist: {a} {op} {b}");
    SqlError::new(code::NO_FUNCTION, message)
}

/// The type of a new column of a table.
pub(crate) fn stored_type(ty: &DataType, types: &Types) -> Result<(Type, Limit), SqlError> {
    let (known, limit) = column_type(ty, types)?;
    let refusal = || SqlError::unsupported(format!("a column of type {ty}"));
    if let Type::Vector(_) = known {
        return Err(refusal().hint("It is only for system tables. Use an array."));
    }
    if let DataType::Custom(name, _) = ty
        && function_name(name).as_deref() == Some("name")
    {
        return Err(refusal().hint("Use text."));
    }
    if known.element().unwrap_or(known).is_oid() {
        return Err(refusal().hint("It is only for system tables. Use bigint."));
    }
    Ok((known, limit))
}

fn bad_length(ty: &DataType) -> SqlError {
    let message = format!("{ty} must have a length from 1 to 10485760");
    SqlError::new(code::INVALID_PARAMETER, message)
}

/// The type that a type name in SQL stands for.
pub(crate) fn column_type(ty: &DataType, types: &Types) -> Result<(Type, Limit), SqlError> {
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
        DataType::Char(length) | DataType::Character(length) => match length {
            None => (Type::Char(1), Limit::Char(1)),
            Some(ast::CharacterLength::IntegerLength { length, unit: None })
                if (1..=10_485_760).contains(length) =>
            {
                (Type::Char(*length as u32), Limit::Char(*length as u32))
            }
            Some(_) => return Err(bad_length(ty)),
        },
        DataType::Varchar(length) | DataType::CharacterVarying(length) => {
            let limit = match length {
                None => Limit::None,
                Some(ast::CharacterLength::IntegerLength { length, unit: None })
                    if (1..=10_485_760).contains(length) =>
                {
                    Limit::Length(*length as u32)
                }
                Some(_) => return Err(bad_length(ty)),
            };
            (Type::Text, limit)
        }
        DataType::Uuid => (Type::Uuid, Limit::None),
        DataType::Timestamp(digits, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz) => {
            (Type::Timestamptz, Limit::of_seconds(*digits))
        }
        DataType::Timestamp(digits, _) => (Type::Timestamp, Limit::of_seconds(*digits)),
        DataType::Time(digits, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            (Type::Time, Limit::of_seconds(*digits))
        }
        DataType::Real | DataType::Float4 => (Type::Real, Limit::None),
        DataType::Float8 | DataType::DoublePrecision => (Type::Double, Limit::None),
        DataType::Float(info) => match info {
            ExactNumberInfo::None | ExactNumberInfo::Precision(25..=53) => {
                (Type::Double, Limit::None)
            }
            ExactNumberInfo::Precision(1..=24) => (Type::Real, Limit::None),
            _ => {
                let message = "precision for type float must be from 1 to 53 bits";
                return Err(SqlError::new(code::INVALID_PARAMETER, message));
            }
        },
        DataType::Bytea => (Type::Bytea, Limit::None),
        DataType::Date => (Type::Date, Limit::None),
        DataType::JSON => (Type::Json, Limit::None),
        DataType::JSONB => (Type::Jsonb, Limit::None),
        DataType::Interval {
            fields: None,
            precision,
        } => (Type::Interval, Limit::of_seconds(*precision)),
        // `integer[]` and `integer ARRAY`
        DataType::Array(
            ast::ArrayElemTypeDef::SquareBracket(element, _)
            | ast::ArrayElemTypeDef::Qualified(element, _),
        ) => {
            // The limit is for each item.
            let (element, limit) = column_type(element, types)?;
            if let Type::Char(_) | Type::Letter = element {
                return Err(SqlError::unsupported(format!("type {ty}")).hint("Use text[]."));
            }
            (array_of(element)?, limit)
        }
        DataType::Regclass => (Type::Named(Named::Relation), Limit::None),
        // `pg_catalog.int4`, `oid` and the like.
        DataType::Custom(name, modifiers)
            if modifiers.is_empty()
                && let Some(known) = function_name(name).and_then(|name| type_named(&name)) =>
        {
            (known, Limit::None)
        }
        DataType::Custom(name, modifiers)
            if modifiers.is_empty()
                && let Ok((schema, name)) = split_name(name)
                && let Some(made) = types.find(schema.as_deref(), &name) =>
        {
            (Type::Enum(made.ty), Limit::None)
        }
        _ => {
            // Those that Postgres has too.
            const MISSING: [&str; 26] = [
                "bit",
                "box",
                "cidr",
                "circle",
                "inet",
                "int4range",
                "int8range",
                "jsonpath",
                "line",
                "lseg",
                "macaddr",
                "macaddr8",
                "money",
                "numrange",
                "path",
                "pg_lsn",
                "point",
                "polygon",
                "refcursor",
                "regprocedure",
                "timetz",
                "tsquery",
                "tsrange",
                "tstzrange",
                "tsvector",
                "xml",
            ];
            let error = match ty {
                DataType::Custom(name, _)
                    if !function_name(name).is_some_and(|name| MISSING.contains(&&*name)) =>
                {
                    let message = format!("type \"{name}\" does not exist");
                    SqlError::new(code::NO_SETTING, message)
                }
                ty => SqlError::unsupported(format!("type {ty}")),
            };
            return Err(error.hint(
                "The types are boolean, smallint, integer, bigint, numeric, real, double precision, \
                 text, varchar, char, bytea, uuid, timestamptz, timestamp, date, time, interval, json and jsonb.",
            ));
        }
    })
}

/// The parser takes the name in `t.a[1]` apart into `t` and `.a`. This puts it together again.
pub(super) fn name_with_dots(
    root: &ast::Expr,
    names: &[ast::AccessExpr],
) -> Option<Vec<ast::Ident>> {
    let ast::Expr::Identifier(first) = root else {
        return None;
    };
    let rest = names.iter().map(|name| match name {
        ast::AccessExpr::Dot(ast::Expr::Identifier(name)) => Some(name.clone()),
        _ => None,
    });
    iter::once(Some(first.clone())).chain(rest).collect()
}

#[cfg(test)]
mod tests;
