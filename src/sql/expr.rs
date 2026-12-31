//! Expressions after their names and types have been resolved, and how to compute them.

use std::borrow::Cow;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use bigdecimal::{BigDecimal, RoundingMode, Zero};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::catalog::Limit;
use super::encoding;
use super::error::{SqlError, code};
use super::float::{Double, Real};
use super::functions::{Pure, check_percentile, format, split};
use super::json;
use super::memory::size_of_values;
use super::pattern;
use super::select::subquery::{Answer, Answers, ValueSet};
use super::settings::{checked, no_setting, setting};
use super::system::{CatalogFunction, Known};
use super::value::{MAX_SCALE, Type, Value, check_numeric, date, integer};

/// The most bytes that `||` makes. Queries within queries can double a text at every level, and running out of
/// memory would end the whole process. No row that is stored can have as much.
const MAX_TEXT: usize = 16 << 20;
/// With as many constants, looking for a value among them one by one takes longer than in a table of hashes.
const MANY: usize = 8;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum Expr {
    Const(Value),
    /// A statement parameter, from 0. [`Expr::fill`] replaces it before anything is computed.
    Param(usize),
    Column(usize),
    Cast(Box<Expr>, Type, Type),
    /// Both sides have the type of the result.
    Arith(ArithOp, Box<Expr>, Box<Expr>, Type),
    /// Both sides have the same type.
    Compare(CompareOp, Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    IsNull(Box<Expr>),
    /// Unlike `=`, this treats null as a value.
    IsSame(Box<Expr>, Box<Expr>),
    In(Box<Expr>, Vec<Expr>),
    Like {
        text: Box<Expr>,
        pattern: Box<Expr>,
        ignore_case: bool,
    },
    /// Whether a text has a part that a regular expression describes.
    Matches {
        text: Box<Expr>,
        pattern: Box<Expr>,
        ignore_case: bool,
    },
    /// An array of these.
    Array(Vec<Expr>),
    /// `(a, b)`. It can only be on both sides of a [`Self::Compare`] and in all items of a [`Self::In`], before an
    /// [`Self::InSubquery`] or [`Self::InSet`], and what such a subquery returns. Its value is an array with items of
    /// different types.
    Row(Vec<Expr>),
    /// `value op ANY (array)`, or with `ALL`.
    Quantified {
        op: CompareOp,
        is_all: bool,
        value: Box<Expr>,
        array: Box<Expr>,
    },
    /// Whether a value lies between two others. It is computed only once.
    Between(Box<Expr>, Box<Expr>, Box<Expr>),
    Case(Vec<(Expr, Expr)>, Box<Expr>),
    /// `CASE x WHEN …`, which compares `x` with the first part of each branch.
    Switch(Box<Expr>, Vec<(Expr, Expr)>, Box<Expr>),
    /// The same with many branches of constants. [`Expr::fill`] makes these.
    Lookup(Box<Expr>, Arc<HashMap<Value, Value>>, Box<Expr>),
    Coalesce(Vec<Expr>),
    Call(Function, Vec<Expr>),
    /// A function that says something about tables and the like. No shard of another node gets one, because it doesn't
    /// know them.
    Catalog(CatalogFunction, Vec<Expr>, #[serde(skip)] Known),
    /// The value of a subquery. [`Expr::answer`] replaces it before anything is computed.
    Subquery(usize),
    /// Whether a subquery has a value. [`Expr::answer`] replaces it too.
    InSubquery(Box<Expr>, usize),
    InSet(Box<Expr>, Arc<ValueSet>),
    /// A subquery that has failed, which only matters if its value is needed.
    Failed(Box<SqlError>),
    /// A value of the row around a subquery, by its number in [`Subquery::args`]. [`Expr::fill_outer`]
    /// replaces it.
    ///
    /// [`Subquery::args`]: super::plan::Subquery::args
    Outer(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ArithOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    BitAnd,
    BitOr,
    BitXor,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum CompareOp {
    Equal,
    NotEqual,
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
}

impl CompareOp {
    /// The operator that means the same when its two sides change places.
    pub fn swapped(self) -> Self {
        match self {
            Self::Equal | Self::NotEqual => self,
            Self::Less => Self::Greater,
            Self::LessOrEqual => Self::GreaterOrEqual,
            Self::Greater => Self::Less,
            Self::GreaterOrEqual => Self::LessOrEqual,
        }
    }
}

/// How JSON is put together. Postgres has other spaces in each of these.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum JsonForm {
    Array,
    ArrayWithoutNulls,
    /// An array of objects or arrays, on lines of their own.
    Rows,
    /// Of names and values.
    Object,
    ObjectWithoutNulls,
    /// A row of a table, also of names and values.
    Row,
    /// Of what [`Function::JsonMember`] makes.
    Members,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Function {
    /// The start of the transaction. [`Expr::fill`] replaces it.
    Now,
    UuidV7,
    UuidV4,
    /// `uuidv7_beside(uuid)`: a new id on the same shard as another one.
    UuidV7Beside,
    Abs(Type),
    Lower,
    Upper,
    Length,
    QuoteIdent,
    QuoteLiteral,
    Concat,
    /// The day so many days after another one.
    AddDays,
    SubtractDays,
    /// How many days the first one is after the second.
    DaysBetween,
    /// Turns a pattern for `LIKE` with this escape character into one with a backslash.
    LikeEscape,
    /// Whether a text matches one of the patterns in an array, or with `is_all` each of them.
    MatchesAny {
        /// They are regular expressions, and not patterns for `LIKE`.
        is_regex: bool,
        ignore_case: bool,
        is_negated: bool,
        is_all: bool,
    },
    /// Makes a value fit into a type such as `varchar(5)`.
    Fit(Limit),
    /// A day and a time of that day.
    AtTime,
    Pure(Pure),
    /// Texts and what others look like as text, with the first argument between them. Without nulls.
    ConcatAll,
    /// The highest or the lowest one, without nulls.
    Greatest,
    Least,
    /// Null if the first two are the same, and otherwise the first one, converted to this type.
    NullIf(Type, Type),
    Random,
    /// The time when it is computed.
    Clock,
    /// The time when the statement began. If a statement has it twice, they can differ by some microseconds.
    StatementNow,
    ByteLength,
    /// Bytes as text, and back.
    Encode,
    Decode,
    /// `current_setting` of one that never changes. For the others there is a [`CatalogFunction`].
    Setting,
    /// `set_config` in what older versions have stored.
    SetSetting,
    /// `json_build_object`, whose result is a text here.
    JsonOf(JsonForm),
    /// The same for the values of an array.
    JsonOfList(JsonForm),
    /// A name and a value, for [`JsonForm::Members`].
    JsonMember,
    /// The same for an array with items of this type, which becomes one of JSON.
    ToJsons(Type),
    /// `to_json`: the JSON for a value of this type.
    ToJson(Type),
    /// The item of an array with this number.
    Item,
    /// How many items an array has. `cardinality`
    Cardinality,
    /// The same for the dimension with this number. It is null if there is none. `array_length`
    ArrayLength,
    /// The number of the first item in that dimension.
    ArrayLower,
    /// The items of two arrays. One that is null has none, unless both are.
    ArrayConcat,
    /// `@>`: whether the first array has all items of the second one.
    ArrayContains,
    /// `&&`: whether two arrays have an item in common.
    ArraysOverlap,
    /// The items of an array from one position to another one.
    Slice,
    /// The array without so many items at its end.
    TrimArray,
    /// 1, or null for an array without items.
    ArrayDimensions,
    /// `array_position(array, item, start)`: where the array has an item first, which can be null.
    ArrayPosition,
    /// The same for all places.
    ArrayPositions,
    ArrayRemove,
    ArrayReplace,
    /// `SET a[1] = 5`: the array, the number of the item and its new value.
    PutItem,
    /// `SET a[1:2] = b`: the array, both ends and the array with the new items. It says which ends were given.
    PutSlice(bool, bool),
    /// `SET j['a'][1] = b`: the JSON, the new value and the path. If there is no JSON, it says whether that begins with an
    /// array.
    PutJson(bool),
    /// `array_to_string(array, delimiter, null)`. Nulls are left out if there is nothing to show for them. The type is
    /// that of the items.
    ArrayToText,
    /// An expression without the parentheses around all of it, if the second argument is true.
    Unwrap,
    /// `format`, whose first argument is the pattern.
    FormatText,
    /// `string_to_array`
    TextToArray,
    /// `num_nulls`, and `num_nonnulls` with false.
    CountNulls(bool),
    /// `(a, b) OVERLAPS (c, d)`: whether two times have a part in common.
    Overlaps,
    /// `array_fill` with one dimension.
    ArrayFill,
    ArrayDims,
    /// `width_bucket(x, list)`: how many of the sorted values are not above the first one.
    BucketOf,
}

/// Whether the parentheses in a piece of SQL belong together.
fn is_balanced(sql: &str) -> bool {
    let (mut depth, mut quote) = (0, None);
    for c in sql.chars() {
        match (quote, c) {
            (Some(q), c) => quote = quote.filter(|_| c != q),
            (None, '\'' | '"') => quote = Some(c),
            (None, '(') => depth += 1,
            (None, ')') if depth == 0 => return false,
            (None, ')') => depth -= 1,
            _ => {}
        }
    }
    depth == 0
}

/// Where the columns of a row come from. Rows compute only the columns that are asked for.
pub(crate) type Row<'a> = &'a dyn Columns;

/// See [`Row`]. A function that gives the value of a column is one.
pub(crate) trait Columns {
    fn value(&self, column: usize) -> Value;

    /// The same without a copy, if the value is there already.
    fn look(&self, _column: usize) -> Option<&Value> {
        None
    }
}

impl Columns for &[Value] {
    fn value(&self, column: usize) -> Value {
        self[column].clone()
    }

    fn look(&self, column: usize) -> Option<&Value> {
        self.get(column)
    }
}

impl<F: Fn(usize) -> Value> Columns for F {
    fn value(&self, column: usize) -> Value {
        self(column)
    }
}

impl Expr {
    /// Whether one can stand for the other. Unlike for `==`, 1 and 1.0 are different, because
    /// their sums look different.
    pub fn is_identical(&self, other: &Self) -> bool {
        // The stored form of a number has its decimal places.
        self == other && postcard::to_stdvec(self).ok() == postcard::to_stdvec(other).ok()
    }

    /// Calls `f` on this expression and everything in it, innermost first.
    pub fn visit(&mut self, f: &mut impl FnMut(&mut Self)) {
        match self {
            Self::Const(_)
            | Self::Param(_)
            | Self::Column(_)
            | Self::Subquery(_)
            | Self::Failed(_)
            | Self::Outer(_) => {}
            Self::Cast(e, _, _)
            | Self::Not(e)
            | Self::IsNull(e)
            | Self::InSubquery(e, _)
            | Self::InSet(e, _) => e.visit(f),
            Self::Arith(_, a, b, _)
            | Self::Compare(_, a, b)
            | Self::And(a, b)
            | Self::Or(a, b)
            | Self::IsSame(a, b)
            | Self::Like {
                text: a,
                pattern: b,
                ..
            }
            | Self::Matches {
                text: a,
                pattern: b,
                ..
            }
            | Self::Quantified {
                value: a, array: b, ..
            } => {
                a.visit(f);
                b.visit(f);
            }
            Self::In(e, list) => {
                e.visit(f);
                list.iter_mut().for_each(|e| e.visit(f));
            }
            Self::Lookup(operand, _, otherwise) => {
                operand.visit(f);
                otherwise.visit(f);
            }
            Self::Between(e, low, high) => {
                e.visit(f);
                low.visit(f);
                high.visit(f);
            }
            Self::Switch(operand, branches, otherwise) => {
                operand.visit(f);
                for (value, result) in branches {
                    value.visit(f);
                    result.visit(f);
                }
                otherwise.visit(f);
            }
            Self::Case(branches, otherwise) => {
                for (condition, result) in branches {
                    condition.visit(f);
                    result.visit(f);
                }
                otherwise.visit(f);
            }
            Self::Coalesce(list)
            | Self::Call(_, list)
            | Self::Array(list)
            | Self::Row(list)
            | Self::Catalog(_, list, _) => {
                list.iter_mut().for_each(|e| e.visit(f));
            }
        }
        f(self);
    }

    /// Whether every column in this is one of those that `f` accepts.
    pub fn has_only(&self, f: &impl Fn(usize) -> bool) -> bool {
        self.needs_only(&|e| match e {
            Self::Column(index) => f(*index),
            _ => true,
        })
    }

    /// Whether it needs to know all tables, which shards don't.
    pub fn looks_up(&self) -> bool {
        !self.needs_only(&|e| !matches!(e, Self::Catalog(..)))
    }

    /// Whether the time for one row can be out of proportion to its size.
    pub fn can_take_long(&self) -> bool {
        !self.needs_only(&|e| !matches!(e, Self::Call(Function::Pure(f), _) if f.divides_matches()))
    }

    /// Whether it uses what only the connection knows, such as the numbers that it has got from a sequence.
    pub fn uses_session(&self) -> bool {
        !self.needs_only(&|e| !matches!(e, Self::Catalog(f, ..) if f.is_about_session()))
    }

    /// Whether `f` accepts every [`Expr::Column`], [`Expr::Catalog`] and [`Expr::Call`] in this.
    fn needs_only(&self, f: &impl Fn(&Self) -> bool) -> bool {
        match self {
            Self::Const(_)
            | Self::Param(_)
            | Self::Subquery(_)
            | Self::Failed(_)
            | Self::Outer(_) => true,
            Self::Column(_) => f(self),
            Self::Cast(e, _, _)
            | Self::Not(e)
            | Self::IsNull(e)
            | Self::InSubquery(e, _)
            | Self::InSet(e, _) => e.needs_only(f),
            Self::Arith(_, a, b, _)
            | Self::Compare(_, a, b)
            | Self::And(a, b)
            | Self::Or(a, b)
            | Self::IsSame(a, b)
            | Self::Like {
                text: a,
                pattern: b,
                ..
            }
            | Self::Matches {
                text: a,
                pattern: b,
                ..
            }
            | Self::Quantified {
                value: a, array: b, ..
            } => a.needs_only(f) && b.needs_only(f),
            Self::Lookup(a, _, b) => a.needs_only(f) && b.needs_only(f),
            Self::In(e, list) => e.needs_only(f) && list.iter().all(|e| e.needs_only(f)),
            Self::Between(e, low, high) => [e, low, high].iter().all(|e| e.needs_only(f)),
            Self::Switch(operand, branches, otherwise) => {
                let mut branches = branches.iter();
                operand.needs_only(f)
                    && branches.all(|(a, b)| a.needs_only(f) && b.needs_only(f))
                    && otherwise.needs_only(f)
            }
            Self::Case(branches, otherwise) => {
                let mut branches = branches.iter();
                branches.all(|(a, b)| a.needs_only(f) && b.needs_only(f)) && otherwise.needs_only(f)
            }
            Self::Catalog(_, list, _) | Self::Call(_, list) => {
                f(self) && list.iter().all(|e| e.needs_only(f))
            }
            Self::Coalesce(list) | Self::Array(list) | Self::Row(list) => {
                list.iter().all(|e| e.needs_only(f))
            }
        }
    }

    /// The columns in this, as often as it names them.
    pub fn columns(&self) -> Vec<usize> {
        let columns = RefCell::new(Vec::new());
        self.has_only(&|index| {
            columns.borrow_mut().push(index);
            true
        });
        columns.into_inner()
    }

    /// Gives all rows of a statement the same `statement_timestamp()`, if they fill in their expressions one by one.
    pub fn fill_statement_time(&mut self, time: &Value) {
        self.visit(&mut |e| {
            if let Self::Call(Function::StatementNow, _) = e {
                *e = Self::Const(time.clone());
            }
        });
    }

    /// Puts in the parameters and the time of the statement.
    pub fn fill(&mut self, params: &[Value], now: &Value) {
        self.fill_with(params, now, None);
    }

    /// The same, and also puts in what is known about all tables.
    pub fn fill_with(
        &mut self,
        params: &[Value],
        now: &Value,
        know: Option<&dyn Fn(CatalogFunction) -> Known>,
    ) {
        self.visit(&mut |e| match e {
            Self::Param(index) => *e = Self::Const(params[*index].clone()),
            Self::Call(Function::Now, _) => *e = Self::Const(now.clone()),
            Self::Call(Function::StatementNow, _) => {
                let time = chrono::Utc::now().timestamp_micros();
                *e = Self::Const(Value::Timestamptz(time));
            }
            Self::Catalog(function, _, known) => {
                if let Some(know) = know {
                    *known = know(*function);
                }
                e.simplify();
            }
            e => e.simplify(),
        });
    }

    /// Computes what is the same for every row once, and looks for a value in it like for one in a set, which an
    /// index can help with. What this is made of must be as simple as possible already.
    fn simplify(&mut self) {
        let is_const = |e: &Self| matches!(e, Self::Const(_));
        match self {
            Self::Array(list) if list.iter().all(is_const) => {}
            Self::Cast(e, ..) if is_const(e) => {}
            Self::Arith(_, a, b, _) if is_const(a) && is_const(b) => {}
            Self::Catalog(_, list, _) if list.iter().all(is_const) => {}
            Self::In(value, list)
                if list.len() >= MANY
                    && list.iter().all(|e| match e {
                        Self::Row(items) => items.iter().all(is_const),
                        e => is_const(e),
                    }) =>
            {
                let value = std::mem::replace(&mut **value, Self::Const(Value::Null));
                let items = list.drain(..).filter_map(Self::into_const);
                let set = match value {
                    Self::Row(_) => ValueSet::of_rows(items),
                    _ => items.collect(),
                };
                *self = Self::InSet(value.into(), Arc::new(set));
                return;
            }
            Self::Switch(operand, branches, otherwise)
                if branches.len() >= MANY
                    && branches.iter().all(|(a, b)| is_const(a) && is_const(b)) =>
            {
                let mut results = HashMap::with_capacity(branches.len());
                for (value, result) in branches.drain(..) {
                    // Nothing is equal to null, and only the first one that is equal counts.
                    if let (Some(value), Some(result)) = (value.into_const(), result.into_const())
                        && !value.is_null()
                    {
                        results.entry(value).or_insert(result);
                    }
                }
                let [operand, otherwise] = [operand, otherwise]
                    .map(|e| std::mem::replace(&mut **e, Self::Const(Value::Null)).into());
                *self = Self::Lookup(operand, Arc::new(results), otherwise);
                return;
            }
            Self::Quantified {
                op: op @ (CompareOp::Equal | CompareOp::NotEqual),
                is_all,
                value,
                array,
            } if *is_all == (*op == CompareOp::NotEqual) => {
                if let Self::Const(Value::Array(items)) = &**array {
                    let set = Arc::new(items.iter().cloned().collect());
                    let value = std::mem::replace(&mut **value, Self::Const(Value::Null));
                    let found = Self::InSet(value.into(), set);
                    *self = if *is_all {
                        Self::Not(found.into())
                    } else {
                        found
                    };
                }
                return;
            }
            _ => return,
        }
        // An error only matters if a row needs the value.
        if let Some(Ok(value)) = self.constant() {
            *self = Self::Const(value);
        }
    }

    fn into_const(self) -> Option<Value> {
        match self {
            Self::Const(value) => Some(value),
            Self::Row(items) => {
                let items = items.into_iter().map(Self::into_const);
                Some(Value::Array(items.collect::<Option<_>>()?))
            }
            _ => None,
        }
    }

    /// Whether it is a function that returns something else every time.
    pub fn is_random(&self) -> bool {
        use Function::{Clock, Random, UuidV4, UuidV7, UuidV7Beside};
        match self {
            Self::Call(UuidV7 | UuidV4 | UuidV7Beside | Random | Clock, _) => true,
            Self::Catalog(function, _, _) => function.has_effect(),
            _ => false,
        }
    }

    /// Whether it can be computed for every row.
    pub fn cannot_fail(&self) -> bool {
        let all = |parts: &[Self]| parts.iter().all(Self::cannot_fail);
        match self {
            Self::Const(_) | Self::Param(_) | Self::Column(_) => true,
            Self::Cast(e, Type::Int2, Type::Int4 | Type::Int8 | Type::Numeric)
            | Self::Cast(e, Type::Int4, Type::Int8 | Type::Numeric)
            | Self::Cast(e, Type::Int8, Type::Numeric)
            | Self::Not(e)
            | Self::IsNull(e)
            | Self::InSet(e, _) => e.cannot_fail(),
            Self::Compare(_, a, b) | Self::And(a, b) | Self::Or(a, b) | Self::IsSame(a, b) => {
                a.cannot_fail() && b.cannot_fail()
            }
            Self::Between(e, low, high) => [e, low, high].iter().all(|e| e.cannot_fail()),
            Self::In(e, items) => e.cannot_fail() && all(items),
            Self::Row(items) => all(items),
            Self::Like { text, pattern, .. } => {
                // A backslash at the end of a pattern is an error.
                let is_simple =
                    matches!(&**pattern, Self::Const(Value::Text(p)) if !p.contains('\\'));
                is_simple && text.cannot_fail()
            }
            _ => false,
        }
    }

    /// Whether this or something in it is what `f` looks for.
    pub fn has(&self, f: impl Fn(&Self) -> bool) -> bool {
        let mut found = false;
        self.clone().visit(&mut |e| found |= f(e));
        found
    }

    /// The numbers of the subqueries in this.
    pub fn subqueries(&self) -> Vec<usize> {
        let mut found = Vec::new();
        self.clone().visit(&mut |e| {
            if let Self::Subquery(index) | Self::InSubquery(_, index) = e {
                found.push(*index);
            }
        });
        found
    }

    /// Splits a condition into those that all have to be true, in their order.
    pub fn conditions(self) -> Vec<Self> {
        let mut found = Vec::new();
        let mut rest = vec![self];
        while let Some(e) = rest.pop() {
            match e {
                Self::And(a, b) => rest.extend([*b, *a]),
                e => found.push(e),
            }
        }
        found
    }

    /// The condition that all of these are true.
    pub fn all(conditions: impl IntoIterator<Item = Self>) -> Option<Self> {
        let both = |a, b| Self::And(Box::new(a), Box::new(b));
        conditions.into_iter().reduce(both)
    }

    /// Puts in the values of the row around the query.
    pub fn fill_outer(&mut self, values: &[Value]) {
        self.visit(&mut |e| {
            if let Self::Outer(index) = e {
                *e = Self::Const(values[*index].clone());
            }
        });
    }

    /// Puts in the results of the subqueries. Those that depend on the row stay.
    pub fn answer(&mut self, answers: &Answers) {
        if !answers.is_empty() {
            self.answer_with(|index| answers.get(index));
        }
    }

    /// The same, with a function that finds the results.
    pub fn answer_with<'a>(&mut self, find: impl Fn(usize) -> Option<&'a Answer>) {
        self.visit(&mut |e| {
            let index = match e {
                Self::Subquery(index) | Self::InSubquery(_, index) => *index,
                _ => return,
            };
            let Some(answer) = find(index) else {
                return;
            };
            let new = match (answer, &mut *e) {
                (Answer::Failed(e), _) => Self::Failed(e.clone()),
                (Answer::Set(set), Self::InSubquery(e, _)) => {
                    let value = std::mem::replace(&mut **e, Self::Const(Value::Null));
                    Self::InSet(value.into(), set.clone())
                }
                (Answer::Value(value), Self::Subquery(_)) => Self::Const(value.clone()),
                _ => unreachable!("a subquery has the answer that it was planned for"),
            };
            *e = new;
        });
    }

    /// Computes an expression that is the same for every row, or returns `None`.
    pub fn constant(&self) -> Option<Result<Value, SqlError>> {
        let mut varies = false;
        self.clone().visit(&mut |e| {
            varies |= matches!(e, Self::Catalog(f, _, _) if f.is_about_session());
            varies |= matches!(
                e,
                Self::Catalog(_, _, Known::Nothing)
                    | Self::Column(_)
                    | Self::Param(_)
                    | Self::Subquery(_)
                    | Self::InSubquery(..)
                    | Self::Outer(_)
                    | Self::Call(
                        Function::Now
                            | Function::UuidV7
                            | Function::UuidV4
                            | Function::UuidV7Beside
                            | Function::Random
                            | Function::Clock
                            | Function::StatementNow,
                        _
                    )
            );
        });
        (!varies).then(|| self.eval(&|_| unreachable!("it has no columns")))
    }

    /// Computes it, or finds it without a copy.
    #[inline]
    pub fn look<'a>(&'a self, row: Row<'a>) -> Result<Cow<'a, Value>, SqlError> {
        match self {
            Self::Const(value) => Ok(Cow::Borrowed(value)),
            Self::Column(index) => Ok(match row.look(*index) {
                Some(value) => Cow::Borrowed(value),
                None => Cow::Owned(row.value(*index)),
            }),
            _ => self.eval(row).map(Cow::Owned),
        }
    }

    pub fn eval(&self, row: Row) -> Result<Value, SqlError> {
        Ok(match self {
            Self::Const(value) => value.clone(),
            Self::Param(_) => unreachable!("parameters were filled in"),
            Self::Subquery(_) | Self::InSubquery(..) => {
                unreachable!("subqueries were answered")
            }
            Self::InSet(e, set) => match &**e {
                Self::Row(items) => {
                    let items = items.iter().map(|e| e.eval(row));
                    set.contains_row(items.collect::<Result<_, _>>()?)
                }
                e => set.contains(&*e.look(row)?),
            },
            Self::Failed(e) => return Err((**e).clone()),
            Self::Outer(_) => unreachable!("the values of the row around it were filled in"),
            Self::Column(index) => row.value(*index),
            Self::Cast(e, from, to) => e.eval(row)?.cast(*from, *to)?,
            Self::Arith(..) if self.adds_integers() => {
                self.integer(row)?.map_or(Value::Null, Value::Int)
            }
            Self::Arith(op, a, b, ty) => arith(*op, a.eval(row)?, b.eval(row)?, *ty)?,
            Self::Compare(..)
            | Self::Between(..)
            | Self::And(..)
            | Self::Or(..)
            | Self::Not(_)
            | Self::IsNull(_)
            | Self::IsSame(..)
            | Self::In(..) => self.truth(row)?.map_or(Value::Null, Value::Bool),
            Self::Like {
                text,
                pattern,
                ignore_case,
            } => match (&*text.look(row)?, &*pattern.look(row)?) {
                (Value::Text(text), Value::Text(pattern)) => Value::Bool(match ignore_case {
                    true => like(&text.to_lowercase(), &pattern.to_lowercase())?,
                    false => like(text, pattern)?,
                }),
                _ => Value::Null,
            },
            Self::Matches {
                text,
                pattern,
                ignore_case,
            } => match (&*text.look(row)?, &*pattern.look(row)?) {
                (Value::Text(text), Value::Text(pattern)) => {
                    Value::Bool(pattern::matches(text, pattern, *ignore_case)?)
                }
                _ => Value::Null,
            },
            Self::Array(list) => {
                let items = list.iter().map(|e| e.eval(row));
                Value::array(items.collect::<Result<_, _>>()?)?
            }
            Self::Row(list) => {
                let items = list.iter().map(|e| e.eval(row));
                Value::Array(items.collect::<Result<_, _>>()?)
            }
            Self::Quantified {
                op,
                is_all,
                value,
                array,
            } => match (value.eval(row)?, array.eval(row)?) {
                (value, Value::Array(items)) => {
                    let mut unknown = false;
                    for item in &*items {
                        match op.compare(&value, item) {
                            Value::Bool(b) if b != *is_all => return Ok(Value::Bool(b)),
                            result => unknown |= result.is_null(),
                        }
                    }
                    if unknown {
                        Value::Null
                    } else {
                        Value::Bool(*is_all)
                    }
                }
                _ => Value::Null,
            },
            Self::Case(branches, otherwise) => {
                for (condition, result) in branches {
                    if condition.holds(row)? {
                        return result.eval(row);
                    }
                }
                otherwise.eval(row)?
            }
            Self::Switch(operand, branches, otherwise) => {
                let operand = operand.look(row)?;
                for (value, result) in branches {
                    if CompareOp::Equal.test(&operand, &*value.look(row)?) == Some(true) {
                        return result.eval(row);
                    }
                }
                otherwise.eval(row)?
            }
            Self::Lookup(operand, results, otherwise) => match results.get(&*operand.look(row)?) {
                Some(result) => result.clone(),
                None => otherwise.eval(row)?,
            },
            Self::Coalesce(list) => {
                for e in list {
                    let value = e.eval(row)?;
                    if !value.is_null() {
                        return Ok(value);
                    }
                }
                Value::Null
            }
            Self::Catalog(function, args, known) => {
                let args = args.iter().map(|e| e.eval(row));
                function.call(known, &args.collect::<Result<Vec<_>, _>>()?)?
            }
            Self::Call(function, args) => {
                let args = args.iter().map(|e| e.eval(row));
                call(*function, args.collect::<Result<_, _>>()?)?
            }
        })
    }

    /// Whether a condition is true, which null is not.
    pub fn holds(&self, row: Row) -> Result<bool, SqlError> {
        Ok(self.truth(row)? == Some(true))
    }

    /// Whether this is arithmetic whose operands and result are integers.
    fn adds_integers(&self) -> bool {
        matches!(self, Self::Arith(_, _, _, ty) if ty.is_integer())
    }

    /// The same as [`Self::eval`] for an expression with integers, where `None` stands for null. It is faster, because a
    /// [`Value`] takes more than the registers have room for.
    pub fn integer(&self, row: Row) -> Result<Option<i64>, SqlError> {
        if let Self::Arith(op, a, b, ty) = self {
            let (a, b) = (a.integer(row)?, b.integer(row)?);
            return a.zip(b).map(|(a, b)| arith_int(*op, a, b, *ty)).transpose();
        }
        Ok(match *self.look(row)? {
            Value::Int(n) => Some(n),
            Value::Null => None,
            ref value => unreachable!("{value:?} isn't an integer"),
        })
    }

    /// Computes a condition. `None` stands for null.
    fn truth(&self, row: Row) -> Result<Option<bool>, SqlError> {
        Ok(match self {
            Self::Compare(op, a, b) if a.adds_integers() || b.adds_integers() => {
                let (a, b) = (a.integer(row)?, b.integer(row)?);
                a.zip(b).map(|(a, b)| op.holds(a.cmp(&b)))
            }
            Self::Compare(op, a, b) => match (&**a, &**b) {
                (Self::Row(a), Self::Row(b)) => op.test_rows(a, b, row)?,
                (a, b) => op.test(&*a.look(row)?, &*b.look(row)?),
            },
            Self::Between(e, low, high) => {
                let value = e.look(row)?;
                match CompareOp::GreaterOrEqual.test(&value, &*low.look(row)?) {
                    Some(false) => Some(false),
                    above => match CompareOp::LessOrEqual.test(&value, &*high.look(row)?) {
                        Some(true) => above,
                        below => below,
                    },
                }
            }
            Self::And(a, b) => match a.truth(row)? {
                Some(false) => Some(false),
                a => match b.truth(row)? {
                    Some(true) => a,
                    b => b,
                },
            },
            Self::Or(a, b) => match a.truth(row)? {
                Some(true) => Some(true),
                a => match b.truth(row)? {
                    Some(false) => a,
                    b => b,
                },
            },
            Self::Not(e) => e.truth(row)?.map(|b| !b),
            Self::IsNull(e) => Some(e.look(row)?.is_null()),
            Self::IsSame(a, b) => Some(*a.look(row)? == *b.look(row)?),
            Self::In(e, list) if let Self::Row(items) = &**e => {
                let mut unknown = false;
                for other in list {
                    let Self::Row(others) = other else {
                        unreachable!("rows are only compared with rows");
                    };
                    // As with AND, what comes after an item that is different doesn't matter, not even its errors.
                    let mut same = Some(true);
                    for (a, b) in items.iter().zip(others) {
                        match CompareOp::Equal.test(&*a.look(row)?, &*b.look(row)?) {
                            Some(true) => {}
                            Some(false) => {
                                same = Some(false);
                                break;
                            }
                            None => same = None,
                        }
                    }
                    match same {
                        Some(true) => return Ok(Some(true)),
                        Some(false) => {}
                        None => unknown = true,
                    }
                }
                (!unknown).then_some(false)
            }
            Self::In(e, list) => {
                let value = e.look(row)?;
                let mut unknown = value.is_null();
                for item in list {
                    let item = item.look(row)?;
                    if item.is_null() {
                        unknown = true;
                    } else if *item == *value {
                        return Ok(Some(true));
                    }
                }
                (!unknown).then_some(false)
            }
            _ => match *self.look(row)? {
                Value::Bool(b) => Some(b),
                _ => None,
            },
        })
    }
}

impl CompareOp {
    /// Compares two values of the same type. The result is null if one of them is.
    fn compare(self, a: &Value, b: &Value) -> Value {
        self.test(a, b).map_or(Value::Null, Value::Bool)
    }

    /// The same, where `None` stands for null.
    fn test(self, a: &Value, b: &Value) -> Option<bool> {
        let order = match (a, b) {
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (Value::Null, _) | (_, Value::Null) => return None,
            _ => a.order(b),
        };
        Some(self.holds(order))
    }

    /// Compares two rows. The first items that are different decide, and if one of them is null, the result is too.
    fn test_rows(self, a: &[Expr], b: &[Expr], row: Row) -> Result<Option<bool>, SqlError> {
        for (a, b) in a.iter().zip(b) {
            let (a, b) = (a.look(row)?, b.look(row)?);
            match Self::Equal.test(&a, &b) {
                Some(true) => {}
                Some(false) => return Ok(self.test(&a, &b)),
                None => return Ok(None),
            }
        }
        Ok(Some(self.holds(Ordering::Equal)))
    }

    pub fn sign(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "<>",
            Self::Less => "<",
            Self::LessOrEqual => "<=",
            Self::Greater => ">",
            Self::GreaterOrEqual => ">=",
        }
    }

    fn holds(self, order: Ordering) -> bool {
        match self {
            Self::Equal => order.is_eq(),
            Self::NotEqual => order.is_ne(),
            Self::Less => order.is_lt(),
            Self::LessOrEqual => order.is_le(),
            Self::Greater => order.is_gt(),
            Self::GreaterOrEqual => order.is_ge(),
        }
    }
}

/// Whether all items of two rows are equal. `None` stands for null, which it is if only nulls leave that open.
pub(super) fn are_same_rows(a: &[Value], b: &[Value]) -> Option<bool> {
    let mut unknown = false;
    for (a, b) in a.iter().zip(b) {
        match CompareOp::Equal.test(a, b) {
            Some(true) => {}
            Some(false) => return Some(false),
            None => unknown = true,
        }
    }
    (!unknown).then_some(true)
}

fn by_zero() -> SqlError {
    SqlError::new(code::DIVISION_BY_ZERO, "division by zero")
}

fn arith_int(op: ArithOp, a: i64, b: i64, ty: Type) -> Result<i64, SqlError> {
    if b == 0 && matches!(op, ArithOp::Divide | ArithOp::Modulo) {
        return Err(by_zero());
    }
    let result = match op {
        ArithOp::Add => a.checked_add(b),
        ArithOp::Subtract => a.checked_sub(b),
        ArithOp::Multiply => a.checked_mul(b),
        ArithOp::Divide => a.checked_div(b),
        // The smallest integer modulo -1 is 0, but its division overflows.
        ArithOp::Modulo => Some(a.wrapping_rem(b)),
        // The bits before those of the type are all like its first one, and stay so.
        ArithOp::BitAnd => Some(a & b),
        ArithOp::BitOr => Some(a | b),
        ArithOp::BitXor => Some(a ^ b),
    };
    let (min, max) = ty.integer_range().expect("an integer type");
    let result = result.filter(|n| (min..=max).contains(n));
    result.ok_or_else(|| super::value::out_of_range(ty))
}

fn arith(op: ArithOp, a: Value, b: Value, ty: Type) -> Result<Value, SqlError> {
    let divides = matches!(op, ArithOp::Divide | ArithOp::Modulo);
    match (a, b) {
        (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
        (Value::Int(a), Value::Int(b)) => arith_int(op, a, b, ty).map(Value::Int),
        (Value::Numeric(_), Value::Numeric(b)) if divides && b.is_zero() => Err(by_zero()),
        (Value::Numeric(a), Value::Numeric(b)) => {
            let result = match op {
                ArithOp::Add => add(a, b),
                ArithOp::Subtract => add(a, -b),
                ArithOp::Multiply => multiply(a, b),
                ArithOp::Divide => divide(&a, &b),
                // Not by way of `/`, which rounds to 100 digits.
                ArithOp::Modulo => {
                    let scale = a.fractional_digit_count().max(b.fractional_digit_count());
                    (a % b).with_scale(scale)
                }
                ArithOp::BitAnd | ArithOp::BitOr | ArithOp::BitXor => {
                    unreachable!("numerics have no bits")
                }
            };
            Ok(Value::Numeric(check_numeric(result)?))
        }
        (Value::Real(a), Value::Real(b)) => {
            let n = arith_of_floats(op, a.0, b.0, by_zero)?;
            let (may_be_infinite, may_be_zero) = float_limits(op, a.0.into(), b.0.into());
            Real::checked(n, may_be_infinite, may_be_zero).map(Value::Real)
        }
        (Value::Double(a), Value::Double(b)) => {
            let n = arith_of_floats(op, a.0, b.0, by_zero)?;
            let (may_be_infinite, may_be_zero) = float_limits(op, a.0, b.0);
            Double::checked(n, may_be_infinite, may_be_zero).map(Value::Double)
        }
        (a, b) => unreachable!("arithmetic on {a:?} and {b:?}"),
    }
}

fn arith_of_floats<T>(op: ArithOp, a: T, b: T, by_zero: fn() -> SqlError) -> Result<T, SqlError>
where
    T: Copy
        + PartialOrd
        + From<i8>
        + std::ops::Add<Output = T>
        + std::ops::Sub<Output = T>
        + std::ops::Mul<Output = T>
        + std::ops::Div<Output = T>,
{
    let is_nan = |n: T| n.partial_cmp(&n).is_none();
    Ok(match op {
        ArithOp::Add => a + b,
        ArithOp::Subtract => a - b,
        ArithOp::Multiply => a * b,
        ArithOp::Divide if b == T::from(0) && !is_nan(a) => return Err(by_zero()),
        ArithOp::Divide => a / b,
        ArithOp::Modulo | ArithOp::BitAnd | ArithOp::BitOr | ArithOp::BitXor => {
            unreachable!("there is no {op:?} of floating point numbers")
        }
    })
}

/// Whether the result can be infinite and 0 without having left the range of the type.
fn float_limits(op: ArithOp, a: f64, b: f64) -> (bool, bool) {
    let may_be_infinite = a.is_infinite() || b.is_infinite();
    let may_be_zero = match op {
        ArithOp::Multiply => a == 0.0 || b == 0.0,
        ArithOp::Divide => a == 0.0 || b.is_infinite(),
        _ => true,
    };
    (may_be_infinite, may_be_zero)
}

/// Adds and keeps the decimal places of both. The library drops them when one side is zero.
pub(crate) fn add(a: BigDecimal, b: BigDecimal) -> BigDecimal {
    let scale = a.fractional_digit_count().max(b.fractional_digit_count());
    (a + b).with_scale(scale)
}

/// Multiplies and keeps the decimal places of both. The library drops them when one side is one.
pub(crate) fn multiply(a: BigDecimal, b: BigDecimal) -> BigDecimal {
    let scale = a.fractional_digit_count() + b.fractional_digit_count();
    (a * b).with_scale_round(scale.min(MAX_SCALE), RoundingMode::HalfUp)
}

/// Divides with as many decimal places as Postgres, which wants at least 16 significant digits.
pub(crate) fn divide(a: &BigDecimal, b: &BigDecimal) -> BigDecimal {
    // The position and value of the first digit in base 10,000.
    let first = |n: &BigDecimal| -> (i64, i64) {
        if n.is_zero() {
            return (0, 0);
        }
        let power = n.digits() as i64 - n.fractional_digit_count() - 1;
        let weight = power.div_euclid(4);
        let group = n.abs() * BigDecimal::new(1.into(), weight * 4);
        let group = group.with_scale_round(0, RoundingMode::Down);
        (weight, group.to_string().parse().unwrap_or(0))
    };
    let ((weight_a, first_a), (weight_b, first_b)) = (first(a), first(b));
    let weight = weight_a - weight_b - i64::from(first_a <= first_b);
    let scale = (16 - weight * 4)
        .max(a.fractional_digit_count())
        .max(b.fractional_digit_count())
        .clamp(0, 1_000);
    // One integer division, rounded half away from zero.
    let (digits_a, scale_a) = a.as_bigint_and_exponent();
    let (digits_b, scale_b) = b.as_bigint_and_exponent();
    let shift = scale + 1 - scale_a + scale_b;
    let ten = |n: i64| bigdecimal::num_bigint::BigInt::from(10).pow(n as u32);
    let quotient = if shift >= 0 {
        digits_a * ten(shift) / digits_b
    } else {
        digits_a / (digits_b * ten(-shift))
    };
    BigDecimal::new(quotient, scale + 1).with_scale_round(scale, RoundingMode::HalfUp)
}

/// Puts JSON together that is there as text already. A null in `parts` is one in the JSON.
fn json_of_parts(form: JsonForm, parts: &[Value]) -> Result<Value, SqlError> {
    let (start, between, end) = match form {
        JsonForm::Array | JsonForm::ArrayWithoutNulls => ("[", ", ", "]"),
        JsonForm::Rows => ("[", ", \n ", "]"),
        JsonForm::Members => ("{ ", ", ", " }"),
        JsonForm::Object | JsonForm::ObjectWithoutNulls => ("{", ", ", "}"),
        JsonForm::Row => ("{", ",", "}"),
    };
    let mut text = String::from(start);
    let mut add = |index: usize, part: &str| {
        if index > 0 {
            text += match form {
                JsonForm::Rows if part == "null" => ", ",
                _ => between,
            };
        }
        text += part;
        check_text_len(text.len())
    };
    let json = |value: &Value| match value {
        Value::Null => "null".into(),
        value => value.to_string(),
    };
    match form {
        JsonForm::Array | JsonForm::ArrayWithoutNulls | JsonForm::Rows | JsonForm::Members => {
            let is_kept = |part: &&Value| form != JsonForm::ArrayWithoutNulls || !part.is_null();
            for (index, part) in parts.iter().filter(is_kept).enumerate() {
                add(index, &json(part))?;
            }
        }
        // Names and values take turns.
        JsonForm::Object | JsonForm::ObjectWithoutNulls | JsonForm::Row => {
            let colon = if form == JsonForm::Row { ":" } else { " : " };
            let mut index = 0;
            for part in parts.chunks(2) {
                let [Value::Text(name), value] = part else {
                    let message = "null value not allowed for object key";
                    return Err(SqlError::new(code::NULL_NOT_ALLOWED, message));
                };
                if form == JsonForm::ObjectWithoutNulls && value.is_null() {
                    continue;
                }
                let member = format!("{}{colon}{}", json::quoted(name), json(value));
                add(index, &member)?;
                index += 1;
            }
        }
    }
    text += end;
    check_text_len(text.len())?;
    json::check_depth(&text)?;
    Ok(Value::Text(text))
}

fn subscript(value: &Value) -> Result<i64, SqlError> {
    match value {
        Value::Int(n) => Ok(*n),
        _ => {
            let message = "array subscript in assignment must not be null";
            Err(SqlError::new(code::NULL_NOT_ALLOWED, message))
        }
    }
}

/// Puts new items into an array, from one position to another one. What is between its end and them becomes null.
fn put_items(array: &Value, [first, last]: [i64; 2], new: &[Value]) -> Result<Value, SqlError> {
    let old = match array {
        Value::Array(items) => &items[..],
        _ => &[],
    };
    let refuse = |message: &str| Err(SqlError::new(code::BAD_SUBSCRIPT, message));
    if old.is_empty() && last == first - 1 {
        return Ok(Value::Array([].into()));
    }
    if last < first {
        return refuse("upper bound cannot be less than lower bound");
    }
    if first < 1 || old.is_empty() && first != 1 {
        return Err(SqlError::unsupported(
            "an array whose first item doesn't have the number 1",
        ));
    }
    let (start, end) = (first as usize - 1, last as usize);
    let Some(new) = new.get(..end - start) else {
        return refuse("source array too small");
    };
    super::value::check_array_size(end.max(old.len()) * size_of::<Value>())?;
    let mut items = old.to_vec();
    if items.len() < end {
        items.resize(end, Value::Null);
    }
    items[start..end].clone_from_slice(new);
    Value::array(items)
}

/// The functions that look for an item in an array. Unlike elsewhere, a null is the same as another one.
fn search(
    function: Function,
    items: &[Value],
    item: &Value,
    more: &[Value],
) -> Result<Value, SqlError> {
    let places = items.iter().enumerate().filter(|(_, own)| *own == item);
    let mut places = places.map(|(index, _)| index as i64 + 1);
    match function {
        Function::ArrayPosition => {
            // Like in Postgres, there is nothing to look for then.
            if items.is_empty() || item.is_null() && !items.contains(item) {
                return Ok(Value::Null);
            }
            let first = match more {
                [] => 1,
                [Value::Int(first)] => *first,
                _ => {
                    let message = "initial position must not be null";
                    return Err(SqlError::new(code::NULL_NOT_ALLOWED, message));
                }
            };
            Ok(places
                .find(|place| *place >= first)
                .map_or(Value::Null, Value::Int))
        }
        Function::ArrayPositions => Value::array(places.map(Value::Int).collect()),
        Function::ArrayRemove => {
            Value::array(items.iter().filter(|own| *own != item).cloned().collect())
        }
        _ => {
            let new = more.first().unwrap_or(&Value::Null);
            let items = items.iter().map(|own| if own == item { new } else { own });
            Value::array(items.cloned().collect())
        }
    }
}

/// Nobody can say how far `infinity` is away.
pub(super) fn no_distance(what: &str) -> SqlError {
    let message = format!("cannot subtract infinite {what}");
    SqlError::new(code::DATETIME_OUT_OF_RANGE, message)
}

/// The text as it has to be written in SQL.
pub(crate) fn quote_literal(text: &str) -> Result<String, SqlError> {
    let backslashes = text.matches('\\').count();
    check_text_len(text.len() + text.matches('\'').count() + backslashes + 4)?;
    let quoted = text.replace('\'', "''");
    Ok(match backslashes {
        0 => format!("'{quoted}'"),
        _ => format!("E'{}'", quoted.replace('\\', "\\\\")),
    })
}

/// Whether two times, each with its start and end in any order, have a part in common. Null if a null could change that.
fn overlaps(a: [&Value; 2], b: [&Value; 2]) -> Value {
    let sorted = |[start, end]: [&Value; 2]| {
        let (start, end) = (start.clone(), end.clone());
        match start.is_null() || !end.is_null() && start.order(&end).is_gt() {
            true => (end, start),
            false => (start, end),
        }
    };
    let (first, second) = (sorted(a), sorted(b));
    if first.0.is_null() || second.0.is_null() {
        return Value::Null;
    }
    let (first, second) = match first.0.order(&second.0) {
        Ordering::Equal => {
            return match first.1.is_null() || second.1.is_null() {
                true => Value::Null,
                false => Value::Bool(true),
            };
        }
        Ordering::Less => (first, second),
        Ordering::Greater => (second, first),
    };
    // The second one begins later.
    match (&first.1, &second.1) {
        (Value::Null, _) => Value::Null,
        (end, _) if second.0.order(end).is_lt() => Value::Bool(true),
        (_, Value::Null) => Value::Null,
        _ => Value::Bool(false),
    }
}

fn call(function: Function, mut args: Vec<Value>) -> Result<Value, SqlError> {
    match (function, args.as_mut_slice()) {
        (Function::ArrayConcat, [Value::Null, array] | [array, Value::Null]) => {
            return Ok(std::mem::replace(array, Value::Null));
        }
        (
            Function::ArrayPosition
            | Function::ArrayPositions
            | Function::ArrayRemove
            | Function::ArrayReplace,
            [array, item, more @ ..],
        ) => {
            let Value::Array(items) = array else {
                return Ok(Value::Null);
            };
            return search(function, items, item, more);
        }
        // Without patterns, the text doesn't matter.
        (Function::MatchesAny { is_all, .. }, [Value::Null, Value::Array(patterns)])
            if patterns.is_empty() =>
        {
            return Ok(Value::Bool(is_all));
        }
        (Function::PutItem, [array, index, value]) => {
            let index = [subscript(index)?, subscript(index)?];
            return put_items(array, index, std::slice::from_ref(value));
        }
        (Function::PutSlice(has_first, has_last), [array, first, last, new]) => {
            // The subscripts are checked even if nothing changes.
            let first = has_first.then(|| subscript(first)).transpose()?;
            let last = has_last.then(|| subscript(last)).transpose()?;
            let Value::Array(new) = new else {
                return Ok(match std::mem::replace(array, Value::Null) {
                    Value::Null => Value::Array([].into()),
                    array => array,
                });
            };
            let count = match array {
                Value::Array(items) => items.len() as i64,
                _ => 0,
            };
            if count == 0 && !(has_first && has_last) {
                let message = "array slice subscript must provide both boundaries";
                return Err(SqlError::new(code::BAD_SUBSCRIPT, message));
            }
            let ends = [first.unwrap_or(1), last.unwrap_or(count)];
            return put_items(array, ends, new);
        }
        (Function::PutJson(begins_with_number), [json, new, path @ ..]) => {
            if path.iter().any(Value::is_null) {
                let message = "jsonb subscript in assignment must not be null";
                return Err(SqlError::new(code::NULL_NOT_ALLOWED, message));
            }
            let null = json::Jsonb::from_stored("null");
            let new = match new {
                Value::Jsonb(new) => new,
                _ => &null,
            };
            let empty = json::Jsonb::from_stored(if begins_with_number { "[]" } else { "{}" });
            let old = match json {
                Value::Jsonb(old) => old,
                _ => &empty,
            };
            return old.with_put(path, new).map(Value::Jsonb);
        }
        // Nothing to show for nulls is not the same as nothing to show at all.
        (Function::ArrayToText, [_, _, Value::Null]) => {
            args.pop();
        }
        (Function::JsonOf(form), parts) => return json_of_parts(form, parts),
        (Function::JsonOfList(form), [Value::Array(parts)]) => return json_of_parts(form, parts),
        (Function::JsonMember, [name, value]) => {
            let Value::Text(name) = name else {
                let message = "null value not allowed for object key";
                return Err(SqlError::new(code::NULL_NOT_ALLOWED, message));
            };
            let value = match value {
                Value::Null => "null".into(),
                value => value.to_string(),
            };
            return Ok(Value::Text(format!("{} : {value}", json::quoted(name))));
        }
        (Function::ConcatAll, [Value::Null, ..]) => return Ok(Value::Null),
        // The list is null if there are no rows.
        (Function::Pure(Pure::Ordered(_)), [Value::Null, Value::Double(place)]) => {
            check_percentile(place.0)?;
            return Ok(Value::Null);
        }
        (Function::FormatText, args) => return format(args),
        (Function::TextToArray, args) => return split(args),
        (Function::CountNulls(of_nulls), args) => {
            let count = args.iter().filter(|value| value.is_null() == of_nulls);
            return Ok(Value::Int(count.count() as i64));
        }
        (Function::Overlaps, [a, b, c, d]) => return Ok(overlaps([a, b], [c, d])),
        (Function::ArrayFill, [_, Value::Null]) => {
            let message = "dimension array or low bound array cannot be null";
            return Err(SqlError::new(code::NULL_NOT_ALLOWED, message));
        }
        (Function::ArrayFill, [item, Value::Array(sizes)]) => {
            let size = match &sizes[..] {
                [] => 0,
                [Value::Int(size)] => usize::try_from(*size).map_err(|_| {
                    let message = format!("invalid array length: {size}");
                    SqlError::new(code::TOO_LARGE, message)
                })?,
                [Value::Null] => {
                    let message = "dimension values cannot be null";
                    return Err(SqlError::new(code::NULL_NOT_ALLOWED, message));
                }
                _ => return Err(SqlError::unsupported("an array of arrays")),
            };
            let empty = size_of_values(&[]);
            let bytes = size_of_values(std::slice::from_ref(item)) - empty;
            super::value::check_array_size(size.saturating_mul(bytes).saturating_add(empty))?;
            return Value::array(vec![item.clone(); size]);
        }
        (Function::ConcatAll, [Value::Text(between), parts @ ..]) => {
            let mut text = String::new();
            let mut is_first = true;
            for part in parts.iter().filter(|part| !part.is_null()) {
                if !std::mem::take(&mut is_first) {
                    text += between;
                }
                text += &part.to_string();
                check_text_len(text.len())?;
            }
            return Ok(Value::Text(text));
        }
        (Function::Greatest | Function::Least, list) => {
            let list = list.iter().filter(|value| !value.is_null()).cloned();
            let best = match function {
                Function::Greatest => list.reduce(|a, b| if b.order(&a).is_gt() { b } else { a }),
                _ => list.reduce(|a, b| if b.order(&a).is_lt() { b } else { a }),
            };
            return Ok(best.unwrap_or(Value::Null));
        }
        (Function::NullIf(from, to), [a, b]) => {
            let is_same = !a.is_null() && !b.is_null() && a.order(b).is_eq();
            let a = std::mem::replace(a, Value::Null);
            return if is_same {
                Ok(Value::Null)
            } else {
                a.cast(from, to)
            };
        }
        _ => {}
    }
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    Ok(match (function, args.as_slice()) {
        (Function::UuidV7, _) => Value::Uuid(Uuid::now_v7()),
        (Function::UuidV4, _) => Value::Uuid(uuid_v4()),
        (Function::UuidV7Beside, [Value::Uuid(other)]) => {
            // These bits decide the place of a row, see `Table::row_key`.
            const PLACE: u128 = 0xffff;
            let id = Uuid::now_v7().as_u128() & !PLACE | other.as_u128() & PLACE;
            Value::Uuid(Uuid::from_u128(id))
        }
        (Function::Pure(function), args) => function.call(args)?,
        (Function::ToJsons(ty), [Value::Array(items)]) => {
            let items = items.iter().map(|item| match item {
                Value::Null => Value::Null,
                item => Value::Text(json::of_value(item, ty)),
            });
            Value::array(items.collect())?
        }
        (Function::ToJson(ty), [value]) => {
            let json = json::of_value(value, ty);
            check_text_len(json.len())?;
            if let Value::Array(_) = value {
                json::check_depth(&json)?;
            }
            Value::Text(json)
        }
        (Function::Random, _) => {
            let mut bytes = [0; 8];
            getrandom::fill(&mut bytes).expect("the system has random numbers");
            // As many bits as a number below 1 can have.
            Value::Double(Double(
                (u64::from_le_bytes(bytes) >> 11) as f64 / (1_u64 << 53) as f64,
            ))
        }
        (Function::Clock | Function::StatementNow, _) => {
            Value::Timestamptz(chrono::Utc::now().timestamp_micros())
        }
        (Function::Abs(ty), [Value::Int(n)]) => {
            let n = n.checked_abs();
            integer(n.ok_or_else(|| super::value::out_of_range(ty))?, ty)?
        }
        (Function::Abs(_), [Value::Numeric(n)]) => Value::Numeric(n.abs()),
        (Function::Abs(_), [Value::Real(n)]) => Value::Real(Real(n.0.abs())),
        (Function::Abs(_), [Value::Double(n)]) => Value::Double(Double(n.0.abs())),
        (Function::Lower, [Value::Text(text)]) => Value::Text(text.to_lowercase()),
        (Function::Upper, [Value::Text(text)]) => Value::Text(text.to_uppercase()),
        (Function::QuoteIdent, [Value::Text(text)]) => {
            check_text_len(text.len() + text.matches('"').count() + 2)?;
            Value::Text(super::system::quoted(text))
        }
        (Function::QuoteLiteral, [Value::Text(text)]) => Value::Text(quote_literal(text)?),
        (Function::ByteLength, [Value::Text(text)]) => Value::Int(text.len() as i64),
        (Function::ByteLength, [Value::Bytea(bytes)]) => Value::Int(bytes.len() as i64),
        (Function::Concat, [Value::Bytea(a), Value::Bytea(b)]) => {
            check_text_len(a.len() + b.len())?;
            Value::Bytea([&a[..], b].concat())
        }
        (Function::Encode, [Value::Bytea(bytes), Value::Text(format)]) => {
            Value::Text(encoding::encode(bytes, format)?)
        }
        (Function::Decode, [Value::Text(text), Value::Text(format)]) => {
            Value::Bytea(encoding::decode(text, format)?)
        }
        (Function::Length, [Value::Text(text)]) => Value::Int(text.chars().count() as i64),
        (Function::Concat, [Value::Text(a), Value::Text(b)]) => {
            check_text_len(a.len() + b.len())?;
            Value::Text(format!("{a}{b}"))
        }
        (Function::AddDays | Function::SubtractDays | Function::AtTime, [day, _])
            if day.infinite().is_some() =>
        {
            let ty = match function {
                Function::AtTime => Type::Timestamp,
                _ => Type::Date,
            };
            Value::infinity(ty, day.infinite() == Some(true))
        }
        (Function::DaysBetween, [a, b]) if a.infinite().or(b.infinite()).is_some() => {
            return Err(no_distance("dates"));
        }
        (Function::AddDays, [Value::Date(day), Value::Int(n)]) => date(i64::from(*day) + n)?,
        (Function::SubtractDays, [Value::Date(day), Value::Int(n)]) => date(i64::from(*day) - n)?,
        (Function::AtTime, [day, Value::Time(t)]) => {
            let Value::Timestamp(start) = day.clone().cast(Type::Date, Type::Timestamp)? else {
                unreachable!("a day has a beginning");
            };
            let time = start + t;
            if chrono::DateTime::from_timestamp_micros(time).is_none() {
                let message = "timestamp out of range";
                return Err(SqlError::new(code::DATETIME_OUT_OF_RANGE, message));
            }
            Value::Timestamp(time)
        }
        (Function::DaysBetween, [Value::Date(a), Value::Date(b)]) => {
            Value::Int(i64::from(*a) - i64::from(*b))
        }
        (
            Function::MatchesAny {
                is_regex,
                ignore_case,
                is_negated,
                is_all,
            },
            [Value::Text(text), Value::Array(patterns)],
        ) => {
            let lower = (ignore_case && !is_regex).then(|| text.to_lowercase());
            let text = lower.as_ref().unwrap_or(text);
            let mut unknown = false;
            for pattern in &**patterns {
                let Value::Text(pattern) = pattern else {
                    unknown = true;
                    continue;
                };
                let matches = match (is_regex, ignore_case) {
                    (true, _) => pattern::matches(text, pattern, ignore_case)?,
                    (false, true) => like(text, &pattern.to_lowercase())?,
                    (false, false) => like(text, pattern)?,
                };
                if (matches != is_negated) != is_all {
                    return Ok(Value::Bool(!is_all));
                }
            }
            match unknown {
                true => Value::Null,
                false => Value::Bool(is_all),
            }
        }
        (Function::LikeEscape, [Value::Text(pattern), Value::Text(escape)]) => {
            Value::Text(like_escape(pattern, escape)?)
        }
        (Function::Item, [Value::Array(items), Value::Int(n)]) => {
            let index = usize::try_from(*n).ok().and_then(|n| n.checked_sub(1));
            let item = index.and_then(|index| items.get(index));
            item.cloned().unwrap_or(Value::Null)
        }
        (Function::Slice, [Value::Array(items), Value::Int(first), Value::Int(last)]) => {
            let first = usize::try_from(first.saturating_sub(1)).unwrap_or(0);
            let last = usize::try_from(*last).unwrap_or(0).min(items.len());
            Value::Array(items.get(first..last).unwrap_or_default().into())
        }
        (Function::TrimArray, [Value::Array(items), Value::Int(n)]) => {
            let kept = usize::try_from(*n)
                .ok()
                .and_then(|n| items.len().checked_sub(n));
            let Some(kept) = kept else {
                let len = items.len();
                let message = format!("number of elements to trim must be between 0 and {len}");
                return Err(SqlError::new(code::BAD_SUBSCRIPT, message));
            };
            Value::Array(items[..kept].into())
        }
        (Function::ArrayDims, [Value::Array(items)]) => match items.len() {
            0 => Value::Null,
            count => Value::Text(format!("[1:{count}]")),
        },
        (Function::BucketOf, [value, Value::Array(limits)]) => {
            if limits.iter().any(Value::is_null) {
                let message = "thresholds array must not contain NULLs";
                return Err(SqlError::new(code::NULL_NOT_ALLOWED, message));
            }
            let count = limits.partition_point(|limit| limit.order(value).is_le());
            Value::Int(count as i64)
        }
        (Function::ArrayDimensions, [Value::Array(items)]) => match items.is_empty() {
            true => Value::Null,
            false => Value::Int(1),
        },
        (Function::Setting, [Value::Text(name), rest @ ..]) => {
            let name = name.to_lowercase();
            match setting(&name) {
                Some(value) => Value::Text(value.into()),
                None if rest == [Value::Bool(true)] => Value::Null,
                None => return Err(no_setting(&name)),
            }
        }
        (Function::SetSetting, [Value::Text(name), Value::Text(value), _]) => {
            let name = name.to_lowercase();
            let value = checked(&name, Some(value))?;
            Value::Text(value.unwrap_or_else(|| setting(&name).unwrap_or_default().into()))
        }
        (Function::Fit(limit), [value]) => limit.fit(value.clone())?,
        (Function::Cardinality, [Value::Array(items)]) => Value::Int(items.len() as i64),
        (Function::ArrayLength | Function::ArrayLower, [Value::Array(items), Value::Int(n)]) => {
            match function {
                _ if *n != 1 || items.is_empty() => Value::Null,
                Function::ArrayLength => Value::Int(items.len() as i64),
                _ => Value::Int(1),
            }
        }
        (Function::ArrayConcat, [Value::Array(a), Value::Array(b)]) => {
            Value::array(a.iter().chain(&**b).cloned().collect())?
        }
        // A null is never the same as another one.
        (Function::ArrayContains, [Value::Array(all), Value::Array(some)]) => {
            let all: HashSet<_> = all.iter().filter(|item| !item.is_null()).collect();
            Value::Bool(some.iter().all(|item| all.contains(item)))
        }
        (Function::ArraysOverlap, [Value::Array(a), Value::Array(b)]) => {
            let a: HashSet<_> = a.iter().filter(|item| !item.is_null()).collect();
            Value::Bool(b.iter().any(|item| a.contains(item)))
        }
        (Function::Unwrap, [Value::Text(sql), Value::Bool(pretty)]) => {
            let inner = sql.strip_prefix('(').and_then(|sql| sql.strip_suffix(')'));
            Value::Text(match inner.filter(|inner| *pretty && is_balanced(inner)) {
                Some(inner) => inner.into(),
                None => sql.clone(),
            })
        }
        (Function::ArrayToText, [Value::Array(items), Value::Text(delimiter), null @ ..]) => {
            let mut text = String::new();
            let mut is_first = true;
            for item in &**items {
                let item = match (item, null) {
                    (Value::Null, [Value::Text(null)]) => null.clone(),
                    (Value::Null, _) => continue,
                    (item, _) => item.to_string(),
                };
                if !std::mem::take(&mut is_first) {
                    text.push_str(delimiter);
                }
                text.push_str(&item);
                check_text_len(text.len())?;
            }
            Value::Text(text)
        }
        (function, args) => unreachable!("{function:?} of {args:?}"),
    })
}

/// Refuses to make a text of that many bytes if they are too many.
pub(crate) fn check_text_len(len: usize) -> Result<(), SqlError> {
    if len <= MAX_TEXT {
        return Ok(());
    }
    let message = format!("a text can't be longer than {} MiB", MAX_TEXT >> 20);
    Err(SqlError::new(code::TOO_LARGE, message))
}

/// Makes a pattern for [`like`] from one with another escape character. An empty one means that there is none.
fn like_escape(pattern: &str, escape: &str) -> Result<String, SqlError> {
    let mut chars = escape.chars();
    let escape = chars.next();
    if chars.next().is_some() {
        return Err(SqlError::new("22025", "invalid escape string")
            .hint("Escape string must be empty or one character."));
    }
    let mut result = String::with_capacity(pattern.len());
    let mut is_escaped = false;
    for c in pattern.chars() {
        if Some(c) == escape && !is_escaped {
            result.push('\\');
            is_escaped = true;
            continue;
        }
        if c == '\\' && !is_escaped {
            result.push('\\');
        }
        result.push(c);
        is_escaped = false;
    }
    Ok(result)
}

pub(crate) fn uuid_v4() -> Uuid {
    // Random in all bits except the ones that name the version, like any v4.
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).expect("the operating system has random numbers");
    uuid::Builder::from_random_bytes(bytes).into_uuid()
}

/// Matches `%` with any text and `_` with any character. A backslash takes the next one literally.
/// Like in Postgres, one at the end is only an error if the text gets that far.
fn like(text: &str, pattern: &str) -> Result<bool, SqlError> {
    // The first byte of a character is different from all others, so most of this goes from byte to byte.
    let (text, pattern) = (text.as_bytes(), pattern.as_bytes());
    let after_char = |at: usize| {
        let others = text[at + 1..].iter();
        at + 1 + others.take_while(|b| **b & 0xC0 == 0x80).count()
    };
    // Where the text after a `%` can match from `at` on, if what follows in the pattern begins with a certain byte.
    let find = |at: usize, p: usize| {
        let first = match pattern.get(p) {
            Some(b'%' | b'_') => return Some(at),
            Some(b'\\') => match pattern.get(p + 1) {
                Some(first) => first,
                None => return Some(at),
            },
            Some(first) => first,
            None => return Some(at),
        };
        memchr::memchr(*first, &text[at..]).map(|found| at + found)
    };
    let (mut t, mut p) = (0, 0);
    // What follows the last `%`, and the text position from which it was tried.
    let mut retry = None;
    while t < text.len() {
        let is_same = match pattern.get(p) {
            Some(b'%') => {
                p += 1;
                if p == pattern.len() {
                    return Ok(true);
                }
                let Some(at) = find(t, p) else {
                    return Ok(false);
                };
                retry = Some((p, at));
                t = at;
                continue;
            }
            Some(b'_') => {
                (t, p) = (after_char(t), p + 1);
                continue;
            }
            Some(b'\\') => {
                let Some(c) = pattern.get(p + 1) else {
                    let message = "LIKE pattern must not end with escape character";
                    return Err(SqlError::new("22025", message));
                };
                p += 1;
                *c == text[t]
            }
            Some(c) => *c == text[t],
            None => false,
        };
        if is_same {
            (t, p) = (t + 1, p + 1);
            continue;
        }
        let Some((after, from)) = retry else {
            return Ok(false);
        };
        let from = after_char(from);
        let Some(at) = find(from, after) else {
            return Ok(false);
        };
        retry = Some((after, at));
        (t, p) = (at, after);
    }
    Ok(pattern[p..].iter().all(|c| *c == b'%'))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The results are those of Postgres, which keeps the decimal places of zeros.
    #[test]
    fn arithmetic_keeps_decimal_places() {
        use ArithOp::*;
        for (a, op, b, expected) in [
            ("23", Add, "0.0", "23.0"),
            ("0.00", Subtract, "5", "-5.00"),
            ("0.000", Multiply, "7.0", "0.0000"),
            ("0.001", Modulo, "1.00000", "0.00100"),
            ("-7", Modulo, "3.0", "-1.0"),
            ("1e130", Modulo, "7", "4"),
            ("1e120", Modulo, "0.3", "0.1"),
        ] {
            let [x, y] = [a, b].map(|n| Value::parse(n, Type::Numeric).unwrap());
            let result = arith(op, x, y, Type::Numeric).unwrap();
            assert_eq!(result.to_string(), expected, "{a} {op:?} {b}");
        }
    }

    #[test]
    fn like_matches_patterns() {
        for (text, pattern, expected) in [
            ("", "", true),
            ("", "%", true),
            ("abc", "abc", true),
            ("abc", "ab", false),
            ("abc", "a%", true),
            ("abc", "%c", true),
            ("abc", "%b%", true),
            ("abc", "_b_", true),
            ("abc", "____", false),
            ("aXbXc", "a%X_", true),
            ("50%", "50\\%", true),
            ("505", "50\\%", false),
            ("☃☃", "__", true),
            ("☃☃", "%_", true),
            ("☃☃", "_", false),
            ("☃a☄", "%\\☄", true),
            ("☃a☄", "%_☄", true),
            ("☃☄", "%☃☃", false),
            ("aab", "%ab", true),
            ("aabab", "%ab", true),
            ("aabac", "%ab", false),
            ("aabac", "a%a_", true),
            ("ab", "ab%%", true),
            ("ab", "ab\\", false),
        ] {
            assert_eq!(like(text, pattern).unwrap(), expected, "{text} {pattern}");
        }
        assert!(like("a", "\\").is_err());
        assert!(like("a", "%\\").is_err());
    }

    /// Compares it with trying all ways to split the text.
    #[test]
    fn like_finds_what_a_simple_search_finds() {
        fn matches(text: &[char], pattern: &[char]) -> bool {
            match pattern {
                [] => text.is_empty(),
                ['%', rest @ ..] => (0..=text.len()).any(|i| matches(&text[i..], rest)),
                ['_', rest @ ..] => !text.is_empty() && matches(&text[1..], rest),
                ['\\', c, rest @ ..] | [c, rest @ ..] => {
                    text.first() == Some(c) && matches(&text[1..], rest)
                }
            }
        }
        // All texts and patterns of these with up to so many characters.
        let all = |chars: &[char], most: u32| {
            let count = |len| chars.len().pow(len);
            let nth = |mut n: usize, len| {
                let mut next = || {
                    let c = chars[n % chars.len()];
                    n /= chars.len();
                    c
                };
                (0..len).map(|_| next()).collect::<Vec<_>>()
            };
            let of = move |len| {
                (0..count(len))
                    .map(move |n| nth(n, len))
                    .collect::<Vec<_>>()
            };
            (0..=most).flat_map(of).collect::<Vec<_>>()
        };
        let texts = all(&['a', '%', 'é', 'è'], 4);
        for pattern in all(&['a', 'é', '%', '_', '\\'], 4) {
            // An odd number of backslashes at the end is an error.
            let at_end = pattern.iter().rev().take_while(|c| **c == '\\').count();
            if at_end % 2 == 1 {
                continue;
            }
            for text in &texts {
                let [t, p] = [text, &pattern].map(|s| s.iter().collect::<String>());
                assert_eq!(like(&t, &p).unwrap(), matches(text, &pattern), "{t} {p}");
            }
        }
    }

    /// The expected results come from Postgres.
    #[test]
    fn division_has_the_decimal_places_of_postgres() {
        for (a, b, expected) in [
            ("1", "3", "0.33333333333333333333"),
            ("10", "4", "2.5000000000000000"),
            ("100", "3", "33.3333333333333333"),
            ("-2", "3", "-0.66666666666666666667"),
            ("0", "5", "0.00000000000000000000"),
            ("1234567", "10", "123456.700000000000"),
        ] {
            let [a, b] = [a, b].map(|n| n.parse::<BigDecimal>().unwrap());
            assert_eq!(divide(&a, &b).to_plain_string(), expected, "{a} / {b}");
        }
    }

    fn eval(e: Expr) -> Value {
        e.eval(&|_| unreachable!("it has no columns")).unwrap()
    }

    /// True, false and unknown.
    const TRUTH: [Value; 3] = [Value::Bool(true), Value::Bool(false), Value::Null];

    fn constant(value: &Value) -> Box<Expr> {
        Box::new(Expr::Const(value.clone()))
    }

    #[test]
    fn logic_has_three_values() {
        let [t, f, n] = TRUTH;
        let and = [[&t, &f, &n], [&f, &f, &f], [&n, &f, &n]];
        let or = [[&t, &t, &t], [&t, &f, &n], [&t, &n, &n]];
        for (i, a) in TRUTH.iter().enumerate() {
            for (j, b) in TRUTH.iter().enumerate() {
                let pair = || (constant(a), constant(b));
                let (x, y) = pair();
                assert_eq!(&eval(Expr::And(x, y)), and[i][j], "{a} AND {b}");
                let (x, y) = pair();
                assert_eq!(&eval(Expr::Or(x, y)), or[i][j], "{a} OR {b}");
                let (x, y) = pair();
                assert_eq!(eval(Expr::IsSame(x, y)), Value::Bool(i == j));
            }
            assert_eq!(&eval(Expr::Not(constant(a))), [&f, &t, &n][i]);
            assert_eq!(eval(Expr::IsNull(constant(a))), Value::Bool(i == 2));
            let holds = Expr::Const(a.clone()).holds(&|_| unreachable!());
            assert_eq!(holds, Ok(i == 0));
        }
    }

    #[test]
    fn comparing_with_null_is_unknown() {
        use CompareOp::*;
        let numbers = [1, 2].map(Value::Int);
        for (op, less, same) in [
            (Equal, false, true),
            (NotEqual, true, false),
            (Less, true, false),
            (LessOrEqual, true, true),
            (Greater, false, false),
            (GreaterOrEqual, false, true),
        ] {
            let [one, two] = &numbers;
            assert_eq!(op.compare(one, two), Value::Bool(less), "{op:?}");
            assert_eq!(op.compare(one, one), Value::Bool(same), "{op:?}");
            assert_eq!(op.compare(one, &Value::Null), Value::Null);
            assert_eq!(op.compare(&Value::Null, &Value::Null), Value::Null);
            for (a, b) in [(one, two), (two, one), (one, one)] {
                assert_eq!(op.compare(a, b), op.swapped().compare(b, a), "{op:?}");
            }
        }
    }

    #[test]
    fn a_null_in_a_list_or_range_leaves_the_question_open() {
        let list = |items: &[Option<i64>]| -> Vec<Expr> {
            let value = |n: &Option<i64>| n.map_or(Value::Null, Value::Int);
            items.iter().map(|n| Expr::Const(value(n))).collect()
        };
        let [t, f, n] = TRUTH;
        for (value, items, expected) in [
            (Some(1), &[Some(1), None][..], &t),
            (Some(1), &[None, Some(1)], &t),
            (Some(1), &[Some(2)], &f),
            (Some(1), &[Some(2), None], &n),
            (None, &[Some(2)], &n),
        ] {
            let value = Box::new(list(&[value]).remove(0));
            assert_eq!(&eval(Expr::In(value, list(items))), expected);
        }
        for (value, low, high, expected) in [
            (Some(2), Some(1), Some(3), &t),
            (Some(1), Some(1), Some(1), &t),
            (Some(4), Some(1), Some(3), &f),
            (Some(0), Some(1), Some(3), &f),
            (Some(2), Some(3), Some(1), &f),
            // One side is enough to know that it is outside.
            (Some(0), Some(1), None, &f),
            (Some(4), None, Some(3), &f),
            (Some(2), Some(1), None, &n),
            (Some(2), None, Some(3), &n),
            (None, Some(1), Some(3), &n),
        ] {
            let mut all = list(&[value, low, high]).into_iter().map(Box::new);
            let mut next = || all.next().unwrap();
            let between = Expr::Between(next(), next(), next());
            assert_eq!(&eval(between), expected, "{value:?} {low:?} {high:?}");
        }
    }

    /// What isn't needed must not be computed, because it can fail.
    #[test]
    fn only_the_branch_that_counts_is_computed() {
        let int = |n| Expr::Const(Value::Int(n));
        let fails = || {
            let (one, zero) = (Box::new(int(1)), Box::new(int(0)));
            Expr::Arith(ArithOp::Divide, one, zero, Type::Int4)
        };
        let is_failing = || Expr::IsNull(Box::new(fails()));
        let [t, f, _] = TRUTH;
        let when = |condition: &Value, result| (Expr::Const(condition.clone()), result);
        let otherwise = Box::new(fails());
        let case = Expr::Case(vec![when(&f, fails()), when(&t, int(5))], otherwise);
        assert_eq!(eval(case), Value::Int(5));
        let branches = vec![(int(1), fails()), (int(2), int(6)), (fails(), fails())];
        let switch = Expr::Switch(Box::new(int(2)), branches, Box::new(fails()));
        assert_eq!(eval(switch), Value::Int(6));
        let null = Expr::Const(Value::Null);
        // Null equals nothing, not even null.
        let branches = vec![(null.clone(), fails())];
        let switch = Expr::Switch(Box::new(null.clone()), branches, Box::new(int(7)));
        assert_eq!(eval(switch), Value::Int(7));
        let coalesce = Expr::Coalesce(vec![null, int(8), fails()]);
        assert_eq!(eval(coalesce), Value::Int(8));
        assert_eq!(eval(Expr::And(constant(&f), Box::new(is_failing()))), f);
        assert_eq!(eval(Expr::Or(constant(&t), Box::new(is_failing()))), t);
        assert!(is_failing().eval(&|_| unreachable!()).is_err());
    }

    #[test]
    fn many_constants_are_found_like_few() {
        let value = |n: usize| match n {
            0 => Value::Null,
            // Equal, although they look different.
            1 | 2 => Value::Numeric(BigDecimal::new(10.into(), n as i64)),
            _ => Value::Numeric((n as i64 % 9).into()),
        };
        let boxed = |n| Box::new(Expr::Const(value(n)));
        for first in [0, 1, 2, 3] {
            let items: Vec<_> = (first..first + 20).map(|n| Expr::Const(value(n))).collect();
            let branches = items
                .iter()
                .cloned()
                .zip((0..).map(Value::Int).map(Expr::Const));
            let column = || Box::new(Expr::Column(0));
            let list = Expr::In(column(), items.clone());
            let otherwise = Box::new(Expr::Column(1));
            let switch = Expr::Switch(column(), branches.collect(), otherwise);
            for slow in [list, switch] {
                let mut quick = slow.clone();
                quick.fill(&[], &Value::Null);
                assert!(matches!(quick, Expr::InSet(..) | Expr::Lookup(..)));
                assert_eq!(quick.columns().len(), slow.columns().len());
                for n in 0..12 {
                    let row = |i| value([n, 5][i]);
                    assert_eq!(
                        quick.eval(&row),
                        slow.eval(&row),
                        "{} in {slow:?}",
                        value(n)
                    );
                }
            }
        }
        // It depends on the row, so nothing changes.
        let mut other = vec![Expr::Const(value(1)); 20];
        other.push(Expr::Column(1));
        let mut list = Expr::In(boxed(3), other);
        list.fill(&[], &Value::Null);
        assert!(matches!(list, Expr::In(..)));
    }

    #[test]
    fn integers_never_wrap_around() {
        use ArithOp::*;
        let compute = |a, op, b, ty| arith(op, Value::Int(a), Value::Int(b), ty);
        for (a, op, b, ty, expected) in [
            (i64::MAX, Add, 1, Type::Int8, None),
            (i64::MIN, Subtract, 1, Type::Int8, None),
            (i64::MAX, Multiply, 2, Type::Int8, None),
            (i64::MIN, Divide, -1, Type::Int8, None),
            (i64::MIN, Modulo, -1, Type::Int8, Some(0)),
            (32_767, Add, 1, Type::Int2, None),
            (32_767, Add, 1, Type::Int4, Some(32_768)),
            (-32_768, Divide, -1, Type::Int2, None),
            (-7, Divide, 2, Type::Int4, Some(-3)),
            (-7, Modulo, 2, Type::Int4, Some(-1)),
        ] {
            let found = compute(a, op, b, ty);
            match expected {
                Some(n) => assert_eq!(found, Ok(Value::Int(n)), "{a} {op:?} {b}"),
                None => assert_eq!(found.unwrap_err().code, code::OUT_OF_RANGE),
            }
        }
        for op in [Divide, Modulo] {
            let error = compute(1, op, 0, Type::Int4).unwrap_err();
            assert_eq!(error.code, code::DIVISION_BY_ZERO);
            let null = arith(op, Value::Null, Value::Int(0), Type::Int4);
            assert_eq!(null, Ok(Value::Null));
        }
        let smallest = [Value::Int(i64::MIN)];
        let abs = call(Function::Abs(Type::Int8), smallest.into());
        assert_eq!(abs.unwrap_err().code, code::OUT_OF_RANGE);
    }

    #[test]
    fn ids_can_be_made_beside_each_other() {
        let other = Uuid::from_u128(0xabcd_1234);
        let beside = || match call(Function::UuidV7Beside, vec![Value::Uuid(other)]) {
            Ok(Value::Uuid(id)) => id,
            other => panic!("{other:?}"),
        };
        let (a, b) = (beside(), beside());
        assert_ne!(a, b);
        assert_eq!([a, b].map(|id| id.as_u128() as u16), [0x1234; 2]);
        assert_eq!(a.get_version_num(), 7);
        assert_eq!(uuid_v4().get_version_num(), 4);
    }

    #[test]
    fn only_what_never_varies_is_constant() {
        let call = |f| Expr::Call(f, Vec::new());
        for e in [
            Expr::Column(0),
            Expr::Param(0),
            call(Function::Now),
            call(Function::UuidV4),
            call(Function::UuidV7),
        ] {
            let nested = Expr::Coalesce(vec![Expr::Const(Value::Int(1)), e.clone()]);
            assert!(
                e.constant().is_none() && nested.constant().is_none(),
                "{e:?}"
            );
        }
        let mut e = Expr::Coalesce(vec![Expr::Param(1), call(Function::Now)]);
        e.fill(&[Value::Int(1), Value::Null], &Value::Timestamptz(5));
        assert_eq!(e.constant(), Some(Ok(Value::Timestamptz(5))));
    }
}
