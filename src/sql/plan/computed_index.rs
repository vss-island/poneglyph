//! What an index has besides columns: expressions, and the condition of `WHERE`.
//!
//! The table gets a column for each, which is worked out like one with `GENERATED ALWAYS AS (…) STORED`, but nobody can see
//! it. So an index only ever has columns. A query uses it because [`Select::use_computed`] replaces the expression with the
//! column. An index with `WHERE` only has the rows with `true` in the column of the condition, see [`Expr::says`].
//!
//! For rows that no index with an expression has, the expression can fail, such as `10 / n` in an index `WHERE n <> 0`. Their
//! column has a null then. So a query only uses the column if one of these indexes has all rows that it looks for.

use std::collections::HashSet;
use std::sync::Arc;

use sqlparser::ast::Expr as Ast;

use super::IndexKey;
use super::alter::Draft;
use super::check::{bind_fixed, without_table};
use super::parse::parse_expression;
use super::schema::with_schemas_of_types;
use super::{Conflict, Relation, Select, SortKey};
use crate::sql::catalog::{Column, Default, Table, TableIndex, to_stored};
use crate::sql::enums::Types;
use crate::sql::error::{SqlError, code};
use crate::sql::expr::{CompareOp, Expr};
use crate::sql::generated::Generated;
use crate::sql::value::{Type, Value};

/// The text of an expression, its type and its value. `WHERE` has a condition.
fn bind_key(
    table: &Arc<Table>,
    e: &Ast,
    types: &Types,
    is_condition: bool,
) -> Result<(String, Type, Expr), SqlError> {
    let sql = with_schemas_of_types(e, types).to_string();
    // Like that of a table, its text is read again.
    let e = parse_expression(&sql)?;
    let mut ty = Type::Bool;
    let value = bind_fixed(table, &e, types, "an index", |binder, e| {
        if is_condition {
            return binder.bind_condition(e, "WHERE");
        }
        let bound = binder.bind(e)?;
        // The type can get more labels, and no entry changes then.
        if binder.lists_labels {
            let message = "functions in index expression must be marked IMMUTABLE";
            return Err(SqlError::new(code::BAD_DEFINITION, message));
        }
        ty = bound.ty.unwrap_or(Type::Text);
        binder.convert(bound, ty, false)
    })?;
    if !is_condition {
        super::create_table::check_key_type(ty)?;
    }
    Ok((without_table(&sql)?, ty, value))
}

/// What `ON CONFLICT (…) WHERE …` means. `keys` are columns and expressions. `None` if there is no such index.
pub(super) fn conflict_with(
    table: &Arc<Table>,
    keys: &[Ast],
    condition: Option<&Ast>,
    types: &Types,
) -> Result<Option<Conflict>, SqlError> {
    let mut wanted = Vec::new();
    for key in keys {
        let column = match IndexKey::of(key) {
            IndexKey::Column(name) => table.column(&name),
            IndexKey::Expression(e) => {
                let (_, ty, value) = bind_key(table, &e, types, false)?;
                let is_it = |(i, g): &(usize, &Generated)| {
                    table.columns[*i].ty == ty && g.value.is_identical(&value)
                };
                table.computed().find(is_it).map(|(index, _)| index)
            }
        };
        let Some(column) = column else {
            return Ok(None);
        };
        wanted.push(column);
    }
    let condition = condition.map(|e| bind_key(table, e, types, true));
    let condition = condition.transpose()?.map(|(_, _, value)| value);
    let is_same = |columns: &[usize]| {
        wanted.iter().all(|column| columns.contains(column))
            && columns.iter().all(|column| wanted.contains(column))
    };
    if is_same(&table.key) {
        return Ok(Some(Conflict::Key));
    }
    // Until it is filled, it isn't there yet.
    let uniques = table.uniques().filter(|(_, unique)| unique.is_filled);
    let found = uniques
        .map(|(index, _)| index)
        .filter(|index| is_same(&index.columns) && index.has_all(table, condition.as_ref()));
    let found: Vec<_> = found.collect();
    // A row that is in one of the others then has an entry in this one too, so it is enough to look there.
    let value_of = |index: &TableIndex| Some(&table.columns[index.only?].generated()?.value);
    let has_others = |index: &&&TableIndex| {
        let mut others = found.iter().filter(|other| other.number != index.number);
        others.all(|other| index.has_all(table, value_of(other)))
    };
    match found.iter().find(has_others) {
        Some(index) => Ok(Some(Conflict::Unique(index.number))),
        None if found.is_empty() => Ok(None),
        None => {
            let what =
                "ON CONFLICT with several indexes, of which none has all rows of the others,";
            Err(SqlError::unsupported(what).hint("Give it a condition that fits only one of them."))
        }
    }
}

impl Draft<'_> {
    /// The hidden column with the values of an expression, which is a new one if the table has none.
    pub(super) fn computed_column(
        &mut self,
        e: &Ast,
        is_condition: bool,
    ) -> Result<usize, SqlError> {
        let (sql, ty, value) = bind_key(&self.table, e, &self.catalog.types, is_condition)?;
        // Only the text is stored, and then only the types of the columns are known.
        let known = Types::of(&self.table.columns);
        let again = bind_key(&self.table, &parse_expression(&sql)?, &known, is_condition);
        if !again.is_ok_and(|(_, of, again)| of == ty && again == value) {
            let what = "an index that names a type that no column of the table has";
            return Err(SqlError::unsupported(what));
        }
        if to_stored(ty).is_none() {
            let what = format!("an index on an expression of the type {}", ty.name());
            return Err(SqlError::unsupported(what).hint("Convert it to another type."));
        }
        let new = Generated::new(sql, value);
        let mut reads = new.reads.iter().map(|read| &self.table.columns[*read]);
        if reads.any(|other| other.generated().is_some()) {
            return Err(SqlError::unsupported(
                "an index on an expression with a generated column",
            ));
        }
        let mut known = self.table.computed();
        // The text can be another one, such as with more parentheses.
        let is_it = |(index, known): &(usize, &Generated)| {
            self.table.columns[*index].ty == ty && known.value.is_identical(&new.value)
        };
        if let Some((index, _)) = known.find(is_it) {
            return Ok(index);
        }
        drop(known);
        self.check_room()?;
        let index = self.table.columns.len();
        self.table().columns.push(Column {
            default: Some(Default::Generated(new)),
            missing: Some(Value::Null),
            ..Column::hidden(ty)
        });
        Ok(index)
    }

    /// Takes away the hidden columns that no index needs any more.
    pub(super) fn forget_computed(&mut self) {
        let old = self
            .indexes
            .iter()
            .map(|(_, index)| (&index.columns, index.only));
        let new = self
            .uniques
            .iter()
            .map(|(_, index)| (&index.columns, index.only));
        let used = old
            .chain(new)
            .flat_map(|(columns, only)| columns.iter().copied().chain(only));
        let used: Vec<usize> = used.collect();
        if self
            .table
            .computed()
            .any(|(index, _)| !used.contains(&index))
        {
            self.table().keep_computed(|index| used.contains(&index));
        }
    }
}

impl Select {
    /// Replaces the expressions that the only table has a hidden column for.
    pub fn use_computed(&mut self) {
        let [Relation::Table(table)] = &self.tables[..] else {
            return;
        };
        for (index, value) in table.values_in_indexes(self.filter.as_ref()) {
            let mut replace = |e: &mut Expr| {
                if e.is_identical(&value) {
                    *e = Expr::Column(index);
                }
            };
            self.filter.iter_mut().for_each(|e| e.visit(&mut replace));
            match &mut self.grouping {
                Some(grouping) => {
                    grouping.keys.iter_mut().for_each(|e| e.visit(&mut replace));
                    let arguments = grouping.aggregates.iter_mut().flat_map(|a| &mut a.arg);
                    arguments.for_each(|e| e.visit(&mut replace));
                }
                None => {
                    self.output.iter_mut().for_each(|e| e.visit(&mut replace));
                    for order in &mut self.order {
                        if let SortKey::Expr(e) = &mut order.by {
                            e.visit(&mut replace);
                        }
                    }
                }
            }
        }
    }
}

impl TableIndex {
    /// Whether it has all rows that match a filter.
    pub fn has_all(&self, table: &Table, filter: Option<&Expr>) -> bool {
        let Some(only) = self.only else {
            return true;
        };
        let (Some(condition), Some(filter)) = (table.columns[only].generated(), filter) else {
            return false;
        };
        if filter.says(&condition.value) {
            return true;
        }
        // The filter can have hidden columns already, see `Select::use_computed`.
        let mut filter = filter.clone();
        let mut has_hidden = false;
        filter.visit(&mut |e| {
            if let Expr::Column(index) = *e
                && let Some((_, hidden)) = table.computed().find(|(i, _)| *i == index)
            {
                *e = hidden.value.clone();
                has_hidden = true;
            }
        });
        has_hidden && filter.says(&condition.value)
    }
}

impl Table {
    /// The hidden columns that indexes find rows by, and their values, as far as they have one for each row that matches a
    /// filter. If one is a part of another, it comes after that.
    fn values_in_indexes(&self, filter: Option<&Expr>) -> Vec<(usize, Expr)> {
        let mut computed = self.computed().peekable();
        if computed.peek().is_none() {
            return Vec::new();
        }
        let indexes = self.indexes.iter();
        let usable: Vec<_> = indexes.filter(|i| i.has_all(self, filter)).collect();
        let in_index = |index: usize| usable.iter().any(|i| i.columns.contains(&index));
        let computed = computed.filter(|(index, _)| in_index(*index));
        let mut computed: Vec<_> = computed.map(|(i, g)| (i, g.value.clone())).collect();
        computed.sort_by_cached_key(|(_, value)| {
            let mut size = 0;
            value.clone().visit(&mut |_| size += 1);
            std::cmp::Reverse(size)
        });
        computed
    }
}

/// The pairs of an `AND` and an `OR` of which the first doesn't say the second. Both can be taken apart, in any order, so
/// without this the time would grow exponentially with their parts.
type Failed = HashSet<(*const Expr, *const Expr)>;

impl Expr {
    /// Whether `other` is true for each row that this is true for, as far as one can tell from their form.
    fn says(&self, other: &Self) -> bool {
        self.says_or_failed(other, &mut Failed::new())
    }

    fn says_or_failed(&self, other: &Self, failed: &mut Failed) -> bool {
        if let (Self::And(a, b), Self::Or(c, d)) = (self, other) {
            let pair = (&raw const *self, &raw const *other);
            if failed.contains(&pair) {
                return false;
            }
            let says = a.says_or_failed(other, failed)
                || b.says_or_failed(other, failed)
                || self.says_or_failed(c, failed)
                || self.says_or_failed(d, failed);
            if !says {
                failed.insert(pair);
            }
            return says;
        }
        if self.is_identical(other) {
            return true;
        }
        let is_true = |e: &Self| *e == Self::Const(Value::Bool(true));
        match (self, other) {
            (Self::Compare(CompareOp::Equal, a, b), _) if is_true(b) => {
                a.says_or_failed(other, failed)
            }
            (_, Self::Compare(CompareOp::Equal, a, b)) if is_true(b) => {
                self.says_or_failed(a, failed)
            }
            (_, Self::And(a, b)) => {
                self.says_or_failed(a, failed) && self.says_or_failed(b, failed)
            }
            (Self::Or(a, b), _) => {
                a.says_or_failed(other, failed) && b.says_or_failed(other, failed)
            }
            (Self::And(a, b), _) => {
                a.says_or_failed(other, failed) || b.says_or_failed(other, failed)
            }
            (_, Self::Or(a, b)) => self.says_or_failed(a, failed) || self.says_or_failed(b, failed),
            (_, Self::Not(not)) if let Self::IsNull(value) = &**not => self.needs(value),
            (Self::Compare(op, a, b), Self::Compare(other, c, d)) => {
                says_comparison((a, *op, b), (c, *other, d))
                    || says_comparison((b, op.swapped(), a), (c, *other, d))
            }
            (Self::Compare(CompareOp::Equal, a, b), Self::In(c, list)) if a.is_identical(c) => {
                b.is_known() && list.contains(b)
            }
            (Self::In(a, list), Self::In(b, all)) if a.is_identical(b) => {
                list.iter().all(|e| e.is_known() && all.contains(e))
            }
            (Self::In(a, list), Self::Compare(op, b, c)) if a.is_identical(b) => {
                let says = |e| says_comparison((a, CompareOp::Equal, e), (b, *op, c));
                list.iter().all(says)
            }
            _ => false,
        }
    }

    fn is_known(&self) -> bool {
        matches!(self, Self::Const(value) if !value.is_null())
    }

    /// Whether this can't be true if the value is null.
    fn needs(&self, value: &Self) -> bool {
        match self {
            Self::Compare(_, a, b) => a.is_identical(value) || b.is_identical(value),
            Self::Between(a, ..) | Self::In(a, _) | Self::InSet(a, _) => a.is_identical(value),
            Self::Like { text, .. } => text.is_identical(value),
            _ => false,
        }
    }
}

/// Whether the first comparison says the second one. Both must be of the same thing with a constant.
fn says_comparison(
    (a, op, value): (&Expr, CompareOp, &Expr),
    (b, other, bound): (&Expr, CompareOp, &Expr),
) -> bool {
    use CompareOp::*;
    let (Expr::Const(value), Expr::Const(bound)) = (value, bound) else {
        return false;
    };
    if !a.is_identical(b) || value.is_null() || bound.is_null() {
        return false;
    }
    let holds = |op, a: &Value, b: &Value| {
        let of = |v: &Value| Box::new(Expr::Const(v.clone()));
        let e = Expr::Compare(op, of(a), of(b));
        e.eval(&|_| Value::Null) == Ok(Value::Bool(true))
    };
    match (op, other) {
        (Equal, _) => holds(other, value, bound),
        (Greater, Greater | GreaterOrEqual | NotEqual) => holds(GreaterOrEqual, value, bound),
        (GreaterOrEqual, GreaterOrEqual) => holds(GreaterOrEqual, value, bound),
        (GreaterOrEqual, Greater | NotEqual) => holds(Greater, value, bound),
        (Less, Less | LessOrEqual | NotEqual) => holds(LessOrEqual, value, bound),
        (LessOrEqual, LessOrEqual) => holds(LessOrEqual, value, bound),
        (LessOrEqual, Less | NotEqual) => holds(Less, value, bound),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::indexes::{Index, Progress};
    use crate::numbers::{TableNumber, Time};

    /// It has the numbers `a` and `b` and the text `s`.
    fn table() -> Arc<Table> {
        let columns = [("a", Type::Int8), ("b", Type::Int8), ("s", Type::Text)];
        Arc::new(Table {
            is_new: false,
            newer: None,
            shows_time: false,
            number: TableNumber::new(3),
            version: 0,
            name: "t".into(),
            columns: columns.map(|(name, ty)| Column::new(name, ty)).into(),
            key: vec![0],
            placed_by: Some(vec![0]),
            checks: Vec::new(),
            references: Vec::new(),
            indexes: Vec::new(),
            sequences: Vec::new(),
            about: Arc::default(),
        })
    }

    /// Whether one condition says another one.
    fn says(one: &str, other: &str) -> bool {
        let table = table();
        let bind = |sql| {
            let e = parse_expression(sql).unwrap();
            bind_key(&table, &e, &Types::default(), true).unwrap().2
        };
        bind(one).says(&bind(other))
    }

    /// A row from before the index doesn't have the value, so additions to `b` that are posted later change its entry.
    #[test]
    fn an_index_reads_what_old_rows_need_for_its_expressions() {
        let mut table = table();
        let e = parse_expression("b + 1").unwrap();
        let (sql, ty, value) = bind_key(&table, &e, &Types::default(), false).unwrap();
        Arc::make_mut(&mut table).columns.push(Column {
            default: Some(Default::Generated(Generated::new(sql, value))),
            missing: Some(Value::Null),
            ..Column::hidden(ty)
        });
        let of_table = TableIndex {
            number: TableNumber::new(9),
            columns: vec![3],
            only: None,
            unique: None,
        };
        let index = Index {
            number: of_table.number,
            table: table.number,
            columns: [3].into(),
            known: table.known_by(&of_table),
            usable_from: Time::ZERO,
            progress: Progress::Ready,
        };
        assert_eq!(
            [0, 1, 2, 3].map(|i| index.reads(i)),
            [false, true, false, true]
        );
    }

    #[test]
    fn a_condition_can_say_another_one() {
        for (one, other) in [
            ("a = 5", "a = 5"),
            ("b = 1 AND a = 5", "a = 5"),
            ("a = 5 AND s = 'x' AND b = 1", "b = 1 AND a = 5"),
            ("a = 5", "a = 5 OR b = 1"),
            ("a = 5 OR a = 7", "a > 4"),
            ("a = 5", "a >= 5"),
            ("a > 5", "a > 5"),
            ("a > 6", "a >= 5"),
            ("a > 5", "a <> 5"),
            ("7 < a", "a > 5"),
            ("a <= 3", "a < 4"),
            ("a IN (1, 2)", "a IN (1, 2, 3)"),
            ("a = 2", "a IN (1, 2, 3)"),
            ("a IN (6, 7)", "a > 5"),
            ("s = 'x'", "s IS NOT NULL"),
            ("a > 5", "a IS NOT NULL"),
            ("s LIKE 'x%'", "s IS NOT NULL"),
            ("a + b = 3", "a + b > 2"),
            ("a = 5 AND (b = 1 OR b = 2)", "s = 'x' OR (a > 4 AND b < 3)"),
        ] {
            assert!(says(one, other), "{one}: {other}");
        }
    }

    #[test]
    fn a_condition_never_says_too_much() {
        for (one, other) in [
            ("a = 5 OR b = 1", "a = 5"),
            ("b = 5", "a = 5"),
            ("a = 6", "a = 5"),
            ("a >= 5", "a > 5"),
            ("a > 4", "a > 5"),
            ("a > 5", "a < 9"),
            ("a <> 5", "a > 5"),
            ("a IN (1, 4)", "a IN (1, 2, 3)"),
            ("a IN (5, 6)", "a > 5"),
            ("a IS NULL", "a IS NOT NULL"),
            ("a = 5 OR a IS NULL", "a IS NOT NULL"),
            ("a = b", "s IS NOT NULL"),
            ("a > b", "a > 5"),
            ("a = NULL", "a > 5"),
            ("a > 5", "a = NULL"),
            ("NOT a > 5", "a > 5"),
            ("a * 1.0 = 5", "(a * 1.00)::text = '5.00' AND a * 1.0 = 5"),
            (
                "'2026-01-31'::timestamp + a * interval '30 days' > '2026-03-01'",
                "'2026-01-31'::timestamp + a * interval '1 month' > '2026-03-01'",
            ),
        ] {
            assert!(!says(one, other), "{one}: {other}");
        }
    }

    /// Going through all ways to take these apart would take years.
    #[test]
    fn conditions_with_many_parts_are_compared_quickly() {
        let filter: Vec<_> = (0..60).map(|i| format!("a <> {i}")).collect();
        let filter = filter.join(" AND ");
        let condition: Vec<_> = (0..60).map(|i| format!("(a = {i} AND b = {i})")).collect();
        let condition = condition.join(" OR ");
        assert!(!says(&filter, &condition));
        let condition = format!("{condition} OR a <> 59");
        assert!(says(&filter, &condition));
    }
}
