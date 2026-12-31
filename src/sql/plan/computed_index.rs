//! What an index has besides columns: expressions, and the condition of `WHERE`.
//!
//! The table gets a column for each, which is worked out like one with `GENERATED ALWAYS AS (…) STORED`, but nobody can see
//! it. So an index only ever has columns. A query uses it because [`Select::use_computed`] replaces the expression with the
//! column. An index with `WHERE` only has the rows with `true` in the column of the condition, see [`Expr::says`].

use std::sync::Arc;

use sqlparser::ast::Expr as Ast;

use super::IndexKey;
use super::alter::Draft;
use super::check::{bind_fixed, without_table};
use super::parse::parse_expression;
use super::schema::with_schemas_of_types;
use super::{Relation, Select, SortKey};
use crate::sql::catalog::{Column, Default, Table, TableIndex};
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

/// The `UNIQUE` index that `ON CONFLICT (…) WHERE …` means. `keys` are columns and expressions.
pub(super) fn index_with<'t>(
    table: &'t Arc<Table>,
    keys: &[Ast],
    condition: Option<&Ast>,
    types: &Types,
) -> Result<Option<&'t TableIndex>, SqlError> {
    let mut wanted = Vec::new();
    for key in keys {
        let column = match IndexKey::of(key) {
            IndexKey::Column(name) => table.column(&name),
            IndexKey::Expression(e) => {
                let (_, ty, value) = bind_key(table, &e, types, false)?;
                let is_it =
                    |(i, g): &(usize, &Generated)| g.value == value && table.columns[*i].ty == ty;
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
    // Until it is filled, it isn't there yet.
    let mut uniques = table.uniques().filter(|(_, unique)| unique.is_filled);
    let found = uniques.find(|(index, _)| {
        wanted.iter().all(|column| index.columns.contains(column))
            && index.columns.iter().all(|column| wanted.contains(column))
            && index.has_all(table, condition.as_ref())
    });
    Ok(found.map(|(index, _)| index))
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
        let new = Generated::new(sql, value);
        let mut reads = new.reads.iter().map(|read| &self.table.columns[*read]);
        if reads.any(|other| other.generated().is_some()) {
            return Err(SqlError::unsupported(
                "an index on an expression with a generated column",
            ));
        }
        let mut known = self.table.computed();
        if let Some((index, _)) =
            known.find(|(index, known)| known.sql == new.sql && self.table.columns[*index].ty == ty)
        {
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
        let in_index = |index: usize| table.indexes.iter().any(|i| i.columns.contains(&index));
        let computed = table.computed().filter(|(index, _)| in_index(*index));
        let mut computed: Vec<_> = computed.map(|(i, g)| (i, g.value.clone())).collect();
        if computed.is_empty() {
            return;
        }
        // One can be a part of another.
        computed.sort_by_key(|(_, value)| {
            let mut size = 0;
            value.clone().visit(&mut |_| size += 1);
            std::cmp::Reverse(size)
        });
        for (index, value) in computed {
            let mut replace = |e: &mut Expr| {
                if *e == value {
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
        let condition = table.columns[only].generated().map(|g| &g.value);
        condition.is_some_and(|condition| filter.is_some_and(|filter| filter.says(condition)))
    }
}

impl Expr {
    /// Whether `other` is true for each row that this is true for, as far as one can tell from their form.
    fn says(&self, other: &Self) -> bool {
        if self == other {
            return true;
        }
        let is_true = |e: &Self| *e == Self::Const(Value::Bool(true));
        match (self, other) {
            (Self::Compare(CompareOp::Equal, a, b), _) if is_true(b) => a.says(other),
            (_, Self::Compare(CompareOp::Equal, a, b)) if is_true(b) => self.says(a),
            (_, Self::And(a, b)) => self.says(a) && self.says(b),
            (Self::Or(a, b), _) => a.says(other) && b.says(other),
            (Self::And(a, b), _) if a.says(other) || b.says(other) => true,
            (_, Self::Or(a, b)) => self.says(a) || self.says(b),
            (Self::And(..), _) => false,
            (_, Self::Not(not)) if let Self::IsNull(value) = &**not => self.needs(value),
            (Self::Compare(op, a, b), Self::Compare(other, c, d)) => {
                says_comparison((a, *op, b), (c, *other, d))
                    || says_comparison((b, op.swapped(), a), (c, *other, d))
            }
            (Self::Compare(CompareOp::Equal, a, b), Self::In(c, list)) if a == c => {
                b.is_known() && list.contains(b)
            }
            (Self::In(a, list), Self::In(b, all)) if a == b => {
                list.iter().all(|e| e.is_known() && all.contains(e))
            }
            (Self::In(a, list), Self::Compare(op, b, c)) if a == b => {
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
            Self::Compare(_, a, b) => **a == *value || **b == *value,
            Self::Between(a, ..) | Self::In(a, _) | Self::InSet(a, _) => **a == *value,
            Self::Like { text, .. } => **text == *value,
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
    if a != b || value.is_null() || bound.is_null() {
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
    use crate::numbers::TableNumber;

    /// Whether one condition says another one, for a table with the numbers `a` and `b` and the text `s`.
    fn says(one: &str, other: &str) -> bool {
        let columns = [("a", Type::Int8), ("b", Type::Int8), ("s", Type::Text)];
        let table = Arc::new(Table {
            is_new: false,
            newer: None,
            shows_time: false,
            number: TableNumber::new(3),
            version: 0,
            name: "t".into(),
            columns: columns.map(|(name, ty)| Column::new(name, ty)).into(),
            key: vec![0],
            placed_by: None,
            checks: Vec::new(),
            references: Vec::new(),
            indexes: Vec::new(),
            sequences: Vec::new(),
            about: Arc::default(),
        });
        let bind = |sql| {
            let e = parse_expression(sql).unwrap();
            bind_key(&table, &e, &Types::default(), true).unwrap().2
        };
        bind(one).says(&bind(other))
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
        ] {
            assert!(!says(one, other), "{one}: {other}");
        }
    }
}
