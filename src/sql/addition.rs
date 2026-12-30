//! Updates that only add to numbers, such as `balance = balance - 5` with `WHERE balance >= 5`.
//!
//! The order of several such changes doesn't matter to what comes out. So a shard can hold them for many
//! undecided transactions at the same time, as long as each of them would be right whichever of the
//! others are made. [`crate::adders`] looks after that. This finds out which updates are of this
//! kind, and what each of them needs.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive, Zero};

use super::catalog::{Limit, Table, encode_row};
use super::change::{MAX_WORK, Step};
use super::expr::{ArithOp, CompareOp, Expr, add};
use super::value::{Type, Value};

/// What a transaction adds to one column of a row. The limits are about the value before that.
///
/// If the amount is 0, the transaction only depends on the column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Addition {
    pub column: u16,
    pub amount: Value,
    pub at_least: Value,
    pub at_most: Value,
}

/// A column without its own limit only takes part up to this many digits before and after the decimal
/// point. Larger numbers would make the shard slow.
const MAX_DIGITS: i64 = 100;

/// The number in a value, or `None` for a null and for other types.
pub(crate) fn number(value: &Value) -> Option<BigDecimal> {
    match value {
        Value::Int(n) => Some((*n).into()),
        Value::Numeric(n) => Some(n.clone()),
        _ => None,
    }
}

/// The number in a value, if it is not much longer than others. That would make the sums slow.
fn short_number(value: &Value) -> Option<BigDecimal> {
    let n = number(value)?;
    let is_short = n.digits() <= 2 * MAX_DIGITS as u64
        && (-MAX_DIGITS..=MAX_DIGITS).contains(&n.fractional_digit_count());
    is_short.then_some(n)
}

/// Reads all values of a stored row.
pub(crate) fn load_row(mut stored: &[u8]) -> Option<Vec<Value>> {
    let mut row = Vec::new();
    while !stored.is_empty() {
        row.push(Value::load(&mut stored)?);
    }
    Some(row)
}

/// Makes additions to a stored row. Returns `None` if they can't have been meant for it.
pub(crate) fn add_to(stored: &[u8], additions: &[Addition]) -> Option<Arc<[u8]>> {
    let mut row = load_row(stored)?;
    for Addition { column, amount, .. } in additions {
        let value = row.get_mut(usize::from(*column))?;
        *value = match (&*value, amount) {
            (Value::Int(a), Value::Int(b)) => Value::Int(a.checked_add(*b)?),
            (Value::Numeric(a), Value::Numeric(b)) => Value::Numeric(add(a.clone(), b.clone())),
            _ => return None,
        };
    }
    Some(encode_row(&row))
}

/// What the steps come to for a row, if all of them only add to numbers. The row's own numbers may
/// not meet the limits.
///
/// `None` means that the steps have to be worked out for exactly one version of the row. That is also
/// the answer if they don't fit to this one at all.
///
/// Shards call this, so it must not take long and must not panic.
pub(crate) fn additions<'a>(
    steps: impl Iterator<Item = Option<&'a Step>>,
    row: &[Value],
) -> Option<Vec<Addition>> {
    let find = || {
        let steps = steps.collect::<Option<Vec<_>>>()?;
        let mut sums = Sums {
            table: &steps.first()?.table,
            row,
            changed: vec![false; row.len()],
            sums: Vec::new(),
        };
        for (target, _) in steps.iter().filter_map(|step| step.set.as_ref()).flatten() {
            *sums.changed.get_mut(*target)? = true;
        }
        let mut work = 0;
        for step in steps {
            work += step.work_before(row) + step.work_of_checks(row);
            if work > 2 * MAX_WORK || step.table.columns.len() != row.len() {
                return None;
            }
            sums.add_step(step)?;
        }
        // A null stays null, whatever is added.
        if sums.sums.iter().any(|sum| row[sum.column].is_null()) {
            return None;
        }
        sums.finish()
    };
    catch_unwind(AssertUnwindSafe(find)).ok().flatten()
}

/// The kind of numbers that a column has.
#[derive(Clone, Copy)]
struct Numbers {
    ty: Type,
    /// The decimal places of every number in it, if that is fixed.
    scale: Option<i64>,
    /// How many digits there can be before the decimal point. Not for integers.
    digits: i64,
}

impl Numbers {
    /// `None` if nothing can be added to the column.
    fn of(table: &Table, index: usize) -> Option<Self> {
        let column = table.columns.get(index)?;
        // No UPDATE that gets here can change a key.
        if !column.ty.is_exact() || table.key.contains(&index) {
            return None;
        }
        let (scale, digits) = match column.limit {
            _ if column.ty.is_integer() => (Some(0), 0),
            Limit::Digits(precision, scale) => {
                let scale = i64::from(scale);
                (Some(scale), i64::from(precision) - scale)
            }
            _ => (None, MAX_DIGITS),
        };
        Some(Self {
            ty: column.ty,
            scale,
            digits,
        })
    }

    /// The difference between neighbors, if there are any.
    fn unit(&self) -> Option<BigDecimal> {
        Some(BigDecimal::new(1.into(), self.scale?))
    }

    /// The lowest and highest number that the column can have.
    fn range(&self) -> (BigDecimal, BigDecimal) {
        if let Some((low, high)) = self.ty.integer_range() {
            return (low.into(), high.into());
        }
        let limit = BigDecimal::new(1.into(), -self.digits);
        let high = match self.unit() {
            Some(unit) => limit - unit,
            None => limit,
        };
        (-high.clone(), high)
    }

    fn value(&self, n: BigDecimal) -> Option<Value> {
        Some(if self.ty.is_integer() {
            Value::Int(n.to_i64()?)
        } else {
            Value::Numeric(n)
        })
    }
}

/// What the steps so far add to a column, and the limits of the value before all of them.
struct Sum {
    column: usize,
    numbers: Numbers,
    amount: BigDecimal,
    low: BigDecimal,
    high: BigDecimal,
}

impl Sum {
    /// Demands that the value as it is after the steps so far lies between two others.
    fn limit(&mut self, low: Option<BigDecimal>, high: Option<BigDecimal>) {
        if let Some(low) = low {
            self.low = (low - &self.amount).max(self.low.clone());
        }
        if let Some(high) = high {
            self.high = (high - &self.amount).min(self.high.clone());
        }
    }
}

/// What several steps do to a row.
struct Sums<'a> {
    table: &'a Table,
    row: &'a [Value],
    /// For each column, whether any of the steps sets it.
    changed: Vec<bool>,
    sums: Vec<Sum>,
}

/// An expression that is a column plus a number, or a number minus a column.
struct Linear {
    column: usize,
    is_negative: bool,
    offset: BigDecimal,
}

impl Sums<'_> {
    /// `None` if the column has no numbers that can be added to.
    fn of(&mut self, column: usize) -> Option<&mut Sum> {
        let index = match self.sums.iter().position(|sum| sum.column == column) {
            Some(index) => index,
            None => {
                let numbers = Numbers::of(self.table, column)?;
                let (low, high) = numbers.range();
                self.sums.push(Sum {
                    column,
                    numbers,
                    amount: BigDecimal::zero(),
                    low,
                    high,
                });
                self.sums.len() - 1
            }
        };
        self.sums.get_mut(index)
    }

    fn add_step(&mut self, step: &Step) -> Option<()> {
        if let Some(filter) = &step.filter {
            self.demand(filter, false)?;
        }
        // All of them read the columns as they were before the step.
        let mut amounts = Vec::new();
        for (target, value) in step.set.as_ref()? {
            let linear = self.linear(value)?;
            if linear.column != *target || linear.is_negative {
                return None;
            }
            amounts.push((linear.column, linear.offset));
        }
        for (column, amount) in &amounts {
            let sum = self.of(*column)?;
            let amount = match sum.numbers.scale {
                Some(scale) => {
                    let rounded = amount.with_scale_round(scale, RoundingMode::HalfUp);
                    // Whether the result is rounded up or down can depend on the order.
                    if rounded != *amount {
                        return None;
                    }
                    rounded
                }
                None if amount.fractional_digit_count() > MAX_DIGITS => return None,
                None => amount.clone(),
            };
            sum.amount = add(sum.amount.clone(), amount);
            let (low, high) = sum.numbers.range();
            sum.limit(Some(low), Some(high));
        }
        for check in &self.table.checks {
            // The others were right before, and their columns are still the same. Nobody knows that of one that isn't
            // valid.
            let is_touched = |(column, _): &(usize, _)| check.reads.contains(column);
            if !check.is_valid || amounts.iter().any(is_touched) {
                self.demand(&check.condition, true)?;
            }
        }
        Some(())
    }

    /// Notes what has to be true for a condition. If `or_null`, it is enough that it isn't false.
    fn demand(&mut self, condition: &Expr, or_null: bool) -> Option<()> {
        match condition {
            Expr::And(a, b) => {
                self.demand(a, or_null)?;
                self.demand(b, or_null)
            }
            _ if self.stays(condition) => match self.eval(condition)? {
                Value::Bool(true) => Some(()),
                Value::Null if or_null => Some(()),
                _ => None,
            },
            Expr::Or(a, b) => {
                let (known, other) = match (self.stays(a), self.stays(b)) {
                    (true, _) => (a, b),
                    (_, true) => (b, a),
                    _ => return None,
                };
                match self.eval(known)? {
                    // If this is the first side, the other one isn't computed.
                    Value::Bool(true) if std::ptr::eq(known, a) => Some(()),
                    Value::Bool(true) => cannot_fail(other).then_some(()),
                    Value::Null if or_null => cannot_fail(other).then_some(()),
                    _ => self.demand(other, or_null),
                }
            }
            Expr::Compare(_, a, b)
                if or_null && (self.is_unknown(a, b) || self.is_unknown(b, a)) =>
            {
                Some(())
            }
            Expr::Compare(op, a, b) => {
                if let Some(limit) = self.constant(b) {
                    self.compare(a, *op, limit)
                } else if let Some(limit) = self.constant(a) {
                    self.compare(b, op.swapped(), limit)
                } else if let Some(limit) = self.fixed(b) {
                    self.compare(a, *op, limit)
                } else {
                    let limit = self.fixed(a)?;
                    self.compare(b, op.swapped(), limit)
                }
            }
            Expr::Between(e, low, high) => {
                for (op, limit) in [
                    (CompareOp::GreaterOrEqual, low),
                    (CompareOp::LessOrEqual, high),
                ] {
                    let limit = self.constant(limit).or_else(|| self.fixed(limit))?;
                    self.compare(e, op, limit)?;
                }
                Some(())
            }
            _ => None,
        }
    }

    /// Whether comparing something with `null` gives null, because that is what it is in this row.
    fn is_unknown(&self, null: &Expr, other: &Expr) -> bool {
        self.stays(null) && self.eval(null).is_some_and(|v| v.is_null()) && cannot_fail(other)
    }

    fn compare(&mut self, value: &Expr, op: CompareOp, limit: BigDecimal) -> Option<()> {
        let linear = self.linear(value)?;
        let (op, limit) = if linear.is_negative {
            (op.swapped(), linear.offset - limit)
        } else {
            (op, limit - linear.offset)
        };
        let sum = self.of(linear.column)?;
        // The neighbor of the limit, or of the number that is next to it on that side.
        let beyond = |mode| {
            let scale = sum.numbers.scale?;
            Some(limit.with_scale_round(scale, mode))
        };
        let (low, high) = match op {
            CompareOp::Equal => (Some(limit.clone()), Some(limit)),
            CompareOp::GreaterOrEqual => (Some(limit), None),
            CompareOp::LessOrEqual => (None, Some(limit)),
            CompareOp::Greater => {
                let below = beyond(RoundingMode::Floor)?;
                (Some(below + sum.numbers.unit()?), None)
            }
            CompareOp::Less => {
                let above = beyond(RoundingMode::Ceiling)?;
                (None, Some(above - sum.numbers.unit()?))
            }
            CompareOp::NotEqual => return None,
        };
        sum.limit(low, high);
        Some(())
    }

    /// Reads an expression as a column and a number. It must also be possible to compute it, so this can
    /// add limits.
    fn linear(&mut self, e: &Expr) -> Option<Linear> {
        let (linear, ty) = match e {
            Expr::Column(column) => {
                self.of(*column)?;
                return Some(Linear {
                    column: *column,
                    is_negative: false,
                    offset: BigDecimal::zero(),
                });
            }
            Expr::Cast(e, from, to) if from.is_integer() && to.is_exact() => (self.linear(e)?, *to),
            Expr::Arith(op @ (ArithOp::Add | ArithOp::Subtract), a, b, ty) => {
                let (n, is_right) = if let Some(n) = self.constant(b) {
                    (n, true)
                } else if let Some(n) = self.constant(a) {
                    (n, false)
                } else if let Some(n) = self.fixed(b) {
                    (n, true)
                } else {
                    (self.fixed(a)?, false)
                };
                let mut linear = self.linear(if is_right { a } else { b })?;
                let n = match (op, is_right) {
                    (ArithOp::Subtract, true) => -n,
                    (ArithOp::Subtract, false) => {
                        linear.is_negative = !linear.is_negative;
                        linear.offset = -linear.offset;
                        n
                    }
                    _ => n,
                };
                linear.offset = add(linear.offset, n);
                (linear, *ty)
            }
            _ => return None,
        };
        if let Some((low, high)) = ty.integer_range() {
            let [low, high] = [low, high].map(|n| BigDecimal::from(n) - &linear.offset);
            let (low, high) = if linear.is_negative {
                (-high, -low)
            } else {
                (low, high)
            };
            self.of(linear.column)?.limit(Some(low), Some(high));
        }
        Some(linear)
    }

    /// The number that an expression has for this row, however much is added to it.
    fn constant(&self, e: &Expr) -> Option<BigDecimal> {
        if !self.stays(e) {
            return None;
        }
        match e {
            Expr::Const(value) => short_number(value),
            _ => short_number(&self.eval(e)?),
        }
    }

    /// The number that an expression has for this row as long as nobody adds to it. If there is one, that
    /// becomes a limit of the transaction. So it is only for expressions with columns that it doesn't change.
    fn fixed(&mut self, e: &Expr) -> Option<BigDecimal> {
        let mut columns = e.columns();
        columns.retain(|index| !self.is_constant(*index));
        for index in &columns {
            // Without a fixed scale, 1.0 can become 1.00, and a division can tell them apart.
            let scale = Numbers::of(self.table, *index)?.scale;
            if scale.is_none() || self.changed[*index] {
                return None;
            }
        }
        let n = short_number(&self.eval(e)?)?;
        for index in columns {
            let now = number(&self.row[index])?;
            self.of(index)?.limit(Some(now.clone()), Some(now));
        }
        Some(n)
    }

    /// Whether an expression has the same result however much is added to the row's numbers.
    fn stays(&self, e: &Expr) -> bool {
        let is_null = |e: &Expr| matches!(e, Expr::IsNull(e) if matches!(**e, Expr::Column(_)));
        let is_about_null = match e {
            Expr::Not(e) => is_null(e),
            e => is_null(e),
        };
        // The column after the last one is the time of the row, which does change.
        e.has_only(&|index| index < self.row.len() && (is_about_null || self.is_constant(index)))
    }

    /// Whether a column is the same however much is added to the row's numbers. A null is.
    fn is_constant(&self, index: usize) -> bool {
        match self.row.get(index) {
            Some(value) => value.is_null() || Numbers::of(self.table, index).is_none(),
            None => false,
        }
    }

    fn eval(&self, e: &Expr) -> Option<Value> {
        e.eval(&|index: usize| self.row[index].clone()).ok()
    }

    fn finish(self) -> Option<Vec<Addition>> {
        let additions = self.sums.into_iter().map(|sum| {
            // Limits can lie between two numbers of the column.
            let round = |n: BigDecimal, mode| match sum.numbers.scale {
                Some(scale) => n.with_scale_round(scale, mode),
                None => n,
            };
            Some(Addition {
                column: sum.column.try_into().ok()?,
                amount: sum.numbers.value(sum.amount)?,
                at_least: sum.numbers.value(round(sum.low, RoundingMode::Ceiling))?,
                at_most: sum.numbers.value(round(sum.high, RoundingMode::Floor))?,
            })
        });
        additions.collect()
    }
}

/// Whether an expression can be computed for every row.
fn cannot_fail(e: &Expr) -> bool {
    match e {
        Expr::Const(_) | Expr::Column(_) => true,
        Expr::Cast(e, Type::Int2, Type::Int4 | Type::Int8 | Type::Numeric)
        | Expr::Cast(e, Type::Int4, Type::Int8 | Type::Numeric)
        | Expr::Cast(e, Type::Int8, Type::Numeric)
        | Expr::Not(e)
        | Expr::IsNull(e) => cannot_fail(e),
        Expr::Compare(_, a, b) | Expr::And(a, b) | Expr::Or(a, b) | Expr::IsSame(a, b) => {
            cannot_fail(a) && cannot_fail(b)
        }
        Expr::Between(e, low, high) => [e, low, high].iter().all(|e| cannot_fail(e)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::super::change::work_out;
    use super::*;
    use crate::adders::fits;
    use crate::numbers::{TableNumber, Time};
    use crate::sim::Rng;
    use crate::sql::catalog::{Check, Column};
    use crate::sql::plan::check_condition;
    use crate::sql::testing;

    fn numeric(text: &str) -> Value {
        Value::parse(text, Type::Numeric).unwrap()
    }

    /// Conditions about more than one number, and other things that only `CHECK`s can have.
    const CONDITIONS: [&str; 24] = [
        "big - small >= 0",
        "small <= big",
        "small - big < 3",
        "0 - big <= small",
        "big BETWEEN small AND 9",
        "small BETWEEN -9 AND big",
        "money - small >= -100",
        "free >= money",
        "money + free > 0",
        "1 / free < money",
        "money = small",
        "state = 'open' OR big >= 0",
        "big >= 0 OR state = 'open'",
        "big + 1 > 0 OR state <> 'open'",
        "money IS NULL OR money > -50",
        "free >= -5 AND money <= 60.005",
        "money > 1 OR big + 1 > 0",
        "big <> 7",
        "NOT small < 0",
        "coalesce(money, 0) >= 0",
        "length(state) + id + small < 100",
        // These round.
        "money::bigint < 5",
        "money::bigint + 1 >= 3",
        "free::int <= 4",
    ];

    fn condition(table: &Arc<Table>, sql: &str) -> Expr {
        check_condition(table, sql).unwrap()
    }

    fn table() -> Arc<Table> {
        let column = |name, ty, limit| Column {
            limit,
            not_null: false,
            ..Column::new(name, ty)
        };
        Arc::new(Table {
            is_new: false,
            shows_time: false,
            number: TableNumber::new(1),
            version: 0,
            name: "t".into(),
            columns: vec![
                column("id", Type::Int8, Limit::None),
                column("small", Type::Int2, Limit::None),
                column("big", Type::Int8, Limit::None),
                column("money", Type::Numeric, Limit::Digits(4, 2)),
                column("free", Type::Numeric, Limit::None),
                column("state", Type::Text, Limit::None),
            ],
            key: vec![0],
            placed_by: Some(vec![0]),
            checks: Vec::new(),
            references: Vec::new(),
            indexes: Vec::new(),
            sequences: Vec::new(),
            comments: Arc::default(),
        })
    }

    const TYPES: [Type; 4] = [Type::Int2, Type::Int8, Type::Numeric, Type::Numeric];

    impl Rng {
        fn pick<T: Clone>(&mut self, from: &[T]) -> T {
            from[self.below(from.len() as u64) as usize].clone()
        }

        fn number(&mut self, ty: Type) -> Value {
            if ty.is_integer() {
                Value::Int(self.pick(&[-32_768, -9, -2, 0, 1, 2, 7, 30_000, i64::MAX, i64::MIN]))
            } else {
                numeric(self.pick(&["-99.99", "-3.5", "-0.01", "0", "0.10", "2", "7.25", "60"]))
            }
        }

        /// A column, possibly with something added or cast.
        fn value(&mut self, column: usize, amount: Value) -> Expr {
            let ty = TYPES[column - 1];
            let mut e = Expr::Column(column);
            if ty == Type::Int2 && self.below(2) == 0 {
                e = Expr::Cast(e.into(), Type::Int2, Type::Int8);
            }
            let ty = if ty.is_integer() { Type::Int8 } else { ty };
            let amount = match self.below(4) {
                // Text and keys stay as they are, so this has one result for each row.
                0 => {
                    let state = Expr::Const(Value::Text("open".into()));
                    let is_open =
                        Expr::Compare(CompareOp::Equal, Expr::Column(5).into(), state.into());
                    let other = if ty.is_integer() {
                        Value::Int(1)
                    } else {
                        numeric("1")
                    };
                    Expr::Case(
                        vec![(is_open, Expr::Const(amount))],
                        Expr::Const(other).into(),
                    )
                }
                _ => Expr::Const(amount),
            };
            match self.below(3) {
                0 => Expr::Arith(ArithOp::Add, e.into(), amount.into(), ty),
                1 => Expr::Arith(ArithOp::Add, amount.into(), e.into(), ty),
                _ => Expr::Arith(ArithOp::Subtract, e.into(), amount.into(), ty),
            }
        }

        fn condition(&mut self) -> Expr {
            let column = 1 + self.below(4) as usize;
            let ty = TYPES[column - 1];
            let limit = Expr::Const(self.number(ty));
            let e = match self.below(3) {
                0 => {
                    let n = self.number(ty);
                    self.value(column, n)
                }
                _ => Expr::Column(column),
            };
            use CompareOp::*;
            let op = self.pick(&[
                Equal,
                Less,
                LessOrEqual,
                Greater,
                GreaterOrEqual,
                GreaterOrEqual,
            ]);
            match self.below(8) {
                0 => Expr::Compare(op, limit.into(), e.into()),
                1 => {
                    let high = Expr::Const(self.number(ty));
                    Expr::Between(e.into(), limit.into(), high.into())
                }
                2 => Expr::Not(Expr::IsNull(Expr::Column(column).into()).into()),
                3 => {
                    let state = Expr::Const(Value::Text(self.pick(&["open", "closed"]).into()));
                    Expr::Compare(Equal, Expr::Column(5).into(), state.into())
                }
                4 => Expr::Or(
                    Expr::Compare(op, e.clone().into(), limit.into()).into(),
                    Expr::IsNull(e.into()).into(),
                ),
                _ => Expr::Compare(op, e.into(), limit.into()),
            }
        }

        /// The same table with some checks.
        fn checks(&mut self, table: &Arc<Table>) -> Arc<Table> {
            let mut new = Table::clone(table);
            for _ in 0..self.below(3) {
                let sql = self.pick(&CONDITIONS);
                let check = Check::new(sql.into(), sql.into(), condition(table, sql));
                new.checks.push(check);
            }
            Arc::new(new)
        }

        fn step(&mut self, table: &Arc<Table>) -> Step {
            let mut set = Vec::new();
            for column in 1..=4 {
                if self.below(2) == 0 {
                    let small = [-3, -1, 0, 1, 2, 5].map(Value::Int);
                    let ty = TYPES[column - 1];
                    let amount = match self.below(4) {
                        0 => self.number(ty),
                        _ if ty.is_integer() => self.pick(&small),
                        _ => numeric(self.pick(&["-1.5", "-1", "0.00", "0.25", "3", "0.001"])),
                    };
                    let mut e = self.value(column, amount);
                    if ty == Type::Int2 {
                        e = Expr::Cast(e.into(), Type::Int8, Type::Int2);
                    }
                    set.push((column, e));
                }
            }
            let mut filter = None;
            for _ in 0..self.below(3) {
                let condition = match self.below(5) {
                    0 => condition(table, self.pick(&CONDITIONS)),
                    _ => self.condition(),
                };
                filter = Some(match filter {
                    Some(filter) => Expr::And(Box::new(filter), condition.into()),
                    None => condition,
                });
            }
            Step::of(table.clone(), filter, Some(set))
        }

        fn row(&mut self) -> Vec<Value> {
            let of = |rng: &mut Self, values: &[&str]| match rng.below(12) {
                0 => Value::Null,
                _ => numeric(rng.pick(values)),
            };
            vec![
                Value::Int(1),
                Value::Int(self.pick(&[-32_768, 0, 5, 32_760])),
                Value::Int(self.pick(&[i64::MIN + 3, -1, 0, 8, i64::MAX])),
                of(self, &["-99.99", "0.00", "2.50", "98.00"]),
                of(self, &["-1.123", "0", "4.0", "1e20"]),
                Value::Text(self.pick(&["open", "closed"]).into()),
            ]
        }
    }

    /// Whatever adds to a row must do to it what the steps do that it is made of, or not fit.
    #[test]
    fn additions_do_the_same_as_their_steps() {
        let plain = table();
        let mut rng = Rng(1);
        let (mut added, mut refused, mut others) = (0, 0, 0);
        for n in 0..200_000 {
            let table = rng.checks(&plain);
            let steps: Vec<_> = (0..1 + rng.below(3)).map(|_| rng.step(&table)).collect();
            let row = rng.row();
            if table.check_row(&row).is_err() {
                continue; // It can't be there.
            }
            let stored = encode_row(&row);
            let steps = || steps.iter().map(Some);
            let expected = work_out(steps(), &stored, Time::new(7)).flatten();
            let Some(additions) = additions(steps(), &row) else {
                others += 1;
                continue;
            };
            let fits = fits(None, &row, &additions);
            let found = fits.then(|| add_to(&stored, &additions).unwrap());
            let decoded = |row: &Option<Arc<[u8]>>| row.as_ref().map(|r| load_row(r).unwrap());
            if expected.is_none() {
                refused += 1;
            } else {
                added += 1;
            }
            assert_eq!(
                decoded(&found),
                decoded(&expected),
                "{n}: {row:?}, {:?}, {additions:?}",
                steps().collect::<Vec<_>>()
            );
            assert_eq!(found, expected, "{n}: another form");
        }
        println!("{added} added, {refused} refused, {others} are not additions");
        assert!(added > 10_000 && refused > 10_000 && others > 10_000);
    }

    /// Which columns a payment and a reservation need to stay as they are.
    #[test]
    fn a_check_of_two_columns_fixes_the_one_that_is_not_changed() {
        let columns =
            "id int PRIMARY KEY, balance bigint, held bigint, lowest bigint, is_free bool";
        let sql = format!(
            "CREATE TABLE t ({columns}, CHECK (balance - held >= 0), CHECK (is_free OR balance >= lowest))"
        );
        let catalog = testing::catalog(&[&sql]);
        let table = catalog.table("t").unwrap();
        let limits = |set: &[(usize, &str)], is_free, lowest| {
            let set = set.iter().map(|(column, sql)| {
                // A condition is the only thing that can be read without a statement.
                let Expr::Compare(_, value, _) = condition(table, &format!("{sql} = 0::bigint"))
                else {
                    panic!("{sql}");
                };
                (*column, *value)
            });
            let step = Step::of(table.clone(), None, Some(set.collect()));
            let row = [
                Value::Int(1),
                Value::Int(100),
                Value::Int(30),
                lowest,
                Value::Bool(is_free),
            ];
            let found = additions([Some(&step)].into_iter(), &row)?;
            let number = |value: &Value| match value {
                Value::Int(i64::MIN..=-1_000) => "-".into(),
                Value::Int(1_000..) => "+".into(),
                value => value.to_string(),
            };
            let found = found.iter().map(|a| {
                let (low, high) = (number(&a.at_least), number(&a.at_most));
                format!("{}{:+} {low}..{high}", a.column, number_of(&a.amount))
            });
            Some(found.collect::<Vec<_>>().join(", "))
        };
        fn number_of(value: &Value) -> i64 {
            match value {
                Value::Int(n) => *n,
                other => panic!("{other:?}"),
            }
        }
        let ten = || Value::Int(10);
        let pay = [(1, "balance - 5")];
        let reserve = [(2, "held + 5")];
        let found = |set: &[(usize, &str)], is_free, lowest| {
            limits(set, is_free, lowest).unwrap_or_else(|| "none".into())
        };
        assert_eq!(found(&pay, true, ten()), "1-5 35..+, 2+0 30..30");
        assert_eq!(
            found(&pay, false, ten()),
            "1-5 35..+, 2+0 30..30, 3+0 10..10"
        );
        // Null means that there is no such limit.
        assert_eq!(found(&pay, false, Value::Null), "1-5 35..+, 2+0 30..30");
        // The second check has nothing to do with this.
        assert_eq!(found(&reserve, false, ten()), "2+5 -..95, 1+0 100..100");
        // Using what is reserved changes both.
        let both = [(1, "balance - 5"), (2, "held - 5")];
        assert_eq!(found(&both, false, ten()), "none");
    }

    /// Nobody knows whether it was right before.
    #[test]
    fn a_check_that_is_not_valid_is_always_computed() {
        let sql = "CREATE TABLE t (id int PRIMARY KEY, n bigint, state text)";
        let mut table = testing::catalog(&[sql]).table("t").unwrap().clone();
        for is_valid in [true, false] {
            let sql = "state <> 'bad'";
            let check = Check::new("c".into(), sql.into(), condition(&table, sql));
            Arc::make_mut(&mut table).checks = vec![Check { is_valid, ..check }];
            let sum = Expr::Arith(
                ArithOp::Add,
                Expr::Column(1).into(),
                Expr::Const(Value::Int(1)).into(),
                Type::Int8,
            );
            let step = Step::of(table.clone(), None, Some(vec![(1, sum)]));
            for (state, is_met) in [("good", true), ("bad", false)] {
                let row = [Value::Int(1), Value::Int(5), Value::Text(state.into())];
                let added = additions([Some(&step)].into_iter(), &row);
                assert_eq!(added.is_some(), is_valid || is_met, "{is_valid} {state}");
            }
        }
    }

    /// A null decides about an `OR` only if nothing goes wrong on its other side.
    #[test]
    fn a_check_that_can_fail_is_always_computed() {
        let is_addition = |check: &str, is_free: Value| {
            let columns = "id int PRIMARY KEY, n bigint, is_free bool";
            let catalog =
                testing::catalog(&[&format!("CREATE TABLE t ({columns}, CHECK ({check}))")]);
            let table = catalog.table("t").unwrap();
            let one = Expr::Const(Value::Int(1)).into();
            let sum = Expr::Arith(ArithOp::Add, Expr::Column(1).into(), one, Type::Int8);
            let step = Step::of(table.clone(), None, Some(vec![(1, sum)]));
            let row = [Value::Int(1), Value::Int(i64::MAX - 1), is_free];
            additions([Some(&step)].into_iter(), &row).is_some()
        };
        // The new number is the largest that there is.
        assert!(is_addition("is_free OR n > 0", Value::Null));
        assert!(is_addition("n > 0 OR is_free", Value::Bool(true)));
        assert!(!is_addition("is_free OR n % 2 > 0", Value::Null));
        assert!(!is_addition("n + 1 > 0 OR is_free", Value::Bool(true)));
        // This stops before the other side.
        assert!(is_addition("is_free OR n + 1 > 0", Value::Bool(true)));
    }

    /// Different things that look like additions, but depend on the order.
    #[test]
    fn some_steps_need_a_row_for_themselves() {
        let table = table();
        let row = Rng(1).row();
        let column = |i| Box::new(Expr::Column(i));
        let number = |n| Box::new(Expr::Const(numeric(n)));
        let add = |i, n| Expr::Arith(ArithOp::Add, column(i), number(n), Type::Numeric);
        let is_addition = |filter: Option<Expr>, set| {
            let step = Step::of(table.clone(), filter, set);
            additions([Some(&step)].into_iter(), &row).is_some()
        };
        let good = || Some(vec![(4, add(4, "1"))]);
        assert!(is_addition(None, good()));
        assert!(!is_addition(None, None));
        // Another column, more places than the column has, and a number that is set.
        assert!(!is_addition(None, Some(vec![(4, add(3, "1"))])));
        assert!(!is_addition(None, Some(vec![(3, add(3, "0.005"))])));
        assert!(!is_addition(None, Some(vec![(4, *number("5"))])));
        let compare = |op, a, b| Some(Expr::Compare(op, a, b));
        assert!(is_addition(
            compare(CompareOp::Greater, column(3), number("-100")),
            good()
        ));
        // There is no next number after the limit.
        assert!(!is_addition(
            compare(CompareOp::Greater, column(4), number("0")),
            good()
        ));
        assert!(!is_addition(
            compare(CompareOp::NotEqual, column(4), number("7")),
            good()
        ));
        // The other column could get more decimal places, or is changed too.
        assert!(is_addition(
            compare(CompareOp::LessOrEqual, column(3), column(4)),
            good()
        ));
        assert!(!is_addition(
            compare(CompareOp::LessOrEqual, column(3), column(4)),
            Some(vec![(3, add(3, "1"))])
        ));
        assert!(!is_addition(
            compare(CompareOp::LessOrEqual, column(3), column(4)),
            Some(vec![(3, add(3, "1")), (4, add(4, "1"))])
        ));
        // A result that is much longer than the numbers in the columns.
        let third = |n| Expr::Arith(ArithOp::Divide, number(n), column(3), Type::Numeric);
        assert!(is_addition(
            compare(CompareOp::GreaterOrEqual, column(4), third("1").into()),
            good()
        ));
        assert!(!is_addition(
            compare(CompareOp::GreaterOrEqual, column(4), third("1e-150").into()),
            good()
        ));
        // The time of the row.
        assert!(!is_addition(
            compare(
                CompareOp::Greater,
                column(6),
                Box::new(Expr::Const(Value::Int(0)))
            ),
            good()
        ));
        assert!(!is_addition(Some(Expr::IsNull(column(6))), good()));
    }
}
