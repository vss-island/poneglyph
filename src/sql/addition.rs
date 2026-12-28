//! Updates that only add to numbers, such as `balance = balance - 5` with `WHERE balance >= 5`.
//!
//! The order of several such changes doesn't matter to what comes out. So a shard can hold them for many
//! undecided transactions at the same time, as long as each of them would be right whichever of the
//! others are made. [`crate::adders`] looks after that. This finds out which updates are of this
//! kind, and what each of them needs.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive, Zero};
use serde::{Deserialize, Serialize};

use super::catalog::{Limit, Table, encode_row};
use super::change::{MAX_WORK, Step};
use super::expr::{ArithOp, CompareOp, Expr, add};
use super::value::{Type, Value};

/// What a transaction adds to one column of a row. The limits are about the value before that.
///
/// If the amount is 0, the transaction only depends on the column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
        let mut work = 0;
        let mut sums = Sums::default();
        for step in steps {
            let step = step?;
            work += step.work_before(row);
            if work > 2 * MAX_WORK || step.table.columns.len() != row.len() {
                return None;
            }
            sums.add_step(step, row)?;
        }
        // A null stays null, whatever is added.
        let is_null = |sum: &Sum| row[sum.column].is_null();
        if sums.0.iter().any(is_null) {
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
        if !column.ty.is_number() || table.key.contains(&index) {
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

#[derive(Default)]
struct Sums(Vec<Sum>);

/// An expression that is a column plus a number.
struct Linear {
    column: usize,
    offset: BigDecimal,
}

impl Sums {
    /// `None` if the column has no numbers that can be added to.
    fn of(&mut self, table: &Table, column: usize) -> Option<&mut Sum> {
        let index = match self.0.iter().position(|sum| sum.column == column) {
            Some(index) => index,
            None => {
                let numbers = Numbers::of(table, column)?;
                let (low, high) = numbers.range();
                self.0.push(Sum {
                    column,
                    numbers,
                    amount: BigDecimal::zero(),
                    low,
                    high,
                });
                self.0.len() - 1
            }
        };
        self.0.get_mut(index)
    }

    fn add_step(&mut self, step: &Step, row: &[Value]) -> Option<()> {
        let table = &step.table;
        if let Some(filter) = &step.filter {
            self.demand(table, filter, row)?;
        }
        // All of them read the columns as they were before the step.
        let mut amounts = Vec::new();
        for (target, value) in step.set.as_ref()? {
            let Linear { column, offset } = self.linear(table, value, row)?;
            if column != *target {
                return None;
            }
            amounts.push((column, offset));
        }
        for (column, amount) in amounts {
            let sum = self.of(table, column)?;
            let amount = match sum.numbers.scale {
                Some(scale) => {
                    let rounded = amount.with_scale_round(scale, RoundingMode::HalfUp);
                    // Whether the result is rounded up or down can depend on the order.
                    if rounded != amount {
                        return None;
                    }
                    rounded
                }
                None if amount.fractional_digit_count() > MAX_DIGITS => return None,
                None => amount,
            };
            sum.amount = add(sum.amount.clone(), amount);
            let (low, high) = sum.numbers.range();
            sum.limit(Some(low), Some(high));
        }
        Some(())
    }

    /// Notes what has to be true for a condition.
    fn demand(&mut self, table: &Table, condition: &Expr, row: &[Value]) -> Option<()> {
        match condition {
            Expr::And(a, b) => {
                self.demand(table, a, row)?;
                self.demand(table, b, row)
            }
            _ if stays(table, condition) => {
                let holds = condition.holds(&|index| row[index].clone());
                holds.ok()?.then_some(())
            }
            Expr::Compare(op, a, b) => match constant(table, b, row) {
                Some(limit) => self.compare(table, a, *op, limit, row),
                None => self.compare(table, b, op.swapped(), constant(table, a, row)?, row),
            },
            Expr::Between(e, low, high) => {
                self.compare(
                    table,
                    e,
                    CompareOp::GreaterOrEqual,
                    constant(table, low, row)?,
                    row,
                )?;
                self.compare(
                    table,
                    e,
                    CompareOp::LessOrEqual,
                    constant(table, high, row)?,
                    row,
                )
            }
            _ => None,
        }
    }

    fn compare(
        &mut self,
        table: &Table,
        value: &Expr,
        op: CompareOp,
        limit: BigDecimal,
        row: &[Value],
    ) -> Option<()> {
        let Linear { column, offset } = self.linear(table, value, row)?;
        let limit = limit - offset;
        let sum = self.of(table, column)?;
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

    /// Reads an expression as a column plus a number. It must also be possible to compute it, so this can
    /// add limits.
    fn linear(&mut self, table: &Table, e: &Expr, row: &[Value]) -> Option<Linear> {
        let (linear, ty) = match e {
            Expr::Column(column) => {
                self.of(table, *column)?;
                let offset = BigDecimal::zero();
                let linear = Linear {
                    column: *column,
                    offset,
                };
                return Some(linear);
            }
            Expr::Cast(e, from, to) if from.is_integer() && to.is_number() => {
                (self.linear(table, e, row)?, *to)
            }
            Expr::Arith(op @ (ArithOp::Add | ArithOp::Subtract), a, b, ty) => {
                let (mut linear, amount) = match (constant(table, a, row), constant(table, b, row))
                {
                    (_, Some(b)) if *op == ArithOp::Subtract => (self.linear(table, a, row)?, -b),
                    (_, Some(b)) => (self.linear(table, a, row)?, b),
                    (Some(a), _) if *op == ArithOp::Add => (self.linear(table, b, row)?, a),
                    _ => return None,
                };
                linear.offset = add(linear.offset, amount);
                (linear, *ty)
            }
            _ => return None,
        };
        if let Some((low, high)) = ty.integer_range() {
            let [low, high] = [low, high].map(|n| BigDecimal::from(n) - &linear.offset);
            self.of(table, linear.column)?.limit(Some(low), Some(high));
        }
        Some(linear)
    }

    fn finish(self) -> Option<Vec<Addition>> {
        let additions = self.0.into_iter().map(|sum| {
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

/// The number that an expression has for this row, however much is added to it.
fn constant(table: &Table, e: &Expr, row: &[Value]) -> Option<BigDecimal> {
    let n = match e {
        Expr::Const(value) => number(value)?,
        Expr::Column(_) => return None,
        _ if stays(table, e) => number(&e.eval(&|index| row[index].clone()).ok()?)?,
        _ => return None,
    };
    // Every number that is much longer than others makes the sums slow.
    let is_short = n.digits() <= 2 * MAX_DIGITS as u64
        && (-MAX_DIGITS..=MAX_DIGITS).contains(&n.fractional_digit_count());
    is_short.then_some(n)
}

/// Whether an expression has the same result however much is added to the row's numbers.
fn stays(table: &Table, e: &Expr) -> bool {
    let is_null = |e: &Expr| matches!(e, Expr::IsNull(e) if matches!(**e, Expr::Column(_)));
    let is_about_null = match e {
        Expr::Not(e) => is_null(e),
        e => is_null(e),
    };
    // The column after the last one is the time of the row, which does change.
    e.has_only(&|index| {
        index < table.columns.len() && (is_about_null || Numbers::of(table, index).is_none())
    })
}

#[cfg(test)]
mod tests {
    use super::super::change::work_out;
    use super::*;
    use crate::adders::fits;
    use crate::numbers::{TableNumber, Time};
    use crate::sim::Rng;
    use crate::sql::catalog::{Column, TableId};

    fn numeric(text: &str) -> Value {
        Value::parse(text, Type::Numeric).unwrap()
    }

    fn table() -> Arc<Table> {
        let column = |name, ty, limit| Column {
            limit,
            not_null: false,
            ..Column::new(name, ty)
        };
        Arc::new(Table {
            id: TableId::User(TableNumber::new(1)),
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
                let condition = self.condition();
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
        let table = table();
        let mut rng = Rng(1);
        let (mut added, mut refused, mut others) = (0, 0, 0);
        for n in 0..100_000 {
            let steps: Vec<_> = (0..1 + rng.below(3)).map(|_| rng.step(&table)).collect();
            let row = rng.row();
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
        assert!(!is_addition(
            compare(CompareOp::Less, column(3), column(4)),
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
