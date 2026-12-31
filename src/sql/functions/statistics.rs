//! Functions such as `stddev` and `corr`, worked out from sums that the shards have made, and those that need all values in
//! their order, such as `percentile_cont`.
//!
//! The sums are exact, also of floating point numbers. So the result doesn't depend on which shard has which row.

use bigdecimal::num_bigint::BigInt;
use bigdecimal::{BigDecimal, One, Signed, ToPrimitive, Zero};
use serde::{Deserialize, Serialize};

use super::{divide_to, root_with_scale};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::{ArithOp, divide, multiply};
use crate::sql::float::Double;
use crate::sql::value::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Statistic {
    /// Of one number. `is_sample` divides by one less than the count.
    Variance {
        is_sample: bool,
        is_root: bool,
    },
    // Of pairs, with the dependent number first.
    Correlation,
    Covariance {
        is_sample: bool,
    },
    Slope,
    Intercept,
    Fit,
    AverageX,
    AverageY,
    SquaresX,
    SquaresY,
    Products,
    /// `regr_count`, which is a count and nothing else.
    Pairs,
}

/// The sums of the products of the differences from the average, times the count: `n * sum(a * b) - sum(a) * sum(b)`.
fn spread(count: &BigDecimal, products: &BigDecimal, a: &BigDecimal, b: &BigDecimal) -> BigDecimal {
    count * products - a * b
}

fn to_float(n: &BigDecimal) -> f64 {
    n.to_string().parse().unwrap_or(f64::NAN)
}

/// Divides exact numbers. The result has more digits than a floating point number.
fn quotient(a: &BigDecimal, b: &BigDecimal) -> f64 {
    to_float(&divide_to(a, b, 40))
}

fn float(n: f64) -> Value {
    Value::Double(Double(n))
}

/// The same for the result from finite numbers. If it is infinite, it was too large.
fn finite(n: f64) -> Result<Value, SqlError> {
    Double::checked(n, false, true).map(Value::Double)
}

/// A floating point number with all of its digits, or 0 if it has none.
pub(super) fn exact(n: f64) -> BigDecimal {
    if !n.is_finite() || n == 0.0 {
        return BigDecimal::zero();
    }
    let bits = n.abs().to_bits();
    let (exponent, digits) = ((bits >> 52) as i64, bits & ((1 << 52) - 1));
    let (exponent, digits) = match exponent {
        0 => (-1074, digits),
        _ => (exponent - 1075, digits | 1 << 52),
    };
    let zeros = i64::from(digits.trailing_zeros());
    let (exponent, digits) = (exponent + zeros, BigInt::from(digits >> zeros));
    let digits = if n < 0.0 { -digits } else { digits };
    match exponent {
        0.. => BigDecimal::from(digits << exponent),
        // Halves are fives in the next decimal place.
        _ => BigDecimal::new(digits * BigInt::from(5).pow(-exponent as u32), -exponent),
    }
}

impl Statistic {
    /// By the name of the function, which is also returned.
    pub fn named(name: &str) -> Option<(&'static str, Self)> {
        const fn variance(is_sample: bool, is_root: bool) -> Statistic {
            Statistic::Variance { is_sample, is_root }
        }
        const NAMES: &[(&str, Statistic)] = &[
            ("variance", variance(true, false)),
            ("var_samp", variance(true, false)),
            ("var_pop", variance(false, false)),
            ("stddev", variance(true, true)),
            ("stddev_samp", variance(true, true)),
            ("stddev_pop", variance(false, true)),
            ("corr", Statistic::Correlation),
            ("covar_pop", Statistic::Covariance { is_sample: false }),
            ("covar_samp", Statistic::Covariance { is_sample: true }),
            ("regr_slope", Statistic::Slope),
            ("regr_intercept", Statistic::Intercept),
            ("regr_r2", Statistic::Fit),
            ("regr_avgx", Statistic::AverageX),
            ("regr_avgy", Statistic::AverageY),
            ("regr_sxx", Statistic::SquaresX),
            ("regr_syy", Statistic::SquaresY),
            ("regr_sxy", Statistic::Products),
            ("regr_count", Statistic::Pairs),
        ];
        NAMES.iter().find(|(known, _)| *known == name).copied()
    }

    pub fn is_of_pairs(self) -> bool {
        !matches!(self, Self::Variance { .. })
    }

    /// Works out the result from the count, the sums and the sums of the products. For one floating point number, there is
    /// one more that says whether any was infinite or not a number. For pairs, there are the sums of just those.
    pub(super) fn of_sums(self, sums: &[Value]) -> Result<Value, SqlError> {
        let (sums, is_float) = match sums {
            [sums @ .., Value::Bool(true)] if !sums.is_empty() => {
                return Ok(match self {
                    Self::Variance {
                        is_sample: true, ..
                    } if matches!(sums, [Value::Int(1), ..]) => Value::Null,
                    _ => float(f64::NAN),
                });
            }
            [sums @ .., Value::Bool(false)] => (sums, true),
            sums => (sums, false),
        };
        match sums {
            [
                Value::Int(count),
                Value::Numeric(sum),
                Value::Numeric(squares),
            ] => self.of_one(*count, sum, squares, is_float),
            [
                Value::Int(count),
                Value::Numeric(y),
                Value::Numeric(x),
                Value::Numeric(yy),
                Value::Numeric(xx),
                Value::Numeric(xy),
                Value::Double(min_y),
                Value::Double(max_y),
                Value::Double(min_x),
                Value::Double(max_x),
            ] => {
                // Each is 0 without a special one, and both kinds of infinity together are not a number.
                let special = [min_y.0 + max_y.0, min_x.0 + max_x.0];
                self.of_pairs(*count, [y, x], [yy, xx, xy], special)
            }
            _ => unreachable!("{self:?} of {sums:?}"),
        }
    }

    /// The same for a list of the values. Nulls don't count.
    pub(super) fn of_list(self, list: &[Value]) -> Result<Value, SqlError> {
        let mut count = 0;
        let (mut sum, mut squares) = (BigDecimal::zero(), BigDecimal::zero());
        let (mut is_float, mut is_special) = (false, false);
        for value in list {
            let n = match value {
                Value::Null => continue,
                Value::Int(n) => (*n).into(),
                Value::Numeric(n) => n.clone(),
                Value::Double(n) => {
                    is_float = true;
                    is_special |= !n.0.is_finite();
                    exact(n.0)
                }
                other => unreachable!("{self:?} of {other:?}"),
            };
            count += 1;
            squares = crate::sql::expr::add(squares, multiply(n.clone(), n.clone()));
            sum = crate::sql::expr::add(sum, n);
        }
        if count == 0 {
            return Ok(Value::Null);
        }
        let mut sums = vec![
            Value::Int(count),
            Value::Numeric(sum),
            Value::Numeric(squares),
        ];
        if is_float {
            sums.push(Value::Bool(is_special));
        }
        self.of_sums(&sums)
    }

    fn of_one(
        self,
        count: i64,
        sum: &BigDecimal,
        squares: &BigDecimal,
        is_float: bool,
    ) -> Result<Value, SqlError> {
        let Self::Variance { is_sample, is_root } = self else {
            unreachable!("{self:?} is of pairs");
        };
        if is_sample && count < 2 {
            return Ok(Value::Null);
        }
        let n = BigDecimal::from(count);
        let above = spread(&n, squares, sum, sum);
        let below = &n * BigDecimal::from(count - i64::from(is_sample));
        if is_float {
            let variance = quotient(&above, &below);
            return finite(if is_root { variance.sqrt() } else { variance });
        }
        if !above.is_positive() {
            return Ok(Value::Numeric(BigDecimal::zero()));
        }
        // As many decimal places as Postgres shows.
        let above = above.with_scale(2 * sum.fractional_digit_count());
        let variance = divide(&above, &below);
        Ok(Value::Numeric(match is_root {
            true => root_with_scale(&variance, variance.fractional_digit_count()),
            false => variance,
        }))
    }

    fn of_pairs(
        self,
        count: i64,
        [y, x]: [&BigDecimal; 2],
        [yy, xx, xy]: [&BigDecimal; 3],
        [special_y, special_x]: [f64; 2],
    ) -> Result<Value, SqlError> {
        let n = BigDecimal::from(count);
        let of_x = spread(&n, xx, x, x);
        let of_y = spread(&n, yy, y, y);
        let of_both = spread(&n, xy, x, y);
        let (has_y, has_x) = (special_y != 0.0, special_x != 0.0);
        // Whether all are the same.
        let (is_flat_y, is_flat_x) = (!has_y && of_y.is_zero(), !has_x && of_x.is_zero());
        // How much of the spread of one number the other one explains.
        let fit = || quotient(&(&of_both * &of_both), &(&of_x * &of_y));
        finite(match self {
            Self::Covariance { is_sample: true } if count < 2 => return Ok(Value::Null),
            Self::AverageX if has_x => return Ok(float(special_x)),
            Self::AverageY if has_y => return Ok(float(special_y)),
            Self::AverageX => quotient(x, &n),
            Self::AverageY => quotient(y, &n),
            Self::SquaresX if !has_x => quotient(&of_x, &n),
            Self::SquaresY if !has_y => quotient(&of_y, &n),
            Self::Correlation if is_flat_x || is_flat_y => return Ok(Value::Null),
            Self::Slope | Self::Intercept | Self::Fit if is_flat_x => return Ok(Value::Null),
            Self::Fit if is_flat_y => 1.0,
            _ if has_x || has_y => f64::NAN,
            Self::Covariance { is_sample } => quotient(
                &of_both,
                &(&n * BigDecimal::from(count - i64::from(is_sample))),
            ),
            Self::Correlation if of_both.is_negative() => -fit().sqrt(),
            Self::Correlation => fit().sqrt(),
            Self::Slope => quotient(&of_both, &of_x),
            Self::Intercept => quotient(&(y * &of_x - x * &of_both), &(&n * &of_x)),
            Self::Fit => fit(),
            Self::Products => quotient(&of_both, &n),
            Self::Variance { .. } | Self::Pairs | Self::SquaresX | Self::SquaresY => {
                unreachable!("{self:?} is not of pairs")
            }
        })
    }
}

/// Puts the bits of all numbers together. Nulls don't count.
pub(super) fn of_bits(op: ArithOp, list: &[Value]) -> Value {
    let numbers = list.iter().filter_map(|value| match value {
        Value::Int(n) => Some(*n),
        _ => None,
    });
    let all = numbers.reduce(|a, b| match op {
        ArithOp::BitAnd => a & b,
        ArithOp::BitOr => a | b,
        _ => a ^ b,
    });
    all.map_or(Value::Null, Value::Int)
}

/// What the functions with `WITHIN GROUP` take from the sorted values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Ordered {
    /// `percentile_cont`: between two values, as near to each as the wanted place.
    Between,
    /// `percentile_disc`: the first value with at least this share of all at or before it.
    First,
    /// `mode`: the most frequent value, and the first of these.
    Mode,
}

pub(crate) fn check_percentile(place: f64) -> Result<(), SqlError> {
    if (0.0..=1.0).contains(&place) {
        return Ok(());
    }
    let place = Double(place);
    let message = format!("percentile value {place} is not between 0 and 1");
    Err(SqlError::new(code::OUT_OF_RANGE, message))
}

impl Ordered {
    pub fn named(name: &str) -> Option<Self> {
        Some(match name {
            "percentile_cont" => Self::Between,
            "percentile_disc" => Self::First,
            "mode" => Self::Mode,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Between => "percentile_cont",
            Self::First => "percentile_disc",
            Self::Mode => "mode",
        }
    }

    pub(super) fn call(self, list: &[Value], places: Option<&Value>) -> Result<Value, SqlError> {
        if let Some(Value::Double(place)) = places {
            check_percentile(place.0)?;
        }
        // Nulls are at one of the ends.
        let list: Vec<_> = list.iter().filter(|value| !value.is_null()).collect();
        match places {
            _ if list.is_empty() => Ok(Value::Null),
            Some(Value::Array(places)) => {
                let places = places.iter().map(|place| match place {
                    Value::Double(place) => self.at(&list, place.0),
                    _ => Ok(Value::Null),
                });
                Value::array(places.collect::<Result<_, _>>()?)
            }
            Some(Value::Double(place)) => self.at(&list, place.0),
            _ => {
                let mut best: &[&Value] = &[];
                for same in list.chunk_by(|a, b| a == b) {
                    if same.len() > best.len() {
                        best = same;
                    }
                }
                Ok(best.first().map_or(Value::Null, |value| (*value).clone()))
            }
        }
    }

    fn at(self, list: &[&Value], place: f64) -> Result<Value, SqlError> {
        check_percentile(place)?;
        let count = list.len() as f64;
        if self == Self::First {
            let index = (place * count).ceil().max(1.0) as usize - 1;
            return Ok(list[index.min(list.len() - 1)].clone());
        }
        let place = place * (count - 1.0);
        let (before, after) = (list[place.floor() as usize], list[place.ceil() as usize]);
        let share = place - place.floor();
        match (before, after) {
            _ if share == 0.0 => Ok(before.clone()),
            (Value::Double(a), Value::Double(b)) => Ok(float(a.0 + share * (b.0 - a.0))),
            (Value::Interval(a), Value::Interval(b)) => {
                let between = b.minus(*a)?.times(share)?;
                between.plus(*a).map(Value::Interval)
            }
            other => unreachable!("no value is between {other:?}"),
        }
    }
}

/// `width_bucket`: which of `count` equal parts between two ends has a number. 0 and one more than the count are outside.
pub(super) fn bucket(
    n: &BigDecimal,
    [low, high]: [&BigDecimal; 2],
    count: i64,
) -> Result<Value, SqlError> {
    let refuse = |message: &str| Err(SqlError::new(BAD_BUCKETS, message));
    if count <= 0 {
        return refuse("count must be greater than zero");
    }
    if low == high {
        return refuse("lower bound cannot equal upper bound");
    }
    let (is_down, size) = (low > high, (high - low).abs());
    let from_low = if is_down { low - n } else { n - low };
    let bucket = if from_low.is_negative() {
        0
    } else if from_low >= size {
        count + 1
    } else {
        let part = divide_to(&(from_low * BigDecimal::from(count)), &size, 0);
        let part = part.with_scale_round(0, bigdecimal::RoundingMode::Floor);
        (part + BigDecimal::one())
            .to_i64()
            .unwrap_or(count)
            .min(count)
    };
    if bucket > i32::MAX.into() {
        return Err(crate::sql::value::out_of_range(
            crate::sql::value::Type::Int4,
        ));
    }
    Ok(Value::Int(bucket))
}

pub(super) const BAD_BUCKETS: &str = "2201G";
