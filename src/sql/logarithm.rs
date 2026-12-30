//! Logarithms and powers of exact numbers, with as many digits as Postgres gives them.
//!
//! Everything is computed with whole numbers that stand for a multiple of a power of ten. Their digits are chosen so that
//! what they leave out can't change the result, except if that is almost exactly between two numbers.

use std::f64::consts::LOG10_E;

use bigdecimal::num_bigint::BigInt;
use bigdecimal::{BigDecimal, RoundingMode, Signed, ToPrimitive, Zero};

use super::error::{SqlError, code};
use super::expr::multiply;
use super::functions::magnitude;
use super::value::{Type, out_of_range};

/// The digits of a result that matter, at least.
const DIGITS: i64 = 16;
const MOST_PLACES: i64 = 1_000;
/// The largest exponent that Postgres tries.
const MOST: f64 = 6_000.0;
/// How many digits more than needed there are on the way.
const EXTRA: i64 = 15;

/// `2201E` in Postgres.
pub(super) const BAD_LOGARITHM: &str = "2201E";

fn ten_to(places: i64) -> BigInt {
    BigInt::from(10).pow(places as u32)
}

/// A number times 10 to the power of `places`.
fn fixed(n: &BigDecimal, places: i64) -> BigInt {
    let (digits, _) = n
        .with_scale_round(places, RoundingMode::Down)
        .into_bigint_and_exponent();
    digits
}

/// Whether it is from 0.9 to 1.1.
fn is_near_one(n: &BigDecimal) -> bool {
    (BigDecimal::new(9.into(), 1)..=BigDecimal::new(11.into(), 1)).contains(n)
}

/// The logarithm of a number that isn't negative or 0, times 10 to the power of `places`.
fn fixed_ln(n: &BigDecimal, places: i64) -> BigInt {
    // ln(5.5e7) is ln(5.5) + 7 * ln(10).
    let tens = if is_near_one(n) { 0 } else { magnitude(n) };
    let (digits, scale) = n.as_bigint_and_exponent();
    let ln = ln_of_fixed(
        fixed(&BigDecimal::new(digits, scale + tens), places),
        places,
    );
    match tens {
        0 => ln,
        tens => ln + ln_of_ten(places) * tens,
    }
}

fn ln_of_ten(places: i64) -> BigInt {
    ln_of_fixed(ten_to(places + 1), places)
}

/// The same for a number from 0.9 to 10 that is already multiplied.
fn ln_of_fixed(mut rest: BigInt, places: i64) -> BigInt {
    let one = ten_to(places);
    let limit = &one * 11u8 / 10u8;
    let mut roots = 0;
    while rest > limit {
        rest = (rest * &one).sqrt();
        roots += 1;
    }
    // ln((1 + z) / (1 - z)) = 2 * (z + z³/3 + z⁵/5 + …)
    let z = (&rest - &one) * &one / (&rest + &one);
    let square = &z * &z / &one;
    let (mut sum, mut power) = (z.clone(), z);
    for n in (3u32..).step_by(2) {
        power = power * &square / &one;
        let part = &power / n;
        if part.is_zero() {
            break;
        }
        sum += part;
    }
    sum << (roots + 1)
}

/// e to the power of a number, with so many decimal places.
fn exp_with(n: &BigDecimal, places: i64) -> Result<BigDecimal, SqlError> {
    let about = n.to_f64().unwrap_or(f64::INFINITY);
    if about >= MOST {
        return Err(out_of_range(Type::Numeric));
    }
    if about <= -MOST {
        return Ok(BigDecimal::zero().with_scale(places));
    }
    // e^n = 10^tens * e^rest
    let tens = (about * LOG10_E).floor() as i64;
    let kept = (tens + places).max(0) + EXTRA;
    let one = ten_to(kept);
    let mut rest = fixed(n, kept);
    if tens != 0 {
        rest -= ln_of_ten(kept) * tens;
    }
    // e^rest = (e^(rest / 256))^256
    rest >>= 8;
    let (mut sum, mut part) = (&one + &rest, rest.clone());
    for n in 2u32.. {
        part = part * &rest / &one / n;
        if part.is_zero() {
            break;
        }
        sum += &part;
    }
    for _ in 0..8 {
        sum = &sum * &sum / &one;
    }
    Ok(BigDecimal::new(sum, kept - tens).with_scale_round(places, RoundingMode::HalfUp))
}

/// The exponent of the first digit of a logarithm. Postgres guesses it from the first digits of the number, which matters
/// for the length of the result.
fn magnitude_of_ln(n: &BigDecimal) -> i64 {
    if is_near_one(n) {
        // ln(1 + x) is about x.
        let more = n - BigDecimal::from(1);
        return if more.is_zero() { 0 } else { magnitude(&more) };
    }
    // Postgres has numbers in base 10,000, of which it takes two digits.
    let place = magnitude(n).div_euclid(4) * 4;
    let digits = |place: i64| {
        let (digits, _) = n
            .with_scale_round(-place, RoundingMode::Down)
            .into_bigint_and_exponent();
        digits
    };
    let (mut first, mut at) = (digits(place), place);
    let more = digits(place - 4);
    if n.normalized().fractional_digit_count() > -place {
        (first, at) = (more, place - 4);
    }
    let about = first.to_f64().unwrap_or(1.0).ln() + at as f64 * std::f64::consts::LN_10;
    about.abs().log10() as i64
}

fn check(n: &BigDecimal) -> Result<(), SqlError> {
    let what = match n {
        n if n.is_zero() => "zero",
        n if n.is_negative() => "a negative number",
        _ => return Ok(()),
    };
    let message = format!("cannot take logarithm of {what}");
    Err(SqlError::new(BAD_LOGARITHM, message))
}

pub(super) fn exp(n: &BigDecimal) -> Result<BigDecimal, SqlError> {
    let about = n.to_f64().unwrap_or(f64::INFINITY) * LOG10_E;
    let places = DIGITS - about.clamp(-2_000.0, 2_000.0) as i64;
    let places = places.max(n.fractional_digit_count());
    exp_with(n, places.clamp(0, MOST_PLACES))
}

pub(super) fn ln(n: &BigDecimal) -> Result<BigDecimal, SqlError> {
    check(n)?;
    let places = (DIGITS - magnitude_of_ln(n)).max(n.fractional_digit_count());
    let places = places.clamp(0, MOST_PLACES);
    let kept = places + EXTRA;
    let ln = BigDecimal::new(fixed_ln(n, kept), kept);
    Ok(ln.with_scale_round(places, RoundingMode::HalfUp))
}

/// The logarithm of a number to a base.
pub(super) fn log(base: &BigDecimal, n: &BigDecimal) -> Result<BigDecimal, SqlError> {
    check(base)?;
    check(n)?;
    let (of_base, of_n) = (magnitude_of_ln(base), magnitude_of_ln(n));
    let places = (DIGITS - (of_n - of_base))
        .max(base.fractional_digit_count())
        .max(n.fractional_digit_count())
        .clamp(0, MOST_PLACES);
    // Both need as many digits that matter as the result.
    let digits = places + of_n - of_base + EXTRA;
    let kept = (digits - of_base.min(of_n)).max(places) + EXTRA;
    let (base, n) = (fixed_ln(base, kept), fixed_ln(n, kept));
    if base.is_zero() {
        return Err(SqlError::new(code::DIVISION_BY_ZERO, "division by zero"));
    }
    let result = BigDecimal::new(n * ten_to(places + 5) / base, places + 5);
    Ok(result.with_scale_round(places, RoundingMode::HalfUp))
}

/// A positive number to the power of any other.
pub(super) fn power(base: &BigDecimal, exponent: &BigDecimal) -> Result<BigDecimal, SqlError> {
    let of_ln = magnitude_of_ln(base);
    let ln_with = |places: i64| BigDecimal::new(fixed_ln(base, places), places);
    let rough = multiply(ln_with((8 - of_ln).max(0) + EXTRA), exponent.clone());
    let about = rough.to_f64().unwrap_or(f64::INFINITY);
    if about.abs() > MOST * 1.005 {
        return match about > 0.0 {
            true => Err(out_of_range(Type::Numeric)),
            false => Ok(BigDecimal::zero().with_scale(MOST_PLACES)),
        };
    }
    let about = (about * LOG10_E) as i64;
    let places = (DIGITS - about)
        .max(base.fractional_digit_count())
        .max(exponent.fractional_digit_count())
        .clamp(0, MOST_PLACES);
    // The logarithm needs more digits because it is multiplied.
    let kept = (places + about).max(0) + magnitude(exponent).max(0) + EXTRA;
    exp_with(&(ln_with(kept) * exponent), places)
}
