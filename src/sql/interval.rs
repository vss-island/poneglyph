//! Lengths of time. Months, days and the time are kept apart, because a month has no fixed length, but two of them are
//! compared as if a month had 30 days and a day 24 hours.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use serde::{Deserialize, Serialize};
use sqlparser::ast::DateTimeField;

use super::error::{SqlError, code};
use super::functions::unit_named;
use super::value::{MICROS_PER_DAY, Value};

const SECOND: i64 = 1_000_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Interval {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

/// The parts that `INTERVAL '1:30' MINUTE TO SECOND` names.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Fields {
    first: Field,
    last: Field,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Field {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

impl Fields {
    pub fn new(first: &DateTimeField, last: Option<&DateTimeField>) -> Option<Self> {
        let known = |field: &DateTimeField| {
            Some(match field {
                DateTimeField::Year => Field::Year,
                DateTimeField::Month => Field::Month,
                DateTimeField::Day => Field::Day,
                DateTimeField::Hour => Field::Hour,
                DateTimeField::Minute => Field::Minute,
                DateTimeField::Second => Field::Second,
                _ => return None,
            })
        };
        let first = known(first)?;
        let last = last.map_or(Some(first), known)?;
        let is_whole =
            first == last || first < last && (first == Field::Year) == (last == Field::Month);
        (is_whole && first != Field::Month || first == last).then_some(Self { first, last })
    }

    /// Leaves out what is smaller than the last of the fields.
    fn cut(self, of: Interval) -> Interval {
        let Interval {
            months,
            days,
            micros,
        } = of;
        let down_to = |unit| micros / unit * unit;
        let (months, days, micros) = match self.last {
            Field::Year => (months / 12 * 12, 0, 0),
            Field::Month => (months, 0, 0),
            Field::Day => (months, days, 0),
            Field::Hour => (months, days, down_to(HOUR)),
            Field::Minute => (months, days, down_to(MINUTE)),
            Field::Second => (months, days, micros),
        };
        Interval {
            months,
            days,
            micros,
        }
    }

    /// The unit of a number that has none.
    fn unit(self) -> &'static str {
        match self.last {
            Field::Year => "year",
            Field::Month => "month",
            Field::Day => "day",
            Field::Hour => "hour",
            Field::Minute => "minute",
            Field::Second => "second",
        }
    }
}

/// Why a text is no interval.
enum Problem {
    Syntax,
    Range,
}

type Parsed<T> = Result<T, Problem>;

/// The sums while the parts of a text are read.
#[derive(Default)]
struct Sums {
    months: i64,
    days: i64,
    micros: i64,
}

impl Sums {
    /// Adds a number of some unit. `fraction` is what comes after the decimal point, with the same sign.
    fn add(&mut self, unit: &str, whole: i64, fraction: f64) -> Parsed<()> {
        let times = |n: i64| whole.checked_mul(n).ok_or(Problem::Range);
        let plus = |n: i64, more: i64| n.checked_add(more).ok_or(Problem::Range);
        let months_of = |years: i64| {
            let part = (fraction * years as f64 * 12.0).round_ties_even() as i64;
            plus(times(years * 12)?, part)
        };
        let (months, days, micros) = match unit {
            "millennium" => (months_of(1_000)?, 0, 0),
            "century" => (months_of(100)?, 0, 0),
            "decade" => (months_of(10)?, 0, 0),
            "year" => (months_of(1)?, 0, 0),
            "month" | "week" => {
                let is_month = unit == "month";
                let days = fraction * if is_month { 30.0 } else { 7.0 };
                let micros = near((days - days.trunc()) * MICROS_PER_DAY as f64);
                match is_month {
                    true => (whole, days as i64, micros),
                    false => (0, plus(times(7)?, days as i64)?, micros),
                }
            }
            "day" => (0, whole, near(fraction * MICROS_PER_DAY as f64)),
            _ => {
                let size = match unit {
                    "hour" => HOUR,
                    "minute" => MINUTE,
                    "second" => SECOND,
                    "milliseconds" => 1_000,
                    "microseconds" => 1,
                    _ => return Err(Problem::Syntax),
                };
                let micros = times(size)?.checked_add(near(fraction * size as f64));
                (0, 0, micros.ok_or(Problem::Range)?)
            }
        };
        for (sum, n) in [
            (&mut self.months, months),
            (&mut self.days, days),
            (&mut self.micros, micros),
        ] {
            *sum = sum.checked_add(n).ok_or(Problem::Range)?;
        }
        Ok(())
    }

    fn finish(self) -> Parsed<Interval> {
        let small = |n: i64| i32::try_from(n).map_err(|_| Problem::Range);
        Ok(Interval {
            months: small(self.months)?,
            days: small(self.days)?,
            micros: self.micros,
        })
    }
}

/// The nearest whole number. A half goes towards zero.
fn near(n: f64) -> i64 {
    let whole = n.trunc();
    let rest = n - whole;
    whole as i64 + i64::from(rest > 0.5) - i64::from(rest < -0.5)
}

/// The next piece of a text: digits with the signs in them, or letters.
fn pieces(text: &str) -> Parsed<Vec<String>> {
    let text = text.to_ascii_lowercase();
    let mut rest = text.as_str();
    let mut pieces = Vec::new();
    while let Some(first) = rest.chars().next() {
        let is_sign = matches!(first, '-' | '+');
        if !is_sign && !first.is_ascii_alphanumeric() && first != '.' {
            if !first.is_ascii_whitespace() && !first.is_ascii_punctuation() {
                return Err(Problem::Syntax);
            }
            rest = &rest[1..];
            continue;
        }
        let mut piece = String::new();
        if is_sign {
            piece.push(first);
            rest = rest[1..].trim_start();
            if !rest.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
                return Err(Problem::Syntax);
            }
        }
        let is_word = rest.starts_with(|c: char| c.is_ascii_alphabetic());
        let len = rest.find(|c: char| match is_word {
            true => !c.is_ascii_alphabetic(),
            false => !(c.is_ascii_digit() || matches!(c, '.' | ':' | '-')),
        });
        let (head, after) = rest.split_at(len.unwrap_or(rest.len()));
        piece += head;
        rest = after;
        pieces.push(piece);
    }
    Ok(pieces)
}

/// Splits a number such as `-1.5` at its decimal point.
fn number(text: &str) -> Parsed<(i64, f64)> {
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let are_digits = |text: &str| text.bytes().all(|b| b.is_ascii_digit());
    if !are_digits(whole) || !are_digits(fraction) || unsigned.is_empty() {
        return Err(Problem::Syntax);
    }
    let is_negative = text.starts_with('-');
    let sign = if is_negative { "-" } else { "" };
    let whole = match whole {
        "" => 0,
        _ => format!("{sign}{whole}")
            .parse()
            .map_err(|_| Problem::Range)?,
    };
    let fraction = match fraction {
        "" => 0.0,
        _ => format!("{sign}0.{fraction}")
            .parse()
            .map_err(|_| Problem::Syntax)?,
    };
    Ok((whole, fraction))
}

/// Reads `1:02:03.5`, or `1:02`, which are hours and minutes unless the fields say otherwise.
fn time(text: &str, fields: Option<Fields>) -> Parsed<i64> {
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    let mut parts: Vec<_> = unsigned.split(':').collect();
    let is_of_minutes = parts.len() == 2
        && (parts[1].contains('.')
            || fields.is_some_and(|f| f.first == Field::Minute && f.last == Field::Second));
    if is_of_minutes {
        parts.insert(0, "0");
    }
    let (hours, minutes, seconds) = match parts[..] {
        [hours, minutes] => (hours, minutes, "0"),
        [hours, minutes, seconds] => (hours, minutes, seconds),
        _ => return Err(Problem::Syntax),
    };
    let has_sign = unsigned.contains(['-', '+']);
    if has_sign || [hours, minutes].iter().any(|part| part.contains('.')) || seconds.is_empty() {
        return Err(Problem::Syntax);
    }
    let (hours, minutes, seconds) = (number(hours)?.0, number(minutes)?.0, number(seconds)?);
    if minutes > 59 || seconds.0 > 60 {
        return Err(Problem::Range);
    }
    let micros = (seconds.1 * 1e6).round_ties_even() as i64;
    let rest = minutes * MINUTE + seconds.0 * SECOND + micros;
    let micros = hours.checked_mul(HOUR).and_then(|n| n.checked_add(rest));
    let micros = micros.ok_or(Problem::Range)?;
    Ok(if text.starts_with('-') {
        -micros
    } else {
        micros
    })
}

fn parse_words(text: &str, fields: Option<Fields>) -> Parsed<Interval> {
    let mut pieces = pieces(text)?;
    let is_ago = pieces.last().is_some_and(|piece| piece == "ago");
    if is_ago {
        pieces.pop();
    }
    let mut sums = Sums::default();
    let mut unit: Option<String> = None;
    // A unit can't be there twice, and a time has these three.
    let mut seen: Vec<String> = Vec::new();
    let mut has_number = false;
    // A unit comes after its number, so this goes backwards.
    for piece in pieces.iter().rev() {
        if piece.starts_with(|c: char| c.is_ascii_alphabetic()) {
            let is_unused = unit.replace(unit_named(piece)).is_some() && !has_number;
            if is_unused {
                return Err(Problem::Syntax);
            }
            has_number = false;
            continue;
        }
        has_number = true;
        let mut units = Vec::new();
        if piece.contains(':') {
            let micros = time(piece, fields)?;
            sums.micros = sums.micros.checked_add(micros).ok_or(Problem::Range)?;
            units.extend(["hour", "minute", "second"].map(String::from));
            unit = Some("day".into());
        } else if let Some((years, months)) = piece[1..].split_once('-') {
            // Years and months, such as 1-2.
            let years = number(&format!("{}{years}", &piece[..1]))?;
            let months = number(months)?;
            if !(0..=11).contains(&months.0) {
                return Err(Problem::Range);
            }
            if years.1 != 0.0 || months.1 != 0.0 {
                return Err(Problem::Syntax);
            }
            let sign = if piece.starts_with('-') { -1 } else { 1 };
            sums.add("year", years.0, 0.0)?;
            sums.add("month", months.0 * sign, 0.0)?;
            units.push("month".into());
            unit = Some("month".into());
        } else {
            let (whole, fraction) = number(piece)?;
            let own = unit.take();
            let own = own.unwrap_or_else(|| fields.map_or("second", Fields::unit).into());
            sums.add(&own, whole, fraction)?;
            if own == "second" && fraction != 0.0 {
                units.extend(["milliseconds", "microseconds"].map(String::from));
            }
            unit = Some(if own == "hour" {
                "day".into()
            } else {
                own.clone()
            });
            units.push(own);
        }
        if units.iter().any(|unit| seen.contains(unit)) {
            return Err(Problem::Syntax);
        }
        seen.extend(units);
    }
    if seen.is_empty() || !has_number {
        return Err(Problem::Syntax);
    }
    let read = sums.finish()?;
    match is_ago {
        true => read.negated().ok_or(Problem::Range),
        false => Ok(read),
    }
}

/// Reads the form of ISO 8601, such as `P1Y2M3DT4H5M6S` or `P0001-02-03T04:05:06`.
fn parse_iso(text: &str) -> Parsed<Interval> {
    let mut rest = text.strip_prefix('P').ok_or(Problem::Syntax)?;
    let mut sums = Sums::default();
    let mut is_time = false;
    if rest.is_empty() {
        return Err(Problem::Syntax);
    }
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('T') {
            if is_time {
                return Err(Problem::Syntax);
            }
            is_time = true;
            rest = after;
            continue;
        }
        let of_number = |c: char| c.is_ascii_digit() || matches!(c, '-' | '+' | '.');
        let end = rest.find(|c| !of_number(c));
        let digits = &rest[..end.unwrap_or(rest.len())];
        if digits.is_empty() {
            return Err(Problem::Syntax);
        }
        let is_date = !is_time && digits[1..].contains('-');
        if is_date {
            let (date, after) = rest.split_at(rest.find('T').unwrap_or(rest.len()));
            let parts: Vec<_> = date.split('-').map(number).collect::<Parsed<_>>()?;
            for (unit, (whole, fraction)) in ["year", "month", "day"].iter().zip(parts) {
                sums.add(unit, whole, fraction)?;
            }
            rest = after;
            continue;
        }
        if is_time && end.is_some_and(|end| rest[end..].starts_with(':')) {
            let micros = sums.micros.checked_add(time(rest, None)?);
            sums.micros = micros.ok_or(Problem::Range)?;
            break;
        }
        let end = end.ok_or(Problem::Syntax)?;
        let (whole, fraction) = number(&rest[..end])?;
        let unit = match (&rest[end..=end], is_time) {
            ("Y", false) => "year",
            ("M", false) => "month",
            ("W", false) => "week",
            ("D", false) => "day",
            ("H", true) => "hour",
            ("M", true) => "minute",
            ("S", true) => "second",
            _ => return Err(Problem::Syntax),
        };
        sums.add(unit, whole, fraction)?;
        rest = &rest[end + 1..];
    }
    sums.finish()
}

impl Interval {
    pub(crate) fn parse(text: &str, fields: Option<Fields>) -> Result<Self, SqlError> {
        let read = match parse_words(text, fields) {
            Err(Problem::Syntax) if text.is_ascii() => parse_iso(text.trim()),
            read => read,
        };
        let read = read.map_err(|problem| match problem {
            Problem::Syntax => {
                let message = format!("invalid input syntax for type interval: \"{text}\"");
                SqlError::new(code::INVALID_DATETIME, message)
            }
            Problem::Range => {
                let message = format!("interval field value out of range: \"{text}\"");
                SqlError::new("22015", message)
            }
        })?;
        Ok(fields.map_or(read, |fields| fields.cut(read)))
    }

    /// Its length in microseconds, with months of 30 days.
    fn length(self) -> i128 {
        let days = i64::from(self.months) * 30 + i64::from(self.days);
        i128::from(days) * i128::from(MICROS_PER_DAY) + i128::from(self.micros)
    }

    /// Bytes that have the order of the intervals.
    pub(crate) fn sorted_bytes(self) -> [u8; 16] {
        (self.length() as u128 ^ 1 << 127).to_be_bytes()
    }

    fn combine(
        self,
        other: Self,
        small: fn(i32, i32) -> Option<i32>,
        large: fn(i64, i64) -> Option<i64>,
    ) -> Option<Self> {
        Some(Self {
            months: small(self.months, other.months)?,
            days: small(self.days, other.days)?,
            micros: large(self.micros, other.micros)?,
        })
    }

    pub(crate) fn plus(self, other: Self) -> Result<Self, SqlError> {
        let sum = self.combine(other, i32::checked_add, i64::checked_add);
        sum.ok_or_else(out_of_range)
    }

    pub(crate) fn minus(self, other: Self) -> Result<Self, SqlError> {
        let rest = self.combine(other, i32::checked_sub, i64::checked_sub);
        rest.ok_or_else(out_of_range)
    }

    pub(crate) fn negated(self) -> Option<Self> {
        Self::default().combine(self, i32::checked_sub, i64::checked_sub)
    }

    /// Multiplies by a number. What is less than a month becomes days, and what is less than a day a time.
    pub(crate) fn times(self, factor: f64) -> Result<Self, SqlError> {
        self.scaled(|n| n * factor)
    }

    pub(crate) fn divided(self, by: f64) -> Result<Self, SqlError> {
        if by == 0.0 {
            return Err(SqlError::new(code::DIVISION_BY_ZERO, "division by zero"));
        }
        self.scaled(|n| n / by)
    }

    fn scaled(self, scale: impl Fn(f64) -> f64) -> Result<Self, SqlError> {
        const SECONDS_PER_DAY: f64 = 86_400.0;
        let whole = |n: f64| {
            let fits = n >= f64::from(i32::MIN) && n < -f64::from(i32::MIN);
            fits.then_some(n as i32).ok_or_else(out_of_range)
        };
        let to_micros = |n: f64| (n * 1e6).round_ties_even() / 1e6;
        let (months, days) = (scale(self.months.into()), scale(self.days.into()));
        let (whole_months, mut whole_days) = (whole(months)?, whole(days)?);
        let more_days = to_micros((months - f64::from(whole_months)) * 30.0);
        let seconds = days - f64::from(whole_days) + more_days - more_days.trunc();
        let mut seconds = to_micros(seconds * SECONDS_PER_DAY);
        let mut carry = more_days as i32;
        if seconds.abs() >= SECONDS_PER_DAY {
            carry += (seconds / SECONDS_PER_DAY) as i32;
            seconds -= (seconds / SECONDS_PER_DAY).trunc() * SECONDS_PER_DAY;
        }
        whole_days = whole_days.checked_add(carry).ok_or_else(out_of_range)?;
        let micros = (scale(self.micros as f64) + seconds * 1e6).round_ties_even();
        // The first number that is too large is a power of two, so this comparison is exact.
        if !(micros >= i64::MIN as f64 && micros < -(i64::MIN as f64)) {
            return Err(out_of_range());
        }
        Ok(Self {
            months: whole_months,
            days: whole_days,
            micros: micros as i64,
        })
    }

    pub(crate) fn of_micros(micros: i64) -> Self {
        Self {
            micros,
            ..Self::default()
        }
    }

    /// The time between two moments, in days and hours.
    pub(crate) fn between(micros: i64) -> Self {
        Self {
            months: 0,
            days: (micros / MICROS_PER_DAY) as i32,
            micros: micros % MICROS_PER_DAY,
        }
    }

    /// `justify_hours`: makes days of every 24 hours.
    pub(crate) fn with_days(self) -> Result<Self, SqlError> {
        let days = i64::from(self.days) + self.micros / MICROS_PER_DAY;
        let (days, micros) = same_sign(days, self.micros % MICROS_PER_DAY, MICROS_PER_DAY);
        let days = i32::try_from(days).map_err(|_| out_of_range())?;
        Ok(Self {
            days,
            micros,
            ..self
        })
    }

    /// `justify_days`: makes months of every 30 days.
    pub(crate) fn with_months(self) -> Result<Self, SqlError> {
        let months = i64::from(self.months) + i64::from(self.days / 30);
        let (months, days) = same_sign(months, (self.days % 30).into(), 30);
        let months = i32::try_from(months).map_err(|_| out_of_range())?;
        Ok(Self {
            months,
            days: days as i32,
            ..self
        })
    }

    /// `justify_interval`: both, so that all parts have the same sign.
    pub(crate) fn justified(self) -> Result<Self, SqlError> {
        let (length, day) = (self.length(), i128::from(MICROS_PER_DAY));
        let days = length / day;
        Ok(Self {
            months: i32::try_from(days / 30).map_err(|_| out_of_range())?,
            days: (days % 30) as i32,
            micros: (length % day) as i64,
        })
    }
}

/// The sum of many intervals, which only has to be in range at the end.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Sum {
    months: i64,
    days: i64,
    micros: i128,
}

impl Sum {
    pub fn add(&mut self, span: Interval) {
        self.months += i64::from(span.months);
        self.days += i64::from(span.days);
        self.micros += i128::from(span.micros);
    }

    pub fn remove(&mut self, span: Interval) {
        self.months -= i64::from(span.months);
        self.days -= i64::from(span.days);
        self.micros -= i128::from(span.micros);
    }

    pub fn merge(&mut self, other: Self) {
        self.months += other.months;
        self.days += other.days;
        self.micros += other.micros;
    }

    /// The sum, or the average if there is a `count`.
    pub fn result(self, count: Option<u64>) -> Result<Value, SqlError> {
        let sum = (|| {
            Some(Interval {
                months: self.months.try_into().ok()?,
                days: self.days.try_into().ok()?,
                micros: self.micros.try_into().ok()?,
            })
        })();
        let sum = sum.ok_or_else(out_of_range)?;
        Ok(Value::Interval(match count {
            Some(count) => sum.divided(count as f64)?,
            None => sum,
        }))
    }
}

/// Moves one of the large unit to the small one if they have different signs.
fn same_sign(large: i64, small: i64, size: i64) -> (i64, i64) {
    match (large.signum(), small.signum()) {
        (1, -1) => (large - 1, small + size),
        (-1, 1) => (large + 1, small - size),
        _ => (large, small),
    }
}

pub(crate) fn out_of_range() -> SqlError {
    SqlError::new(code::DATETIME_OUT_OF_RANGE, "interval out of range")
}

impl PartialEq for Interval {
    fn eq(&self, other: &Self) -> bool {
        self.length() == other.length()
    }
}

impl Eq for Interval {}

impl PartialOrd for Interval {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Interval {
    fn cmp(&self, other: &Self) -> Ordering {
        self.length().cmp(&other.length())
    }
}

impl Hash for Interval {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.length().hash(state);
    }
}

/// Writes it like `1 year 2 mons -3 days +04:05:06.7`.
impl fmt::Display for Interval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut is_first = true;
        let mut after_minus = false;
        let parts = [
            (self.months / 12, "year"),
            (self.months % 12, "mon"),
            (self.days, "day"),
        ];
        for (n, unit) in parts.into_iter().filter(|(n, _)| *n != 0) {
            let space = if is_first { "" } else { " " };
            let plus = if after_minus && n > 0 { "+" } else { "" };
            let plural = if n == 1 { "" } else { "s" };
            write!(f, "{space}{plus}{n} {unit}{plural}")?;
            is_first = false;
            after_minus = n < 0;
        }
        if self.micros == 0 && !is_first {
            return Ok(());
        }
        let space = if is_first { "" } else { " " };
        let sign = match self.micros < 0 {
            true => "-",
            false if after_minus => "+",
            false => "",
        };
        let micros = self.micros.unsigned_abs();
        let part = |unit: i64| micros / unit.unsigned_abs();
        let (hours, minutes, seconds) = (part(HOUR), part(MINUTE) % 60, part(SECOND) % 60);
        write!(f, "{space}{sign}{hours:02}:{minutes:02}:{seconds:02}")?;
        match micros % 1_000_000 {
            0 => Ok(()),
            rest => write!(f, ".{}", format!("{rest:06}").trim_end_matches('0')),
        }
    }
}
