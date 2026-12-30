//! Patterns such as `FM999,990.00`.
//!
//! What they do is best described by how Postgres goes through one: each `9` and `0` stands for a place of the number, and
//! what is around them depends on whether a digit was written yet. So this goes through it in the same way.

mod read;

use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive, Zero};

use super::super::error::{SqlError, code};
use super::super::expr::check_text_len;
use super::super::value::Type;
use super::{ordinal, read_plain};
pub(super) use read::read as read_number;

/// A number, by the type that it has in Postgres.
pub(in super::super) enum Number<'a> {
    Int4(i64),
    Int8(i64),
    Numeric(&'a BigDecimal),
    Real(f64),
    Double(f64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Key {
    Comma,
    Point,
    /// A digit that also shows if it is a leading or a trailing zero.
    Zero,
    Nine,
    /// `B`, which only matters for reading.
    Blank,
    /// `EEEE`
    Exponent,
    /// `FM`: without spaces and zeros that only fill a place.
    Short,
    Group,
    Currency,
    Minus,
    Plus,
    /// `PR`: negative numbers in `<>`.
    Brackets,
    Roman {
        is_upper: bool,
    },
    /// `SG`
    PlusOrMinus,
    /// `S`: the sign beside the number.
    Sign,
    /// Something that does nothing here.
    Nothing,
    Ordinal {
        is_upper: bool,
    },
    /// `V`: as many zeros more as digits follow.
    Shift,
}

/// Looked for in this order. The letters can also be small.
const KEYS: &[(&str, Key)] = &[
    (",", Key::Comma),
    (".", Key::Point),
    ("0", Key::Zero),
    ("9", Key::Nine),
    ("B", Key::Blank),
    ("C", Key::Nothing),
    ("D", Key::Point),
    ("EEEE", Key::Exponent),
    ("FM", Key::Short),
    ("G", Key::Group),
    ("L", Key::Currency),
    ("MI", Key::Minus),
    ("PL", Key::Plus),
    ("PR", Key::Brackets),
    ("RN", Key::Roman { is_upper: true }),
    ("SG", Key::PlusOrMinus),
    ("SP", Key::Nothing),
    ("S", Key::Sign),
    ("TH", Key::Ordinal { is_upper: true }),
    ("V", Key::Shift),
    ("b", Key::Blank),
    ("c", Key::Nothing),
    ("d", Key::Point),
    ("eeee", Key::Exponent),
    ("fm", Key::Short),
    ("g", Key::Group),
    ("l", Key::Currency),
    ("mi", Key::Minus),
    ("pl", Key::Plus),
    ("pr", Key::Brackets),
    ("rn", Key::Roman { is_upper: false }),
    ("sg", Key::PlusOrMinus),
    ("sp", Key::Nothing),
    ("s", Key::Sign),
    ("th", Key::Ordinal { is_upper: false }),
    ("v", Key::Shift),
];

const SHIFT_AND_POINT: &str = "cannot use \"V\" and decimal point together";

enum Part {
    Text(String),
    Key(Key),
}

/// Where `S` puts the sign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SignAt {
    /// Before the first digit. This many places come before the `S`.
    Start(usize),
    End,
}

/// What is in a pattern.
#[derive(Default)]
struct Shape {
    /// The digits before and after the point, and after a `V`.
    whole: usize,
    after_point: usize,
    shift: usize,
    /// The place of the first `0`.
    first_zero: Option<usize>,
    /// How many places there are up to the last `0`.
    last_zero: usize,
    sign: Option<SignAt>,
    has_point: bool,
    has_shift: bool,
    is_short: bool,
    has_brackets: bool,
    has_minus: bool,
    has_plus: bool,
    is_roman: bool,
    has_exponent: bool,
    is_blank: bool,
}

impl Shape {
    fn add(&mut self, key: Key) -> Result<(), SqlError> {
        let refuse = |message: &str| Err(SqlError::new(code::SYNTAX, message));
        if self.has_exponent && key != Key::Exponent {
            return refuse("\"EEEE\" must be the last pattern used");
        }
        let has_sign = self.sign.is_some();
        match key {
            Key::Nine | Key::Zero => {
                if self.has_brackets {
                    let digit = if key == Key::Nine { 9 } else { 0 };
                    return refuse(&format!("\"{digit}\" must be ahead of \"PR\""));
                }
                if key == Key::Nine && self.has_shift {
                    self.shift += 1;
                    return Ok(());
                }
                if key == Key::Zero && !self.has_point && self.first_zero.is_none() {
                    self.first_zero = Some(self.whole);
                }
                match self.has_point {
                    true => self.after_point += 1,
                    false => self.whole += 1,
                }
                if key == Key::Zero {
                    self.last_zero = self.whole + self.after_point;
                }
            }
            Key::Blank => {
                self.is_blank |=
                    self.whole == 0 && self.after_point == 0 && self.first_zero.is_none();
            }
            Key::Point if self.has_point => return refuse("multiple decimal points"),
            Key::Shift if self.has_point => return refuse(SHIFT_AND_POINT),
            Key::Point if self.has_shift => return refuse(SHIFT_AND_POINT),
            Key::Point => self.has_point = true,
            Key::Shift => self.has_shift = true,
            Key::Short => self.is_short = true,
            Key::Sign if has_sign => return refuse("cannot use \"S\" twice"),
            Key::Sign => {
                if self.has_plus || self.has_minus || self.has_brackets {
                    return refuse("cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together");
                }
                self.sign = Some(match self.has_point {
                    true => SignAt::End,
                    false => SignAt::Start(self.whole),
                });
            }
            Key::Minus if has_sign => return refuse("cannot use \"S\" and \"MI\" together"),
            Key::Plus if has_sign => return refuse("cannot use \"S\" and \"PL\" together"),
            Key::PlusOrMinus if has_sign => return refuse("cannot use \"S\" and \"SG\" together"),
            Key::Minus => self.has_minus = true,
            Key::Plus => self.has_plus = true,
            Key::PlusOrMinus => (self.has_plus, self.has_minus) = (true, true),
            Key::Brackets if has_sign || self.has_plus || self.has_minus => {
                return refuse("cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together");
            }
            Key::Brackets => self.has_brackets = true,
            Key::Roman { .. } => self.is_roman = true,
            Key::Exponent if self.has_exponent => return refuse("cannot use \"EEEE\" twice"),
            Key::Exponent => {
                let has_more = self.is_blank
                    || self.is_short
                    || has_sign
                    || self.has_brackets
                    || self.has_minus
                    || self.has_plus
                    || self.is_roman
                    || self.has_shift;
                if has_more {
                    return refuse("\"EEEE\" is incompatible with other formats");
                }
                self.has_exponent = true;
            }
            Key::Comma | Key::Group | Key::Currency | Key::Nothing | Key::Ordinal { .. } => {}
        }
        Ok(())
    }
}

fn read(mut pattern: &str) -> Result<(Vec<Part>, Shape), SqlError> {
    let mut parts = Vec::new();
    let mut shape = Shape::default();
    while !pattern.is_empty() {
        let key = KEYS.iter().find(|(name, _)| pattern.starts_with(name));
        if let Some((name, key)) = key {
            shape.add(*key)?;
            parts.push(Part::Key(*key));
            pattern = &pattern[name.len()..];
        } else {
            let mut text = String::new();
            pattern = read_plain(pattern, &mut text);
            parts.push(Part::Text(text));
        }
    }
    Ok((parts, shape))
}

pub(super) fn format(of: Number, pattern: &str) -> Result<String, SqlError> {
    let (parts, mut shape) = read(pattern)?;
    if shape.has_exponent {
        return with_exponent(of, &shape);
    }
    if shape.is_roman {
        let number = roman(of)?;
        let shape = Shape {
            is_short: shape.is_short,
            is_roman: true,
            ..Shape::default()
        };
        return Writer::new(&shape, &number, None).write(&parts);
    }
    let digits = digits(of, &mut shape)?;
    let (is_negative, digits) = match digits.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, &*digits),
    };
    // Without enough places, there are signs in place of the digits.
    let whole = digits.find('.').unwrap_or(digits.len());
    let hidden;
    let digits = match whole > shape.whole {
        true => {
            hidden = format!(
                "{}.{}",
                "#".repeat(shape.whole),
                "#".repeat(shape.after_point)
            );
            &hidden
        }
        false => digits,
    };
    let mut writer = Writer::new(&shape, digits, Some(is_negative));
    writer.spaces = shape.whole.saturating_sub(whole);
    writer.write(&parts)
}

fn out_of_range(ty: Type) -> SqlError {
    let message = format!("{ty} out of range");
    SqlError::new(code::OUT_OF_RANGE, message)
}

/// The number with as many digits after the point as the pattern has.
fn digits(of: Number, shape: &mut Shape) -> Result<String, SqlError> {
    let shift = shape.shift;
    shape.whole += shift;
    let after = shape.after_point;
    let of_int = |n: i64, ty, max: i64| {
        let factor = u32::try_from(shift)
            .ok()
            .and_then(|n| 10_i64.checked_pow(n));
        let factor = factor.filter(|n| *n <= max);
        let shifted = factor.and_then(|factor| n.checked_mul(factor));
        let shifted = shifted.filter(|n| (-max - 1..=max).contains(n));
        let n = shifted.ok_or_else(|| out_of_range(ty))?;
        Ok(match after {
            0 => n.to_string(),
            _ => format!("{n}.{}", "0".repeat(after)),
        })
    };
    let mut of_float = |n: f64, precision: usize| {
        let whole = shown(n.abs(), 0).len();
        // More digits would mean nothing.
        shape.after_point = after.min(precision.saturating_sub(whole));
        Ok(shown(n, shape.after_point))
    };
    let factor = || 10_f64.powi(i32::try_from(shift).unwrap_or(i32::MAX));
    match of {
        Number::Int4(n) => of_int(n, Type::Int4, i32::MAX.into()),
        Number::Int8(n) => of_int(n, Type::Int8, i64::MAX),
        Number::Numeric(n) => {
            let scale = shift as i64 + after as i64;
            let rounded = n.with_scale_round(scale, RoundingMode::HalfUp);
            let (digits, _) = rounded.into_bigint_and_scale();
            Ok(BigDecimal::new(digits, after as i64).to_plain_string())
        }
        Number::Real(n) if shift > 0 => of_float(f64::from((n * factor()) as f32), 6),
        Number::Real(n) => of_float(n, 6),
        Number::Double(n) if shift > 0 => of_float(n * factor(), 15),
        Number::Double(n) => of_float(n, 15),
    }
}

fn shown(n: f64, after_point: usize) -> String {
    if n.is_nan() {
        "NaN".into()
    } else if n.is_infinite() {
        if n > 0.0 { "Infinity" } else { "-Infinity" }.into()
    } else {
        format!("{n:.after_point$}")
    }
}

fn with_exponent(of: Number, shape: &Shape) -> Result<String, SqlError> {
    let after = shape.after_point;
    let of_float = |n: f64| {
        if !n.is_finite() {
            let count = shape.whole + after + 5;
            let mut hidden: Vec<_> = format!(" {}", "#".repeat(count)).into();
            hidden[shape.whole + 1] = b'.';
            return String::from_utf8(hidden).expect("it is ASCII");
        }
        let text = format!("{n:.after$e}");
        let (digits, exponent) = text.split_once('e').expect("it has an exponent");
        let exponent: i64 = exponent.parse().expect("it is a number");
        let space = if n.is_sign_negative() { "" } else { " " };
        format!("{space}{digits}e{exponent:+03}")
    };
    let of_numeric = |n: &BigDecimal| {
        let space = if *n < BigDecimal::zero() { "" } else { " " };
        let (digits, scale) = n.as_bigint_and_exponent();
        let len = digits.magnitude().to_string().len() as i64;
        let exponent = if n.is_zero() { 0 } else { len - 1 - scale };
        let first = BigDecimal::new(digits, scale + exponent);
        let first = first.with_scale_round(after as i64, RoundingMode::HalfUp);
        format!("{space}{}e{exponent:+03}", first.to_plain_string())
    };
    let text = match of {
        // Postgres takes a shorter way for these, which rounds halves to even digits.
        Number::Int4(n) => of_float(n as f64),
        Number::Real(n) | Number::Double(n) => of_float(n),
        Number::Int8(n) => of_numeric(&n.into()),
        Number::Numeric(n) => of_numeric(n),
    };
    check_text_len(text.len())?;
    Ok(text)
}

fn roman(of: Number) -> Result<String, SqlError> {
    let n = match of {
        Number::Int4(n) => n,
        Number::Int8(n) => i32::try_from(n)
            .map_err(|_| out_of_range(Type::Int4))?
            .into(),
        Number::Numeric(n) => {
            let n = n.with_scale_round(0, RoundingMode::HalfUp).to_i32();
            n.ok_or_else(|| out_of_range(Type::Int4))?.into()
        }
        Number::Real(n) | Number::Double(n) => n.round_ties_even() as i64,
    };
    if !(1..=3_999).contains(&n) {
        return Ok("#".repeat(15));
    }
    let mut result = String::new();
    let mut left = n;
    for (value, letters) in [
        (1_000, "M"),
        (900, "CM"),
        (500, "D"),
        (400, "CD"),
        (100, "C"),
        (90, "XC"),
        (50, "L"),
        (40, "XL"),
        (10, "X"),
        (9, "IX"),
        (5, "V"),
        (4, "IV"),
        (1, "I"),
    ] {
        while left >= value {
            result.push_str(letters);
            left -= value;
        }
    }
    Ok(result)
}

struct Writer<'a> {
    shape: &'a Shape,
    /// Without the sign.
    number: &'a [u8],
    /// Where in the number it is.
    at: usize,
    /// How many places come before the first digit.
    spaces: usize,
    /// How many places it has seen.
    place: usize,
    /// `None` for Roman numbers.
    is_negative: Option<bool>,
    has_sign: bool,
    /// Whether the last place had a digit.
    has_digit: bool,
    /// The last digit that has to be shown, or the point.
    last: Option<usize>,
    result: String,
}

impl<'a> Writer<'a> {
    fn new(shape: &'a Shape, number: &'a str, is_negative: Option<bool>) -> Self {
        Self {
            shape,
            number: number.as_bytes(),
            at: 0,
            spaces: 0,
            place: 0,
            is_negative,
            has_sign: false,
            has_digit: false,
            last: None,
            result: String::new(),
        }
    }

    fn write(mut self, parts: &[Part]) -> Result<String, SqlError> {
        let shape = self.shape;
        let is_positive = self.is_negative == Some(false);
        let is_negative = self.is_negative == Some(true);
        // `MI`, `PL` and `SG` write the sign themselves.
        self.has_sign = match shape.has_plus || shape.has_minus {
            true => shape.has_minus,
            false => is_positive && shape.is_short && shape.sign.is_none(),
        };
        let has_brackets = shape.has_brackets
            && (is_negative || !shape.is_short || shape.has_plus || shape.has_minus);
        // Right before the first digit is the same as after the last one if no digit follows.
        let sign = match shape.sign {
            Some(SignAt::Start(before)) if before == shape.whole => Some(SignAt::End),
            sign => sign,
        };
        if shape.is_short && shape.has_point {
            self.last = self.last_digit();
        }
        let mut count = shape.after_point + shape.whole;
        if !self.has_sign && self.spaces == 0 {
            count += 1;
        }
        // The place where a sign after the number comes, counted from 1.
        count += usize::from(self.spaces > 0) + usize::from(shape.has_point);
        let end = count.saturating_sub(1);
        for part in parts {
            let key = match part {
                Part::Text(text) => {
                    self.result.push_str(text);
                    continue;
                }
                Part::Key(key) => *key,
            };
            match key {
                Key::Nine | Key::Zero | Key::Point => {
                    if !shape.is_roman {
                        self.digit(key, sign, has_brackets, end);
                    }
                }
                Key::Comma | Key::Group => match self.has_digit {
                    true => self.result.push(','),
                    false => self.space(),
                },
                Key::Currency => self.result.push(' '),
                Key::Roman { is_upper } => {
                    let number = String::from_utf8_lossy(self.number);
                    let number = match is_upper {
                        true => number.into_owned(),
                        false => number.to_ascii_lowercase(),
                    };
                    self.result.push_str(&match shape.is_short {
                        true => number,
                        false => format!("{number:>15}"),
                    });
                }
                Key::Ordinal { is_upper } => {
                    let is_hidden = self.number.first() == Some(&b'#');
                    if !shape.is_roman && !is_hidden && !is_negative && !shape.has_point {
                        let number = String::from_utf8_lossy(self.number);
                        self.result.push_str(ordinal(&number, is_upper)?);
                    }
                }
                Key::Minus if is_negative => self.result.push('-'),
                Key::Plus if is_positive => self.result.push('+'),
                Key::Minus | Key::Plus => self.space(),
                Key::PlusOrMinus => match self.is_negative {
                    Some(true) => self.result.push('-'),
                    Some(false) => self.result.push('+'),
                    None => self.result.push('\0'),
                },
                Key::Blank
                | Key::Exponent
                | Key::Short
                | Key::Brackets
                | Key::Sign
                | Key::Nothing
                | Key::Shift => {}
            }
            check_text_len(self.result.len())?;
        }
        // Postgres ends the text where it is out of digits.
        if let Some(end) = self.result.find('\0') {
            self.result.truncate(end);
        }
        Ok(self.result)
    }

    /// A space, unless the pattern has `FM`.
    fn space(&mut self) {
        if !self.shape.is_short {
            self.result.push(' ');
        }
    }

    /// The last digit after the point that isn't 0, or belongs to a `0` of the pattern. Otherwise the point.
    fn last_digit(&self) -> Option<usize> {
        let point = self.number.iter().position(|b| *b == b'.')?;
        let after = self.number[point..].iter().rposition(|b| *b != b'0');
        let last = point + after.unwrap_or(0);
        match self.shape.last_zero > self.spaces {
            true => {
                let needed = (self.shape.last_zero - self.spaces).min(self.number.len() - 1);
                Some(last.max(needed))
            }
            false => Some(last),
        }
    }

    /// Whether the number is `0.…` and its 0 has no place of its own.
    fn is_before_point(&self) -> bool {
        let shape = self.shape;
        shape.first_zero.is_none()
            && self.at == 0
            && self.number.first() == Some(&b'0')
            && shape.after_point != 0
    }

    fn sign(&mut self) {
        self.result.push(match self.is_negative {
            Some(true) => '-',
            _ => '+',
        });
    }

    /// Writes what belongs to one place, and the sign if it is time for it.
    fn digit(&mut self, key: Key, sign: Option<SignAt>, has_brackets: bool, end: usize) {
        let shape = self.shape;
        self.has_digit = false;
        let is_negative = self.is_negative == Some(true);
        let last_is_point = self
            .last
            .is_some_and(|last| self.number.get(last) == Some(&b'.'));
        let has_begun = self.place >= self.spaces || shape.first_zero == Some(self.place);
        if !self.has_sign && has_begun && (!self.is_before_point() || last_is_point) {
            if sign.is_some() {
                if sign != Some(SignAt::End) {
                    self.sign();
                    self.has_sign = true;
                }
            } else {
                self.has_sign = true;
                match (has_brackets, is_negative) {
                    (true, false) => self.result.push(' '),
                    (true, true) => self.result.push('<'),
                    (false, false) => self.space(),
                    (false, true) => self.result.push('-'),
                }
            }
        }
        if self.place < self.spaces {
            match shape.first_zero.is_some_and(|first| first <= self.place) {
                true => {
                    self.result.push('0');
                    self.has_digit = true;
                }
                false => self.space(),
            }
        } else {
            let digit = self.number.get(self.at).copied();
            if digit == Some(b'.') {
                if !last_is_point || shape.is_short {
                    self.result.push('.');
                }
            } else if self.last.is_some_and(|last| self.at > last) && key != Key::Zero {
                // A 0 that only fills its place.
            } else if self.is_before_point() {
                if !shape.is_short {
                    self.result.push(' ');
                } else if last_is_point {
                    self.result.push('0');
                }
            } else {
                self.result.push(digit.map_or('\0', char::from));
                self.has_digit = true;
            }
            if digit.is_some() {
                self.at += 1;
            }
        }
        let end = match self.last == Some(self.at) {
            true => self.place,
            false => end,
        };
        if self.place + 1 == end {
            if self.has_sign && has_brackets {
                self.result.push(if is_negative { '>' } else { ' ' });
            } else if sign == Some(SignAt::End) {
                self.sign();
            }
        }
        self.place += 1;
    }
}
