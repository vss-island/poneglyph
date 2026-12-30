//! Reads numbers by a pattern, for `to_number`.

use super::super::super::error::{SqlError, code};
use super::super::super::value::{Type, Value};
use super::{Key, Part, Shape, read as read_pattern};

/// Reads a number. For `V`, it must still be multiplied by 10 to the power of the second result.
pub(in super::super) fn read(text: &str, pattern: &str) -> Result<(Value, Option<i64>), SqlError> {
    let (parts, shape) = read_pattern(pattern)?;
    for (is_there, name) in [(shape.has_exponent, "EEEE"), (shape.is_roman, "RN")] {
        if is_there {
            let message = format!("\"{name}\" not supported for input");
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
    }
    let mut reader = Reader {
        shape: &shape,
        text: text.as_bytes(),
        at: 0,
        sign: None,
        digits: String::new(),
        whole: 0,
        after_point: 0,
        has_point: false,
    };
    reader.read(&parts);
    let digits = reader.digits.strip_suffix('.').unwrap_or(&reader.digits);
    // A space without a sign, which is what Postgres shows if there are no digits.
    let number = Value::parse(
        &format!("{}{digits}", reader.sign.unwrap_or(' ')),
        Type::Numeric,
    )?;
    let whole = digits.split('.').next().unwrap_or_default();
    if whole.trim_start_matches('0').len() > shape.whole + shape.shift {
        return Err(SqlError::new(code::OUT_OF_RANGE, "numeric field overflow"));
    }
    Ok((number, shape.has_shift.then_some(-(shape.shift as i64))))
}

struct Reader<'a> {
    shape: &'a Shape,
    text: &'a [u8],
    /// Where in the text it is.
    at: usize,
    sign: Option<char>,
    /// The number without its sign.
    digits: String,
    /// How many digits it has before and after the point.
    whole: usize,
    after_point: usize,
    has_point: bool,
}

impl Reader<'_> {
    fn next(&self) -> Option<u8> {
        self.text.get(self.at).copied()
    }

    /// Goes past a character, unless it can belong to the number.
    fn skip_other(&mut self) {
        if self.next().is_some_and(|b| !b"0123456789.,+-".contains(&b)) {
            self.skip();
        }
    }

    fn skip(&mut self) {
        let len = match self.next() {
            Some(0xf0..) => 4,
            Some(0xe0..) => 3,
            Some(0xc0..) => 2,
            _ => 1,
        };
        self.at = (self.at + len).min(self.text.len());
    }

    /// Like Postgres, each step ends with one byte more, also if it wasn't used. Only what `continue`s here leaves it.
    fn read(&mut self, parts: &[Part]) {
        let shape = self.shape;
        for part in parts {
            let key = match part {
                Part::Text(text) => {
                    text.chars().for_each(|_| self.skip());
                    continue;
                }
                Part::Key(key) => *key,
            };
            let Some(next) = self.next() else {
                return;
            };
            match key {
                Key::Nine | Key::Zero | Key::Point => self.digit(key),
                Key::Comma | Key::Group if shape.is_short || next != b',' => continue,
                Key::Comma | Key::Group => {}
                Key::Currency => {
                    self.skip_other();
                    continue;
                }
                Key::Ordinal { .. } => {
                    if !shape.has_point {
                        self.skip_other();
                        self.skip_other();
                    }
                    continue;
                }
                Key::Minus | Key::PlusOrMinus if next == b'-' => self.sign = Some('-'),
                Key::Plus | Key::PlusOrMinus if next == b'+' => self.sign = Some('+'),
                Key::Minus | Key::Plus | Key::PlusOrMinus => {
                    self.skip_other();
                    continue;
                }
                Key::Blank
                | Key::Exponent
                | Key::Short
                | Key::Brackets
                | Key::Roman { .. }
                | Key::Sign
                | Key::Nothing
                | Key::Shift => continue,
            }
            self.at += 1;
        }
    }

    /// Reads what one place of the pattern stands for, and the sign beside it. Stays at the last byte that it used.
    fn digit(&mut self, key: Key) {
        let shape = self.shape;
        if self.next() == Some(b' ') {
            self.at += 1;
        }
        let Some(next) = self.next() else {
            return;
        };
        let has_none = self.whole + self.after_point == 0;
        if self.sign.is_none() && key != Key::Point && has_none {
            let sign = match next {
                b'-' => Some('-'),
                b'+' => Some('+'),
                b'<' if shape.has_brackets => Some('-'),
                _ => None,
            };
            if sign.is_some() {
                self.sign = sign;
                self.at += 1;
            }
        }
        let Some(next) = self.next() else {
            return;
        };
        let mut has_read = false;
        if next.is_ascii_digit() {
            if self.has_point && self.after_point == shape.after_point {
                return;
            }
            self.digits.push(next.into());
            match self.has_point {
                true => self.after_point += 1,
                false => self.whole += 1,
            }
            has_read = true;
        } else if shape.has_point && !self.has_point && next == b'.' {
            self.digits.push('.');
            self.has_point = true;
            has_read = true;
        }
        if self.sign.is_some() || self.whole + self.after_point == 0 {
            return;
        }
        let sign_at = |at: usize| match self.text.get(at) {
            Some(b'-') => Some('-'),
            Some(b'+') => Some('+'),
            _ => None,
        };
        if shape.sign.is_some() {
            if has_read && let Some(sign) = sign_at(self.at + 1) {
                self.sign = Some(sign);
                self.at += 1;
            }
        } else if !has_read && (shape.has_plus || shape.has_minus) {
            self.sign = sign_at(self.at);
        }
    }
}
