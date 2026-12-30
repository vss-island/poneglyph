//! Writes numbers and times as a pattern says, for `to_char`.

mod number;
mod time;

pub(super) use number::Number;

use super::error::{SqlError, code};
use super::expr::check_text_len;
use super::value::Value;

/// Writes a moment, a time or a length of time.
pub(super) fn format_time(of: &Value, pattern: &str) -> Result<Value, SqlError> {
    if pattern.is_empty() {
        return Ok(Value::Null);
    }
    time::format(of, pattern).map(Value::Text)
}

/// Writes a number.
pub(super) fn format_number(of: Number, pattern: &str) -> Result<Value, SqlError> {
    if pattern.is_empty() {
        return Ok(Value::Text(String::new()));
    }
    let result = number::format(of, pattern)?;
    check_text_len(result.len())?;
    Ok(Value::Text(result))
}

/// Reads one character that means itself, or several in quotes, from the start of a pattern. Returns the rest.
fn read_plain<'a>(pattern: &'a str, found: &mut String) -> &'a str {
    let mut chars = pattern.chars();
    if let Some(quoted) = pattern.strip_prefix('"') {
        chars = quoted.chars();
        while let Some(c) = chars.next() {
            match c {
                '"' => break,
                '\\' => found.push(chars.next().unwrap_or('\\')),
                c => found.push(c),
            }
        }
        return chars.as_str();
    }
    if pattern.starts_with("\\\"") {
        chars.next();
    }
    found.extend(chars.next());
    chars.as_str()
}

/// What follows a number in English, such as `st` or `ND`.
fn ordinal(number: &str, is_upper: bool) -> Result<&'static str, SqlError> {
    let digits = number.as_bytes();
    let ending = match digits {
        [.., last] if !last.is_ascii_digit() => {
            let message = format!("\"{number}\" is not a number");
            return Err(SqlError::new(code::INVALID_TEXT, message));
        }
        [.., b'1', _] => ["th", "TH"],
        [.., b'1'] => ["st", "ST"],
        [.., b'2'] => ["nd", "ND"],
        [.., b'3'] => ["rd", "RD"],
        _ => ["th", "TH"],
    };
    Ok(ending[usize::from(is_upper)])
}
