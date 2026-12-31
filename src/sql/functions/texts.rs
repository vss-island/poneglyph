//! Functions of texts that also take nulls, and patterns of `SIMILAR TO`.

use crate::sql::error::{SqlError, code};
use crate::sql::expr::{check_text_len, quote_literal};
use crate::sql::memory::{ALLOCATION, size_of_values};
use crate::sql::system::quoted;
use crate::sql::value::{Type, Value, check_array_size, out_of_range};

/// `format('%s of %I', …)`, where `%s` stands for a value, `%I` for a name and `%L` for a value in SQL.
pub(crate) fn format(args: &[Value]) -> Result<Value, SqlError> {
    let Some((Value::Text(pattern), args)) = args.split_first() else {
        return Ok(Value::Null);
    };
    let refuse = |message: String| Err(SqlError::new(code::INVALID_PARAMETER, message));
    let too_few = || {
        let message = "too few arguments for format()";
        SqlError::new(code::INVALID_PARAMETER, message)
    };
    let unfinished = || {
        let message = "unterminated format() type specifier";
        SqlError::new(code::INVALID_PARAMETER, message).hint("For a single \"%\" use \"%%\".")
    };
    let mut result = String::new();
    let mut chars = pattern.chars().peekable();
    let mut next = 0;
    while let Some(c) = chars.next() {
        if c != '%' {
            result.push(c);
            continue;
        }
        if chars.next_if_eq(&'%').is_some() {
            result.push('%');
            continue;
        }
        let number = |chars: &mut std::iter::Peekable<std::str::Chars>| {
            let mut number: Option<usize> = None;
            while let Some(digit) = chars.peek().and_then(|c| c.to_digit(10)) {
                chars.next();
                let n = number.unwrap_or(0).checked_mul(10);
                let n = n.and_then(|n| n.checked_add(digit as usize));
                let n = n.filter(|n| *n <= i32::MAX as usize);
                number =
                    Some(n.ok_or_else(|| {
                        SqlError::new(code::OUT_OF_RANGE, "number is out of range")
                    })?);
            }
            Ok::<_, SqlError>(number)
        };
        // Which argument it is comes first, and it can also be how wide the result is.
        let first = number(&mut chars)?;
        let place = match first {
            Some(_) if chars.next_if_eq(&'$').is_some() => first,
            _ => None,
        };
        let mut width = first.filter(|_| place.is_none()).map(|n| n as i64);
        let mut is_left = false;
        if width.is_none() {
            while chars.next_if_eq(&'-').is_some() {
                is_left = true;
            }
            if chars.next_if_eq(&'*').is_some() {
                let place = number(&mut chars)?;
                if place.is_some() && chars.next_if_eq(&'$').is_none() {
                    let message = "width argument position must be ended by \"$\"";
                    return refuse(message.into());
                }
                let value = argument(args, place, &mut next).ok_or_else(too_few)??;
                width = Some(match value {
                    Value::Null => 0,
                    _ => match Value::parse(&value.to_string(), Type::Int4)? {
                        Value::Int(width) => width,
                        other => unreachable!("{other:?} is not a width"),
                    },
                });
            } else {
                width = number(&mut chars)?.map(|n| n as i64);
            }
        }
        let kind = chars.next().ok_or_else(unfinished)?;
        if !"sIL".contains(kind) {
            let message = format!("unrecognized format() type specifier \"{kind}\"");
            let error = SqlError::new(code::INVALID_PARAMETER, message);
            return Err(error.hint("For a single \"%\" use \"%%\"."));
        }
        let value = argument(args, place, &mut next).ok_or_else(too_few)??;
        let text = match (kind, value) {
            ('s', Value::Null) => String::new(),
            ('s', value) => value.to_string(),
            ('I', Value::Null) => {
                let message = "null values cannot be formatted as an SQL identifier";
                return Err(SqlError::new(code::NULL_NOT_ALLOWED, message));
            }
            ('I', value) => quoted(&value.to_string()),
            (_, Value::Null) => "NULL".into(),
            (_, value) => quote_literal(&value.to_string())?,
        };
        let width = width.unwrap_or(0);
        is_left |= width < 0;
        let width = usize::try_from(width.unsigned_abs()).unwrap_or(usize::MAX);
        let spaces = width.saturating_sub(text.chars().count());
        check_text_len(
            result
                .len()
                .saturating_add(text.len())
                .saturating_add(spaces),
        )?;
        if !is_left {
            result.extend(std::iter::repeat_n(' ', spaces));
        }
        result += &text;
        if is_left {
            result.extend(std::iter::repeat_n(' ', spaces));
        }
    }
    check_text_len(result.len())?;
    Ok(Value::Text(result))
}

/// The argument with this number, or the one after the last. `None` if there are not so many.
fn argument<'a>(
    args: &'a [Value],
    place: Option<usize>,
    next: &mut usize,
) -> Option<Result<&'a Value, SqlError>> {
    let index = match place {
        Some(0) => {
            let message = "format specifies argument 0, but arguments are numbered from 1";
            return Some(Err(SqlError::new(code::INVALID_PARAMETER, message)));
        }
        Some(place) => place - 1,
        None => *next,
    };
    *next = index + 1;
    args.get(index).map(Ok)
}

/// `string_to_array(text, delimiter, null)`. Without a delimiter, every character is an item.
pub(crate) fn split(args: &[Value]) -> Result<Value, SqlError> {
    let [Value::Text(text), delimiter, null @ ..] = args else {
        return Ok(Value::Null);
    };
    let is_null = |item: &str| matches!(null, [Value::Text(null)] if null == item);
    let item = |item: &str| match is_null(item) {
        true => Value::Null,
        false => Value::Text(item.into()),
    };
    // Each item takes much more memory than its text, so this looks before it makes them.
    let size = |item: &str| {
        let elsewhere = match is_null(item) {
            true => 0,
            false => ALLOCATION + item.len(),
        };
        size_of::<Value>() + elsewhere
    };
    let check = |size: usize| check_array_size(size.saturating_add(size_of_values(&[])));
    let items = match delimiter {
        _ if text.is_empty() => Vec::new(),
        Value::Text(delimiter) if delimiter.is_empty() => vec![item(text)],
        Value::Text(delimiter) => {
            let parts = || text.split(delimiter.as_str());
            check(parts().map(size).sum())?;
            parts().map(item).collect()
        }
        _ => {
            let chars = || {
                text.char_indices()
                    .map(|(start, c)| &text[start..start + c.len_utf8()])
            };
            check(chars().map(size).sum())?;
            chars().map(item).collect()
        }
    };
    Value::array(items)
}

/// `overlay('abcdef' PLACING 'XX' FROM 2 FOR 3)`
pub(super) fn overlay(
    of: &str,
    new: &str,
    start: i64,
    count: Option<i64>,
) -> Result<Value, SqlError> {
    let count = count.unwrap_or(new.chars().count() as i64);
    if start <= 0 {
        return Err(SqlError::new(
            "22011",
            "negative substring length not allowed",
        ));
    }
    let end = i32::try_from(start + count).map_err(|_| out_of_range(Type::Int4))?;
    let after = (end - 1).max(0) as usize;
    let mut text: String = of.chars().take(start as usize - 1).collect();
    text += new;
    text.extend(of.chars().skip(after));
    check_text_len(text.len())?;
    Ok(Value::Text(text))
}

/// Makes a regular expression of a pattern for `SIMILAR TO`.
pub(super) fn similar(pattern: &str, escape: &str) -> Result<Value, SqlError> {
    let mut escape = escape.chars();
    let (escape, None) = (escape.next(), escape.next()) else {
        let error = SqlError::new("22025", "invalid escape string");
        return Err(error.hint("Escape string must be empty or one character."));
    };
    let mut result = String::from("^(?:");
    let mut chars = pattern.chars().peekable();
    let mut is_in_brackets = false;
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            // At the end, it is nothing.
            if let Some(c) = chars.next() {
                if c == '"' && !is_in_brackets {
                    return Err(SqlError::unsupported("a pattern with a part in quotes"));
                }
                result.push('\\');
                result.push(c);
            }
        } else if is_in_brackets {
            if c == '\\' {
                result.push('\\');
            }
            result.push(c);
            is_in_brackets = c != ']';
            // The end of a class such as `[:alpha:]` isn't that of the brackets.
            let kind = chars.next_if(|next| c == '[' && ":.=".contains(*next));
            if let Some(kind) = kind {
                result.push(kind);
                let mut last = ' ';
                for c in chars.by_ref() {
                    result.push(c);
                    if c == ']' && last == kind {
                        break;
                    }
                    last = c;
                }
            }
        } else {
            match c {
                '[' => {
                    is_in_brackets = true;
                    result.push('[');
                    // Right after the start, a bracket is one of the characters.
                    for prefix in ['^', ']'] {
                        result.extend(chars.next_if(|c| *c == prefix && Some(prefix) != escape));
                    }
                }
                '%' => result += ".*",
                '_' => result.push('.'),
                '(' => result += "(?:",
                '\\' | '.' | '^' | '$' => {
                    result.push('\\');
                    result.push(c);
                }
                c => result.push(c),
            }
        }
    }
    result += ")$";
    check_text_len(result.len())?;
    Ok(Value::Text(result))
}
