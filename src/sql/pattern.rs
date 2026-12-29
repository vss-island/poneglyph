//! Regular expressions, for the operator `~` and the others like it.
//!
//! Those of Postgres are translated into the ones of the `regex` crate, which never take more than linear time. What
//! means something else there, or doesn't exist, is refused.

use std::cell::RefCell;
use std::iter::Peekable;
use std::str::Chars;

use regex::{Regex, RegexBuilder};

use super::error::{SqlError, code};

/// The most memory that one takes. Something like `^\w{1,100}$` needs several MiB, because so many characters are letters.
const MAX_SIZE: usize = 10 << 20;

/// The highest number in `{…}`, as in Postgres.
const MAX_REPEAT: u32 = 255;

/// The last one that was used, with its text and whether it ignores case.
type Last = Option<(String, bool, Regex)>;

/// Whether a part of the text matches a regular expression.
pub(super) fn matches(text: &str, pattern: &str, ignore_case: bool) -> Result<bool, SqlError> {
    thread_local! {
        /// Mostly it is the same for all rows.
        static LAST: RefCell<Last> = const { RefCell::new(None) };
    }
    LAST.with_borrow_mut(|last| {
        if let Some((known, ignores, regex)) = last
            && known == pattern
            && *ignores == ignore_case
        {
            return Ok(regex.is_match(text));
        }
        let regex = compile(pattern, ignore_case)?;
        let found = regex.is_match(text);
        *last = Some((pattern.into(), ignore_case, regex));
        Ok(found)
    })
}

fn invalid(what: &str) -> SqlError {
    SqlError::new(
        code::INVALID_REGEX,
        format!("invalid regular expression: {what}"),
    )
}

fn compile(pattern: &str, ignore_case: bool) -> Result<Regex, SqlError> {
    let regex = RegexBuilder::new(&translate(pattern, ignore_case)?)
        .case_insensitive(ignore_case)
        .dot_matches_new_line(true)
        .size_limit(MAX_SIZE)
        .build();
    regex.map_err(|e| match e {
        regex::Error::CompiledTooBig(_) => invalid("it is too complex"),
        e => {
            // The rest shows the pattern.
            let message = e.to_string();
            let reason = message.lines().last().unwrap_or_default();
            invalid(reason.trim_start_matches("error: "))
        }
    })
}

fn unsupported(what: &str) -> SqlError {
    SqlError::unsupported(format!("{what} in a regular expression"))
}

/// What a class of characters is in brackets of the `regex` crate, whose own ones have only ASCII. These are close to
/// the ones that Postgres has with the locale C.UTF-8.
fn class(name: &str, ignore_case: bool) -> Option<&'static str> {
    Some(match name {
        // Other digits than those of ASCII count as letters.
        "alpha" => r"[\p{Alphabetic}\p{Nd}--0-9]",
        "upper" | "lower" if ignore_case => r"[\p{Alphabetic}\p{Nd}--0-9]",
        "upper" => r"\p{Uppercase}",
        "lower" => r"\p{Lowercase}",
        "digit" => "0-9",
        "xdigit" => "0-9A-Fa-f",
        "alnum" => r"\p{Alphabetic}\p{Nd}",
        "word" => r"\p{Alphabetic}\p{Nd}_",
        // Without the spaces at which a line can't break, and U+0085.
        "space" => r"[\s--\x{85}\x{A0}\x{2007}\x{202F}]",
        "blank" => r"\t\x20",
        "punct" => r"[^\p{Cc}\p{Cn}\s\p{Alphabetic}\p{Nd}]",
        "graph" => r"[^\p{Cc}\p{Cn}\s]",
        "print" => r"[^\p{Cc}\p{Cn}\p{Zl}\p{Zp}]",
        "cntrl" => r"\p{Cc}",
        "ascii" => r"\x00-\x7F",
        _ => return None,
    })
}

/// What stands for one character.
enum Item {
    Char(char),
    /// One of several, as it is written in brackets.
    Class(String),
}

/// Reads what follows a backslash. It means the same in and outside of brackets.
fn escape(c: Option<char>) -> Result<Item, SqlError> {
    let (name, is_not) = match c {
        None => return Err(invalid("\\ at the end")),
        Some('n') => return Ok(Item::Char('\n')),
        Some('t') => return Ok(Item::Char('\t')),
        Some('r') => return Ok(Item::Char('\r')),
        Some('f') => return Ok(Item::Char('\x0c')),
        Some('v') => return Ok(Item::Char('\x0b')),
        Some(c @ ('d' | 'D')) => ("digit", c == 'D'),
        Some(c @ ('w' | 'W')) => ("word", c == 'W'),
        Some(c @ ('s' | 'S')) => ("space", c == 'S'),
        Some(c) if c.is_alphanumeric() => return Err(unsupported(&format!("\\{c}"))),
        Some(c) => return Ok(Item::Char(c)),
    };
    let class = class(name, false).expect("it is one of them");
    Ok(Item::Class(match is_not {
        true => format!("[^{class}]"),
        false => class.into(),
    }))
}

/// Writes a character so that it means itself, also in brackets.
fn push_char(result: &mut String, c: char) {
    match c.is_alphanumeric() {
        true => result.push(c),
        false => result.push_str(&format!("\\x{{{:X}}}", u32::from(c))),
    }
}

/// Reads the rest of `[…]` after the first bracket.
fn brackets(
    chars: &mut Peekable<Chars>,
    ignore_case: bool,
    result: &mut String,
) -> Result<(), SqlError> {
    let no_end = || invalid("[ without ]");
    result.push('[');
    if chars.next_if_eq(&'^').is_some() {
        result.push('^');
    }
    let item = |chars: &mut Peekable<Chars>| match chars.next().ok_or_else(no_end)? {
        '\\' => escape(chars.next()),
        '[' => match chars.peek() {
            Some(':') => {
                chars.next();
                let mut name = String::new();
                while let Some(c) = chars.next_if(|c| *c != ':' && *c != ']') {
                    name.push(c);
                }
                if (chars.next(), chars.next()) != (Some(':'), Some(']')) {
                    return Err(no_end());
                }
                let class = class(&name, ignore_case);
                let class = class.ok_or_else(|| invalid("unknown class of characters"))?;
                Ok(Item::Class(class.into()))
            }
            Some(c @ ('.' | '=')) => Err(unsupported(&format!("[{c}"))),
            _ => Ok(Item::Char('[')),
        },
        c => Ok(Item::Char(c)),
    };
    let mut is_first = true;
    loop {
        // One at the beginning doesn't end it.
        if !is_first && chars.next_if_eq(&']').is_some() {
            break;
        }
        let starts_with_minus = chars.peek() == Some(&'-');
        let start = item(chars)?;
        let mut after = chars.clone();
        let has_minus = after.next_if_eq(&'-').is_some();
        if starts_with_minus {
            if has_minus {
                return Err(unsupported("-- in brackets"));
            }
            // It means itself only at the beginning and at the end.
            if !is_first && chars.peek() != Some(&']') {
                return Err(invalid("- after a range in brackets"));
            }
        }
        is_first = false;
        let is_range = has_minus && after.peek() != Some(&']');
        match start {
            Item::Char(start) if is_range => {
                *chars = after;
                if chars.peek() == Some(&'-') {
                    return Err(unsupported("-- in brackets"));
                }
                match item(chars)? {
                    Item::Char(end) if start <= end => {
                        push_char(result, start);
                        result.push('-');
                        push_char(result, end);
                    }
                    _ => return Err(invalid("a range in brackets has no valid end")),
                }
            }
            Item::Class(_) if is_range => {
                return Err(invalid("a range in brackets has no valid start"));
            }
            Item::Char(c) => push_char(result, c),
            Item::Class(class) => result.push_str(&class),
        }
    }
    result.push(']');
    Ok(())
}

/// Reads the rest of `{2}`, `{2,}` or `{2,3}` after the first brace.
fn repetition(chars: &mut Peekable<Chars>, result: &mut String) -> Result<(), SqlError> {
    let wrong = || invalid("wrong numbers in {}");
    let number = |chars: &mut Peekable<Chars>| {
        let mut number = None;
        while let Some(digit) = chars.peek().and_then(|c| c.to_digit(10)) {
            chars.next();
            let more = number.unwrap_or(0) * 10 + digit;
            if more > MAX_REPEAT {
                return Err(wrong());
            }
            number = Some(more);
        }
        Ok(number)
    };
    let low = number(chars)?.ok_or_else(wrong)?;
    result.push_str(&format!("{{{low}"));
    if chars.next_if_eq(&',').is_some() {
        result.push(',');
        if let Some(high) = number(chars)? {
            if high < low {
                return Err(wrong());
            }
            result.push_str(&high.to_string());
        }
    }
    if chars.next() != Some('}') {
        return Err(wrong());
    }
    result.push('}');
    Ok(())
}

fn translate(pattern: &str, ignore_case: bool) -> Result<String, SqlError> {
    if pattern.starts_with("***") {
        return Err(unsupported("***"));
    }
    let mut result = String::with_capacity(pattern.len());
    let mut chars = pattern.chars().peekable();
    // Whether there is something before this place that can be repeated.
    let mut can_repeat = false;
    while let Some(c) = chars.next() {
        let is_repetition = match c {
            '*' | '+' | '?' => true,
            // Without a number, it means itself.
            '{' => chars.peek().is_some_and(char::is_ascii_digit),
            _ => false,
        };
        if is_repetition {
            if !can_repeat {
                return Err(invalid(&format!("nothing to repeat before {c}")));
            }
            match c {
                '{' => repetition(&mut chars, &mut result)?,
                c => result.push(c),
            }
            // Whether it prefers few makes no difference for whether there is a match.
            chars.next_if_eq(&'?');
            can_repeat = false;
            continue;
        }
        can_repeat = !matches!(c, '(' | '|' | '^' | '$');
        match c {
            '\\' => match escape(chars.next())? {
                Item::Char(c) => push_char(&mut result, c),
                Item::Class(class) => result.push_str(&format!("[{class}]")),
            },
            '(' if chars.next_if_eq(&'?').is_some() => match chars.next() {
                Some(':') => result.push_str("(?:"),
                Some(c) => return Err(unsupported(&format!("(?{c}"))),
                None => return Err(invalid("( without )")),
            },
            '[' => brackets(&mut chars, ignore_case, &mut result)?,
            '(' | ')' | '|' | '^' | '$' | '.' => result.push(c),
            c => push_char(&mut result, c),
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The results are those of Postgres.
    #[test]
    fn regular_expressions_match_like_in_postgres() {
        for (text, pattern, expected) in [
            ("accounts", "^(accounts)$", true),
            ("my accounts", "^(accounts)$", false),
            ("my accounts", "count", true),
            ("pg_toast_1", "^pg_toast", true),
            ("a\nb", "a.b", true),
            ("a\nb", "^b", false),
            ("a\nb", "a$", false),
            ("", "", true),
            ("x1", r"^\w\d$", true),
            ("a]", "^[]a]+$", true),
            ("[", "^[[]$", true),
            ("a&&b", "^[a&&b]+$", true),
            ("&", "^[a&&b]$", true),
            ("~", "^[~~]$", true),
            ("^", "^[a^]$", true),
            ("ab1", "^[[:alpha:]]+[[:digit:]]$", true),
            ("aaa", "^a{2,3}$", true),
            ("aaaa", "^a{2,3}$", false),
            ("a.b", r"a\.b", true),
            ("axb", r"a\.b", false),
            ("b", "a|b", true),
            ("abab", "^(?:ab)+$", true),
            ("ÄÖ", "^..$", true),
            ("é", "^[[:alpha:]]$", true),
            ("É", "^[[:upper:]]$", true),
            ("É", "^[[:lower:]]$", false),
            ("é1_", "^[[:word:]]+$", true),
            ("é1_", r"^\w+$", true),
            ("٣", r"^\d$", false),
            ("٣", "^[[:alpha:]]$", true),
            ("‿", r"^\w$", false),
            ("¿", "^[[:punct:]]$", true),
            ("é ", "^[[:graph:]]+$", false),
            ("é ", "^[[:print:]]+$", true),
            ("\u{2003}", r"^\s$", true),
            ("\u{a0}", r"^\s$", false),
            ("\u{a0}", r"^[^\S]$", false),
            ("é1", r"^[\D]+$", false),
            ("a{", "a{", true),
            ("a{,3}", "^a{,3}$", true),
            ("aa", "^a{,3}$", false),
            ("aa", "^a{ 2 }$", false),
            ("aa", "^a{2}?$", true),
            ("a}]", "^a}]$", true),
            ("a b#", "^a b#$", true),
            ("-", "^[a-c-]$", true),
            ("-", "^[-a]$", true),
            ("-", r"^[\w-]$", true),
            ("-", r"^[a\-z]$", true),
            ("b", r"^[a\-z]$", false),
            ("^", "^[]-a]$", true),
            (r"\", r"^[\\]$", true),
            ("john_doe.12", r"^[\w.-]{1,64}$", true),
        ] {
            assert_eq!(
                matches(text, pattern, false),
                Ok(expected),
                "{text} {pattern}"
            );
        }
        assert_eq!(matches("Accounts", "^acc", false), Ok(false));
        assert_eq!(matches("Accounts", "^acc", true), Ok(true));
        assert_eq!(matches("Accounts", "^acc", false), Ok(false));
        assert_eq!(matches("É", "^[[:lower:]]$", true), Ok(true));
        assert_eq!(matches("É", "^é$", true), Ok(true));
    }

    #[test]
    fn what_would_mean_something_else_is_refused() {
        for (pattern, code) in [
            ("(a", code::INVALID_REGEX),
            ("[a", code::INVALID_REGEX),
            ("[[:alpha", code::INVALID_REGEX),
            ("a\\", code::INVALID_REGEX),
            ("*a", code::INVALID_REGEX),
            ("(?", code::INVALID_REGEX),
            ("a**", code::INVALID_REGEX),
            ("a++", code::INVALID_REGEX),
            ("a+??", code::INVALID_REGEX),
            ("^*", code::INVALID_REGEX),
            ("a|{2}", code::INVALID_REGEX),
            ("a{2}{2}", code::INVALID_REGEX),
            ("a{256}", code::INVALID_REGEX),
            ("a{99999999999}", code::INVALID_REGEX),
            ("a{3,2}", code::INVALID_REGEX),
            ("a{2 }", code::INVALID_REGEX),
            ("a{2", code::INVALID_REGEX),
            ("[a-c-e]", code::INVALID_REGEX),
            ("[z-a]", code::INVALID_REGEX),
            (r"[\d-z]", code::INVALID_REGEX),
            (r"[a-\d]", code::INVALID_REGEX),
            ("[a-", code::INVALID_REGEX),
            ("[]", code::INVALID_REGEX),
            ("[[:foo:]]", code::INVALID_REGEX),
            ("[[:^alpha:]]", code::INVALID_REGEX),
            ("((((a{99}){99}){99}){99})", code::INVALID_REGEX),
            (r"(a)\1", code::UNSUPPORTED),
            (r"\bword", code::UNSUPPORTED),
            (r"\mword", code::UNSUPPORTED),
            ("(?=a)", code::UNSUPPORTED),
            ("(?i)a", code::UNSUPPORTED),
            ("[a--b]", code::UNSUPPORTED),
            ("[[.a.]]", code::UNSUPPORTED),
            ("***=a", code::UNSUPPORTED),
        ] {
            let e = matches("a", pattern, false).unwrap_err();
            assert_eq!(e.code, code, "{pattern}: {e}");
            assert!(!e.message.contains('\n'), "{e}");
        }
    }
}
