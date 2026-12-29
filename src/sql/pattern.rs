//! Regular expressions, for the operator `~` and the others like it.
//!
//! Those of Postgres are translated into the ones of the `regex` crate, which never take more than linear time. What
//! means something else there, or doesn't exist, is refused.

use std::cell::RefCell;

use regex::{Regex, RegexBuilder};

use super::error::{SqlError, code};

/// The most memory that one takes.
const MAX_SIZE: usize = 1 << 20;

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
    let regex = RegexBuilder::new(&translate(pattern)?)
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

fn translate(pattern: &str) -> Result<String, SqlError> {
    let unsupported = |what: &str| {
        let what = format!("{what} in a regular expression");
        SqlError::unsupported(what)
    };
    if pattern.starts_with("***") {
        return Err(unsupported("***"));
    }
    let mut result = String::with_capacity(pattern.len());
    let mut chars = pattern.chars().peekable();
    // An escape means the same in and outside of brackets.
    let escape = |c: Option<char>| match c {
        None => Err(invalid("\\ at the end")),
        Some(c @ ('d' | 'w' | 's' | 'D' | 'W' | 'S' | 'n' | 't' | 'r' | 'f' | 'v')) => {
            Ok(format!("\\{c}"))
        }
        Some(c) if c.is_alphanumeric() => Err(unsupported(&format!("\\{c}"))),
        Some(c) => Ok(regex::escape(c.encode_utf8(&mut [0; 4]))),
    };
    while let Some(c) = chars.next() {
        match c {
            '\\' => result.push_str(&escape(chars.next())?),
            '(' if chars.next_if_eq(&'?').is_some() => match chars.next() {
                Some(':') => result.push_str("(?:"),
                Some(c) => return Err(unsupported(&format!("(?{c}"))),
                None => return Err(invalid("( without )")),
            },
            '[' => {
                result.push('[');
                if chars.next_if_eq(&'^').is_some() {
                    result.push('^');
                }
                // One at the beginning doesn't end it.
                if chars.next_if_eq(&']').is_some() {
                    result.push_str("\\]");
                }
                loop {
                    match chars.next() {
                        None => return Err(invalid("[ without ]")),
                        Some(']') => break,
                        Some('\\') => result.push_str(&escape(chars.next())?),
                        Some('[') => match chars.peek() {
                            Some(':') => {
                                result.push('[');
                                loop {
                                    let c = chars.next().ok_or_else(|| invalid("[ without ]"))?;
                                    result.push(c);
                                    if c == ']' {
                                        break;
                                    }
                                }
                            }
                            Some(c @ ('.' | '=')) => {
                                return Err(unsupported(&format!("[{c}")));
                            }
                            _ => result.push_str("\\["),
                        },
                        Some('-') => {
                            // Two of these take away a set in the other language.
                            if chars.peek() == Some(&'-') {
                                return Err(unsupported("-- in brackets"));
                            }
                            result.push('-');
                        }
                        Some(c @ ('&' | '~' | '^')) => result.extend(['\\', c]),
                        Some(c) => result.push(c),
                    }
                }
                result.push(']');
            }
            c => result.push(c),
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
