//! The functions `regexp_replace`, `regexp_match` and so on.

use super::super::error::{SqlError, code};
use super::super::expr::check_text_len;
use super::super::functions::Pure;
use super::super::memory::size_of_values;
use super::super::value::{Value, check_array_size};
use super::{Options, Pattern, Place, with_pattern};

/// Calls one of the functions with a text, a regular expression, and more.
pub(in super::super) fn call(function: Pure, args: &[Value]) -> Result<Value, SqlError> {
    let [Value::Text(text), Value::Text(pattern), rest @ ..] = args else {
        unreachable!("{function:?} of {args:?}");
    };
    let (new, rest) = match (function, rest) {
        (Pure::RegexReplace, [Value::Text(new), rest @ ..]) => (new.as_str(), rest),
        _ => ("", rest),
    };
    // The numbers have names in Postgres, and a least value.
    let names: &[(&str, i64)] = match function {
        Pure::RegexInstr => &[("start", 1), ("n", 1), ("endoption", 0), ("subexpr", 0)],
        Pure::RegexSubstring => &[("start", 1), ("n", 1), ("subexpr", 0)],
        _ => &[("start", 1), ("n", 0)],
    };
    let mut numbers = Vec::new();
    let mut letters = "";
    for arg in rest {
        match arg {
            Value::Int(n) => {
                let (name, least) = names[numbers.len()];
                if *n < least || name == "endoption" && *n > 1 {
                    let message = format!("invalid value for parameter \"{name}\": {n}");
                    return Err(SqlError::new(code::INVALID_PARAMETER, message));
                }
                numbers.push(*n as usize);
            }
            Value::Text(text) => letters = text,
            _ => unreachable!("{function:?} of {args:?}"),
        }
    }
    let number = |index: usize| numbers.get(index).copied();
    let (options, is_global) = read_options(function, letters)?;
    let start = number(0).unwrap_or(1) - 1;
    // Only the start of the text can be skipped, so a place after the end finds nothing.
    let start = match start {
        0 => Some(0),
        _ => match text.char_indices().nth(start) {
            Some((at, _)) => Some(at),
            None => (text.chars().count() == start).then_some(text.len()),
        },
    };
    let mut places = Places { text, next: start };
    with_pattern(pattern, options, |pattern| {
        let part = |(start, end): Place| Value::Text(text[start..end].into());
        // Without groups, the whole match stands for one.
        let groups = |pattern: &mut Pattern, place| match pattern.groups {
            0 => Ok(vec![Some(place)]),
            _ => pattern.groups(text, place),
        };
        let texts = |pattern: &mut Pattern, place| {
            let groups = groups(pattern, place)?.into_iter();
            Value::array(groups.map(|g| g.map_or(Value::Null, part)).collect())
        };
        match function {
            Pure::RegexLike => Ok(Value::Bool(pattern.regex.is_match(text))),
            Pure::RegexCount => {
                let mut count = 0;
                while places.next(pattern)?.is_some() {
                    count += 1;
                }
                Ok(Value::Int(count))
            }
            Pure::RegexMatch => match places.next(pattern)? {
                Some(place) => texts(pattern, place),
                None => Ok(Value::Null),
            },
            Pure::RegexMatches => {
                let mut rows = List::default();
                while let Some(place) = places.next(pattern)? {
                    rows.push(texts(pattern, place)?)?;
                    if !is_global {
                        break;
                    }
                }
                Value::array(rows.items)
            }
            Pure::RegexSplit | Pure::RegexSplitRows => {
                let mut parts = List::default();
                // Matches without a length don't count at the ends of the text and after another match.
                let (mut last, mut start) = (0, 0);
                while let Some((from, to)) = places.next(pattern)? {
                    if from < text.len() && to > last {
                        parts.push(part((start, from)))?;
                        start = to;
                    }
                    last = to;
                }
                parts.push(part((start, text.len())))?;
                Value::array(parts.items)
            }
            Pure::RegexSubstringOf => {
                let Some(place) = places.next(pattern)? else {
                    return Ok(Value::Null);
                };
                let group = groups(pattern, place)?[0];
                Ok(group.map_or(Value::Null, part))
            }
            Pure::RegexSubstring | Pure::RegexInstr => {
                let is_place = function == Pure::RegexInstr;
                let nothing = if is_place { Value::Int(0) } else { Value::Null };
                let mut found = None;
                for _ in 0..number(1).unwrap_or(1) {
                    found = places.next(pattern)?;
                    if found.is_none() {
                        return Ok(nothing);
                    }
                }
                let group = match number(if is_place { 3 } else { 2 }).unwrap_or(0) {
                    0 => found,
                    n => {
                        let place = found.expect("it was found");
                        let groups = groups(pattern, place)?;
                        groups.get(n - 1).copied().flatten()
                    }
                };
                Ok(match group {
                    None => nothing,
                    Some(place) if !is_place => part(place),
                    Some((start, end)) => {
                        let at = if number(2) == Some(1) { end } else { start };
                        Value::Int(text[..at].chars().count() as i64 + 1)
                    }
                })
            }
            Pure::RegexReplace => {
                let which = number(1).unwrap_or(if is_global { 0 } else { 1 });
                let new = Replacement::new(new);
                let mut result = String::new();
                let (mut done, mut count) = (0, 0);
                while let Some(place) = places.next(pattern)? {
                    count += 1;
                    if which > 0 && which != count {
                        continue;
                    }
                    result.push_str(&text[done..place.0]);
                    let groups = match new.has_groups() {
                        true => pattern.groups(text, place)?,
                        false => Vec::new(),
                    };
                    new.write(text, place, &groups, &mut result);
                    check_text_len(result.len())?;
                    done = place.1;
                    if which > 0 {
                        break;
                    }
                }
                result.push_str(&text[done..]);
                check_text_len(result.len())?;
                Ok(Value::Text(result))
            }
            _ => unreachable!("{function:?} has no regular expression"),
        }
    })
}

/// Reads the letters of a function. Also returns whether it is about all matches.
fn read_options(function: Pure, letters: &str) -> Result<(Options, bool), SqlError> {
    let mut options = Options::default();
    let mut is_global = false;
    for letter in letters.chars() {
        if letter == 'g' {
            is_global = true;
        } else if !options.set(letter)? {
            let message = format!("invalid regular expression option: \"{letter}\"");
            let error = SqlError::new(code::INVALID_PARAMETER, message);
            return Err(match function {
                Pure::RegexReplace if letter.is_ascii_digit() => error.hint(
                    "If you meant to use regexp_replace() with a start parameter, cast the fourth argument to integer explicitly.",
                ),
                _ => error,
            });
        }
    }
    let name = match function {
        Pure::RegexMatches | Pure::RegexReplace => return Ok((options, is_global)),
        Pure::RegexLike => "regexp_like",
        Pure::RegexCount => "regexp_count",
        Pure::RegexInstr => "regexp_instr",
        Pure::RegexMatch => "regexp_match",
        Pure::RegexSplit => "regexp_split_to_array",
        Pure::RegexSplitRows => "regexp_split_to_table",
        _ => "regexp_substr",
    };
    if is_global {
        let message = format!("{name}() does not support the \"global\" option");
        let error = SqlError::new(code::INVALID_PARAMETER, message);
        return Err(match function {
            Pure::RegexMatch => error.hint("Use the regexp_matches function instead."),
            _ => error,
        });
    }
    Ok((options, false))
}

/// The items of an array, which is refused before it takes too much memory.
#[derive(Default)]
struct List {
    items: Vec<Value>,
    size: usize,
}

impl List {
    fn push(&mut self, item: Value) -> Result<(), SqlError> {
        self.size += size_of_values(std::slice::from_ref(&item));
        self.items.push(item);
        check_array_size(self.size)
    }
}

/// The matches in a text, one after the other.
struct Places<'a> {
    text: &'a str,
    /// Where the next one can start.
    next: Option<usize>,
}

impl Places<'_> {
    fn next(&mut self, pattern: &mut Pattern) -> Result<Option<Place>, SqlError> {
        let Some(from) = self.next else {
            return Ok(None);
        };
        let found = pattern.find(self.text, from)?;
        self.next = found.and_then(|(start, end)| match start == end {
            false => Some(end),
            // The same one would be found again.
            true => {
                let skipped = self.text[end..].chars().next()?;
                Some(end + skipped.len_utf8())
            }
        });
        Ok(found)
    }
}

/// What takes the place of a match.
struct Replacement<'a>(Vec<New<'a>>);

enum New<'a> {
    Text(&'a str),
    /// `\&`
    Match,
    /// `\1` is 0.
    Group(usize),
}

impl<'a> Replacement<'a> {
    fn new(mut text: &'a str) -> Self {
        let mut parts = Vec::new();
        while let Some(at) = text.find('\\') {
            parts.push(New::Text(&text[..at]));
            let after = &text[at + 1..];
            let (part, len) = match after.as_bytes().first() {
                Some(n @ b'1'..=b'9') => (New::Group(usize::from(n - b'1')), 1),
                Some(b'&') => (New::Match, 1),
                Some(b'\\') => (New::Text("\\"), 1),
                // Then it means itself.
                _ => (New::Text("\\"), 0),
            };
            parts.push(part);
            text = &after[len..];
        }
        parts.push(New::Text(text));
        Self(parts)
    }

    fn has_groups(&self) -> bool {
        self.0.iter().any(|part| matches!(part, New::Group(_)))
    }

    fn write(&self, text: &str, place: Place, groups: &[Option<Place>], result: &mut String) {
        for part in &self.0 {
            let place = match part {
                New::Text(text) => {
                    result.push_str(text);
                    continue;
                }
                New::Match => Some(place),
                New::Group(index) => groups.get(*index).copied().flatten(),
            };
            if let Some((start, end)) = place {
                result.push_str(&text[start..end]);
            }
        }
    }
}
