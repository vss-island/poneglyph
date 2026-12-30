//! Regular expressions, for the operator `~` and functions such as `regexp_replace`.
//!
//! Those of Postgres are translated into the ones of the `regex` crate, which never go back in the text. What means
//! something else there, or doesn't exist, is refused. Postgres also has rules of its own for how much a part matches,
//! which [`tree`] follows.

mod call;
mod tree;

use std::cell::RefCell;
use std::iter::Peekable;
use std::str::Chars;

use regex::{Regex, RegexBuilder};

pub(super) use call::call;
use tree::{Node, Traits, Work};

use super::error::{SqlError, code};

/// The most memory that one takes. Something like `^\w{1,100}$` needs several MiB, because so many characters are letters.
const MAX_SIZE: usize = 10 << 20;

/// The highest number in `{…}`, as in Postgres.
const MAX_REPEAT: u32 = 255;

/// How deep parentheses can be in each other.
const MAX_DEPTH: usize = 200;

/// How many a thread keeps, because a query mostly has the same ones for all rows.
const MAX_KEPT: usize = 8;

/// The most memory that the automata of one can have if it is kept.
const MAX_KEPT_SIZE: usize = 16 << 20;

/// The letters after a regular expression, such as the `g` and `i` of `regexp_replace(a, b, c, 'gi')`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Options {
    ignore_case: bool,
    /// Whether `^` and `$` are also found where lines start and end.
    has_lines: bool,
    /// Whether `.` and `[^a]` leave out the end of a line.
    stays_in_line: bool,
    /// Whether every character means itself.
    is_literal: bool,
}

impl Options {
    /// Changes what a letter stands for. Returns whether there is such a letter.
    fn set(&mut self, letter: char) -> Result<bool, SqlError> {
        match letter {
            'i' => self.ignore_case = true,
            'c' => self.ignore_case = false,
            'm' | 'n' => (self.has_lines, self.stays_in_line) = (true, true),
            's' => (self.has_lines, self.stays_in_line) = (false, false),
            'p' => (self.has_lines, self.stays_in_line) = (false, true),
            'w' => (self.has_lines, self.stays_in_line) = (true, false),
            'q' => self.is_literal = true,
            // Without comments, which is always so here.
            't' => {}
            'b' | 'e' | 'x' => return Err(unsupported(&format!("the option {letter}"))),
            _ => return Ok(false),
        }
        Ok(true)
    }
}

/// A regular expression that is ready to be looked for.
struct Pattern {
    text: String,
    options: Options,
    /// Finds where the first match starts.
    regex: Regex,
    tree: Node,
    /// How many parts in parentheses it has.
    groups: usize,
    /// For the text that it is looked for in.
    work: Work,
}

/// Where something was found.
type Place = (usize, usize);

impl Pattern {
    fn new(text: &str, options: Options) -> Result<Self, SqlError> {
        let mut parser = Parser::new(text, options)?;
        let mut tree = parser.alternatives()?;
        if parser.chars.next().is_some() {
            return Err(invalid("parentheses () not balanced"));
        }
        if parser.options.ignore_case {
            tree.ignore_case();
        }
        let regex = RegexBuilder::new(tree.text())
            .case_insensitive(parser.options.ignore_case)
            .dot_matches_new_line(true)
            .size_limit(MAX_SIZE)
            .build();
        let regex = regex.map_err(|e| match e {
            regex::Error::CompiledTooBig(_) => too_complex(),
            e => {
                // The rest shows the pattern.
                let message = e.to_string();
                let reason = message.lines().last().unwrap_or_default();
                invalid(reason.trim_start_matches("error: "))
            }
        })?;
        Ok(Self {
            text: text.into(),
            options,
            regex,
            tree,
            groups: parser.groups,
            work: Work::new(),
        })
    }

    /// The first match from there on.
    fn find(&mut self, text: &str, from: usize) -> Result<Option<Place>, SqlError> {
        let Some(found) = self.regex.find_at(text, from) else {
            return Ok(None);
        };
        let end = self.tree.end_from(text, found.start(), &mut self.work)?;
        Ok(Some((found.start(), end)))
    }

    /// What the parts in parentheses are in a match.
    fn groups(&mut self, text: &str, place: Place) -> Result<Vec<Option<Place>>, SqlError> {
        let mut groups = vec![None; self.groups];
        if self.groups > 0 {
            self.tree.divide(text, place, &mut groups, &mut self.work)?;
        }
        Ok(groups)
    }
}

/// Does something with a regular expression, which stays ready for the next row.
fn with_pattern<T>(
    pattern: &str,
    options: Options,
    act: impl FnOnce(&mut Pattern) -> Result<T, SqlError>,
) -> Result<T, SqlError> {
    thread_local! {
        /// The last one is the one that was used last.
        static KEPT: RefCell<Vec<Pattern>> = const { RefCell::new(Vec::new()) };
    }
    KEPT.with_borrow_mut(|kept| {
        let known = kept
            .iter()
            .rposition(|p| p.text == pattern && p.options == options);
        let pattern = match known {
            Some(index) => kept.remove(index),
            None => Pattern::new(pattern, options)?,
        };
        if kept.len() == MAX_KEPT {
            kept.remove(0);
        }
        kept.push(pattern);
        let pattern = kept.last_mut().expect("it was just added");
        pattern.work.start_again();
        let result = act(pattern);
        if pattern.work.memory() > MAX_KEPT_SIZE {
            kept.pop();
        }
        result
    })
}

/// Whether a part of the text matches a regular expression.
pub(super) fn matches(text: &str, pattern: &str, ignore_case: bool) -> Result<bool, SqlError> {
    let options = Options {
        ignore_case,
        ..Options::default()
    };
    with_pattern(pattern, options, |p| Ok(p.regex.is_match(text)))
}

fn too_complex() -> SqlError {
    invalid("it is too complex")
}

fn invalid(what: &str) -> SqlError {
    SqlError::new(
        code::INVALID_REGEX,
        format!("invalid regular expression: {what}"),
    )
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
    options: Options,
    result: &mut String,
) -> Result<(), SqlError> {
    let no_end = || invalid("[ without ]");
    result.push('[');
    let is_not = chars.next_if_eq(&'^').is_some();
    if is_not {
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
                let class = class(&name, options.ignore_case);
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
    if is_not && options.stays_in_line {
        push_char(result, '\n');
    }
    result.push(']');
    Ok(())
}

/// How often something comes, such as `*` or `{2,3}?`.
#[derive(Clone, Copy, Debug)]
struct Times {
    min: u32,
    max: Option<u32>,
    /// Whether it takes as much as it can. `None` for `{2}`.
    is_greedy: Option<bool>,
}

impl Times {
    const ONCE: Self = Self {
        min: 1,
        max: Some(1),
        is_greedy: None,
    };

    /// As it is written after what comes so often.
    fn text(self) -> String {
        match (self.min, self.max) {
            (1, Some(1)) => String::new(),
            (0, None) => "*".into(),
            (1, None) => "+".into(),
            (0, Some(1)) => "?".into(),
            (min, None) => format!("{{{min},}}"),
            (min, Some(max)) => format!("{{{min},{max}}}"),
        }
    }
}

/// Reads the rest of `{2}`, `{2,}` or `{2,3}` after the first brace.
fn repetition(chars: &mut Peekable<Chars>) -> Result<Times, SqlError> {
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
    let min = number(chars)?.ok_or_else(wrong)?;
    let mut times = Times {
        min,
        max: Some(min),
        is_greedy: None,
    };
    if chars.next_if_eq(&',').is_some() {
        times.max = number(chars)?;
        times.is_greedy = Some(true);
    }
    if chars.next() != Some('}') || times.max.is_some_and(|max| max < min) {
        return Err(wrong());
    }
    Ok(times)
}

/// A part of a regular expression between two `|`.
enum Piece {
    /// Something without a length, such as `^`.
    Edge(&'static str),
    Atom {
        node: Node,
        is_group: bool,
        times: Times,
    },
}

/// Reads a regular expression of Postgres.
struct Parser<'a> {
    chars: Peekable<Chars<'a>>,
    options: Options,
    groups: usize,
    depth: usize,
    /// The length of all texts that were made for its parts.
    written: usize,
}

impl<'a> Parser<'a> {
    fn new(pattern: &'a str, options: Options) -> Result<Self, SqlError> {
        let mut parser = Self {
            chars: pattern.chars().peekable(),
            options,
            groups: 0,
            depth: 0,
            written: 0,
        };
        if options.is_literal {
            if options.has_lines || options.stays_in_line {
                return Err(invalid("invalid argument to regex function"));
            }
            return Ok(parser);
        }
        if pattern.starts_with("***") {
            return Err(unsupported("***"));
        }
        // Options can also come first, such as in `(?i)abc`.
        if let Some(rest) = pattern.strip_prefix("(?")
            && rest.starts_with(|c: char| c.is_ascii_alphabetic())
        {
            let (letters, rest) = rest
                .split_once(')')
                .ok_or_else(|| invalid("invalid embedded option"))?;
            for letter in letters.chars() {
                if letter == 'q' {
                    return Err(unsupported("(?q)"));
                }
                if !parser.options.set(letter)? {
                    return Err(invalid("invalid embedded option"));
                }
            }
            parser.chars = rest.chars().peekable();
        }
        Ok(parser)
    }

    /// Reads up to a `)` or the end.
    fn alternatives(&mut self) -> Result<Node, SqlError> {
        if self.options.is_literal {
            let mut text = String::new();
            self.chars.by_ref().for_each(|c| push_char(&mut text, c));
            return Ok(Node::plain(text, Traits::default()));
        }
        let mut branches = Vec::new();
        loop {
            let pieces = self.pieces()?;
            let branch = Node::of_pieces(pieces)?;
            self.written += branch.size();
            if self.written > MAX_SIZE {
                return Err(too_complex());
            }
            branches.push(branch);
            if self.chars.next_if_eq(&'|').is_none() {
                break;
            }
        }
        Ok(Node::one_of(branches))
    }

    /// Reads up to the next `|` or `)`.
    fn pieces(&mut self) -> Result<Vec<Piece>, SqlError> {
        let mut pieces = Vec::new();
        while let Some(c) = self.chars.next_if(|c| !matches!(c, '|' | ')')) {
            let has_number = self.chars.peek().is_some_and(char::is_ascii_digit);
            // Without a number, a brace means itself.
            if matches!(c, '*' | '+' | '?') || c == '{' && has_number {
                return Err(invalid(&format!("nothing to repeat before {c}")));
            }
            let mut text = String::new();
            let mut group = None;
            match c {
                '^' | '$' => {
                    pieces.push(Piece::Edge(match (c, self.options.has_lines) {
                        ('^', false) => r"\A",
                        ('^', true) => "(?m:^)",
                        (_, false) => r"\z",
                        (_, true) => "(?m:$)",
                    }));
                    continue;
                }
                '\\' => match self.chars.next() {
                    Some('A') => {
                        pieces.push(Piece::Edge(r"\A"));
                        continue;
                    }
                    Some('Z') => {
                        pieces.push(Piece::Edge(r"\z"));
                        continue;
                    }
                    c => match escape(c)? {
                        Item::Char(c) => push_char(&mut text, c),
                        Item::Class(class) => text = format!("[{class}]"),
                    },
                },
                '(' => group = Some(self.group()?),
                '[' => brackets(&mut self.chars, self.options, &mut text)?,
                '.' if self.options.stays_in_line => text.push_str(r"[^\n]"),
                '.' => text.push('.'),
                c => push_char(&mut text, c),
            }
            let (node, is_group) = match group {
                Some(group) => group,
                None => (Node::plain(text, Traits::default()), false),
            };
            let times = self.times()?;
            pieces.push(Piece::Atom {
                node,
                is_group,
                times,
            });
        }
        Ok(pieces)
    }

    /// Reads the rest of `(…)`. Also returns whether what it matches can be asked for.
    fn group(&mut self) -> Result<(Node, bool), SqlError> {
        let mut number = None;
        if self.chars.next_if_eq(&'?').is_some() {
            match self.chars.next() {
                Some(':') => {}
                Some(c) => return Err(unsupported(&format!("(?{c}"))),
                None => return Err(invalid("( without )")),
            }
        } else {
            number = Some(self.groups);
            self.groups += 1;
        }
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(too_complex());
        }
        let inner = self.alternatives()?;
        self.depth -= 1;
        if self.chars.next() != Some(')') {
            return Err(invalid("( without )"));
        }
        Ok((inner.in_group(number), number.is_some()))
    }

    /// Reads what says how often the last thing comes, if there is something.
    fn times(&mut self) -> Result<Times, SqlError> {
        let of = |min, max| Times {
            min,
            max,
            is_greedy: Some(true),
        };
        let mut times = match self.chars.peek() {
            Some('*') => of(0, None),
            Some('+') => of(1, None),
            Some('?') => of(0, Some(1)),
            Some('{') => {
                let mut after = self.chars.clone();
                after.next();
                if !after.peek().is_some_and(char::is_ascii_digit) {
                    return Ok(Times::ONCE);
                }
                self.chars.next();
                let mut times = repetition(&mut self.chars)?;
                let is_lazy = self.chars.next_if_eq(&'?').is_some();
                times.is_greedy = times.is_greedy.map(|_| !is_lazy);
                return self.after_times(times);
            }
            _ => return Ok(Times::ONCE),
        };
        self.chars.next();
        times.is_greedy = Some(self.chars.next_if_eq(&'?').is_none());
        self.after_times(times)
    }

    /// Two of them can't follow each other.
    fn after_times(&mut self, times: Times) -> Result<Times, SqlError> {
        match self.chars.peek() {
            Some(c @ ('*' | '+' | '?')) => Err(invalid(&format!("nothing to repeat before {c}"))),
            _ => Ok(times),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::functions::Pure;
    use super::super::value::Value;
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
            ("(?x)a", code::UNSUPPORTED),
            ("(?z)a", code::INVALID_REGEX),
            ("a)", code::INVALID_REGEX),
            ("[a--b]", code::UNSUPPORTED),
            ("[[.a.]]", code::UNSUPPORTED),
            ("***=a", code::UNSUPPORTED),
        ] {
            let e = matches("a", pattern, false).unwrap_err();
            assert_eq!(e.code, code, "{pattern}: {e}");
            assert!(!e.message.contains('\n'), "{e}");
        }
    }

    #[test]
    fn a_text_can_take_too_long() {
        let text = "a".repeat(100_000);
        let args = [&*text, "a(.*b)?", "", "g"].map(|text| Value::Text(text.into()));
        let e = call(Pure::RegexReplace, &args).unwrap_err();
        assert_eq!(e.code, code::TOO_LARGE, "{e}");
        let args = [&*text, "(a|a*b)*", "\\1", "g"].map(|text| Value::Text(text.into()));
        let e = call(Pure::RegexReplace, &args).unwrap_err();
        assert_eq!(e.code, code::TOO_LARGE, "{e}");
    }

    /// Each byte needs a new state here, which takes much longer than to look at the byte.
    #[test]
    fn slow_bytes_count_for_more() {
        let mut rng = 1_u64;
        let text = std::iter::repeat_with(|| {
            rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            char::from(b"0123456789abcdef"[(rng >> 60) as usize])
        });
        let text: String = text.take(30_000).collect();
        let pattern = "[0-9a-f]*[0-7].{200}x|.";
        let args = [&*text, pattern].map(|text| Value::Text(text.into()));
        let set = |p: &mut Pattern| {
            p.work.max_time = std::time::Duration::from_millis(500);
            Ok(())
        };
        with_pattern(pattern, Options::default(), set).unwrap();
        let e = call(Pure::RegexCount, &args).unwrap_err();
        assert_eq!(e.code, code::TOO_LARGE, "{e}");
    }

    #[test]
    fn large_automata_are_not_kept() {
        let text = "abcde".repeat(40);
        let find = |pattern: &str| {
            let args = [&*text, pattern].map(|text| Value::Text(text.into()));
            let found = call(Pure::RegexMatch, &args);
            let memory = with_pattern(pattern, Options::default(), |p| Ok(p.work.memory()));
            (found, memory.unwrap())
        };
        let letter = |c: &str| Value::array(vec![Value::Text(c.into())]);
        let (found, memory) = find(r"(\w){0,100}");
        assert_eq!((found, memory), (letter("e"), 0));
        let (found, memory) = find(r"(\w)\w*");
        assert_eq!(found, letter("a"));
        assert!((1..MAX_KEPT_SIZE).contains(&memory), "{memory}");
        // Every group is nearly as large as all of it.
        let nested = format!("{}\\w{{40}}{}", "(".repeat(100), ")\\w".repeat(100));
        let (found, memory) = find(&nested);
        assert_eq!(found.unwrap_err().code, code::INVALID_REGEX);
        assert_eq!(memory, 0);
    }

    #[test]
    fn large_expressions_are_refused() {
        for pattern in ["(".repeat(100_000), "(a)".repeat(10_000)] {
            let e = matches("a", &pattern, false).unwrap_err();
            assert_eq!(e.code, code::INVALID_REGEX, "{e}");
        }
        assert_eq!(matches("aaa", &"(a)".repeat(500), false), Ok(false));
    }
}
