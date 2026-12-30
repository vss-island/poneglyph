//! JSON as text. A `json` keeps the text that it was given. A [`Jsonb`] has one form for each value, so that a member of an
//! object is found without reading all of it, and equal values are equal.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt::Write as _;
use std::hash::{Hash, Hasher};

use bigdecimal::BigDecimal;

use super::error::{SqlError, code};
use super::expr::check_text_len;
use super::value::{Type, Value};

/// How deep objects and arrays can be within others. More could need too much of the stack.
const MAX_DEPTH: usize = 500;

/// Its text has one space after each comma and colon. The members of objects are sorted by the length of their names, and
/// then by the names, and no name is there twice.
#[derive(Clone, Debug)]
pub struct Jsonb(String);

/// A JSON value that is taken apart.
#[derive(Clone, Debug)]
enum Tree {
    /// A number, a literal or a text in quotes, as it is written in the end.
    Scalar(String),
    Array(Vec<Tree>),
    /// The names are without quotes.
    Object(Vec<(String, Tree)>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Null,
    Text,
    Number,
    Bool,
    Array,
    Object,
}

impl Kind {
    fn of(json: &str) -> Self {
        match json.as_bytes().first() {
            Some(b'{') => Self::Object,
            Some(b'[') => Self::Array,
            Some(b'"') => Self::Text,
            Some(b't' | b'f') => Self::Bool,
            Some(b'n') => Self::Null,
            _ => Self::Number,
        }
    }

    fn is_scalar(self) -> bool {
        !matches!(self, Self::Array | Self::Object)
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Text => "string",
            Self::Number => "number",
            Self::Bool => "boolean",
            Self::Array => "array",
            Self::Object => "object",
        }
    }
}

fn invalid() -> SqlError {
    SqlError::new(code::INVALID_TEXT, "invalid input syntax for type json")
}

fn refuse(message: impl Into<String>) -> SqlError {
    SqlError::new(code::INVALID_PARAMETER, message)
}

/// Reads JSON text that can have mistakes.
struct Reader<'a> {
    text: &'a str,
    at: usize,
    /// Whether texts and numbers are looked at more closely, as for `jsonb`.
    is_strict: bool,
    /// How long all numbers are together. `1e100000` is short, but is written with all of its digits.
    digits: usize,
}

impl<'a> Reader<'a> {
    fn read(text: &'a str, is_strict: bool) -> Result<Tree, SqlError> {
        let mut reader = Self {
            text,
            at: 0,
            is_strict,
            digits: 0,
        };
        let tree = reader.value(0)?;
        match reader.next() {
            None => Ok(tree),
            Some(_) => Err(invalid()),
        }
    }

    /// The next byte that isn't a space.
    fn next(&mut self) -> Option<u8> {
        self.at = skip_space(self.text, self.at);
        self.text.as_bytes().get(self.at).copied()
    }

    fn take(&mut self, byte: u8) -> bool {
        let is_there = self.next() == Some(byte);
        self.at += usize::from(is_there);
        is_there
    }

    fn value(&mut self, depth: usize) -> Result<Tree, SqlError> {
        if depth == MAX_DEPTH && matches!(self.next(), Some(b'{' | b'[')) {
            return Err(too_deep());
        }
        match self.next().ok_or_else(invalid)? {
            b'{' => {
                self.at += 1;
                let mut members = Vec::new();
                if self.take(b'}') {
                    return Ok(Tree::Object(members));
                }
                loop {
                    if self.next() != Some(b'"') {
                        return Err(invalid());
                    }
                    let name = self.quoted()?;
                    if !self.take(b':') {
                        return Err(invalid());
                    }
                    let value = self.value(depth + 1)?;
                    members.push((name, value));
                    if !self.take(b',') {
                        break;
                    }
                }
                let end = self.take(b'}').then_some(Tree::Object(members));
                end.ok_or_else(invalid)
            }
            b'[' => {
                self.at += 1;
                let mut items = Vec::new();
                if self.take(b']') {
                    return Ok(Tree::Array(items));
                }
                loop {
                    items.push(self.value(depth + 1)?);
                    if !self.take(b',') {
                        break;
                    }
                }
                let end = self.take(b']').then_some(Tree::Array(items));
                end.ok_or_else(invalid)
            }
            b'"' => {
                let text = self.quoted()?;
                Ok(Tree::Scalar(match self.is_strict {
                    true => quoted(&text),
                    false => String::new(),
                }))
            }
            _ => self.word(),
        }
    }

    /// Reads a text in quotes. If this isn't strict, only its form is looked at.
    fn quoted(&mut self) -> Result<String, SqlError> {
        let start = self.at;
        let bytes = self.text.as_bytes();
        let mut at = start + 1;
        loop {
            match bytes.get(at).ok_or_else(invalid)? {
                b'"' => break,
                b'\\' => match bytes.get(at + 1).ok_or_else(invalid)? {
                    b'u' => {
                        let digits = bytes.get(at + 2..at + 6).ok_or_else(invalid)?;
                        if !digits.iter().all(u8::is_ascii_hexdigit) {
                            return Err(invalid());
                        }
                        at += 6;
                    }
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => at += 2,
                    _ => return Err(invalid()),
                },
                0..0x20 => return Err(invalid()),
                _ => at += 1,
            }
        }
        self.at = at + 1;
        match self.is_strict {
            true => Ok(unquoted(&self.text[start..self.at])?.into()),
            false => Ok(String::new()),
        }
    }

    fn word(&mut self) -> Result<Tree, SqlError> {
        let rest = &self.text[self.at..];
        let is_end = |c: char| c.is_ascii_whitespace() || matches!(c, ',' | ']' | '}' | ':');
        let word = &rest[..rest.find(is_end).unwrap_or(rest.len())];
        if !matches!(word, "true" | "false" | "null") {
            if !is_number(word) {
                return Err(invalid());
            }
            if self.is_strict {
                let number = Value::parse(word, Type::Numeric)?.to_string();
                self.at += word.len();
                self.digits += number.len();
                check_text_len(self.digits)?;
                return Ok(Tree::Scalar(number));
            }
        }
        self.at += word.len();
        Ok(Tree::Scalar(word.into()))
    }
}

/// Whether JSON allows the number, which can't be `01`, `+1` or `1.`.
fn is_number(word: &str) -> bool {
    fn digits(text: &str) -> &str {
        text.trim_start_matches(|c: char| c.is_ascii_digit())
    }
    let whole = word.strip_prefix('-').unwrap_or(word);
    let mut rest = match whole.strip_prefix('0') {
        Some(rest) => rest,
        None => digits(whole),
    };
    if rest.len() == whole.len() {
        return false;
    }
    if let Some(fraction) = rest.strip_prefix('.') {
        rest = digits(fraction);
        if rest.len() == fraction.len() {
            return false;
        }
    }
    if let Some(exponent) = rest.strip_prefix(['e', 'E']) {
        let exponent = exponent.strip_prefix(['-', '+']).unwrap_or(exponent);
        rest = digits(exponent);
        if rest.len() == exponent.len() {
            return false;
        }
    }
    rest.is_empty()
}

/// Checks the text of a `json`.
pub(super) fn check(text: &str) -> Result<(), SqlError> {
    check_text_len(text.len())?;
    Reader::read(text, false).map(|_| ())
}

/// Writes a text in quotes.
pub(super) fn quoted(text: &str) -> String {
    let mut json = String::with_capacity(text.len() + 2);
    json.push('"');
    for c in text.chars() {
        match c {
            '"' | '\\' => json.extend(['\\', c]),
            '\n' => json += "\\n",
            '\r' => json += "\\r",
            '\t' => json += "\\t",
            '\u{8}' => json += "\\b",
            '\u{c}' => json += "\\f",
            c if c < ' ' => json += &format!("\\u{:04x}", c as u32),
            c => json.push(c),
        }
    }
    json + "\""
}

/// Reads a text in quotes whose form is right.
fn unquoted(json: &str) -> Result<Cow<'_, str>, SqlError> {
    let inner = &json[1..json.len() - 1];
    if !inner.contains('\\') {
        return Ok(inner.into());
    }
    let mut text = String::with_capacity(inner.len());
    let mut rest = inner;
    while let Some(at) = rest.find('\\') {
        text += &rest[..at];
        let c = rest.as_bytes()[at + 1];
        rest = &rest[at + 2..];
        text.push(match c {
            b'b' => '\u{8}',
            b'f' => '\u{c}',
            b'n' => '\n',
            b'r' => '\r',
            b't' => '\t',
            b'u' => {
                let mut unit = || {
                    let (digits, after) = rest.split_at_checked(4)?;
                    rest = after;
                    u16::from_str_radix(digits, 16).ok()
                };
                let first = unit().ok_or_else(invalid)?;
                if first == 0 {
                    let message = "unsupported Unicode escape sequence";
                    return Err(SqlError::new("22P05", message));
                }
                let mut units = vec![first];
                // Characters that need more than 16 bits are written as two.
                if (0xd800..0xdc00).contains(&first) {
                    rest = rest.strip_prefix("\\u").ok_or_else(invalid)?;
                    let (digits, after) = rest.split_at_checked(4).ok_or_else(invalid)?;
                    rest = after;
                    units.push(u16::from_str_radix(digits, 16).map_err(|_| invalid())?);
                }
                let mut read = char::decode_utf16(units);
                read.next().and_then(Result::ok).ok_or_else(invalid)?
            }
            c => c.into(),
        });
    }
    text += rest;
    Ok(text.into())
}

fn skip_space(json: &str, from: usize) -> usize {
    let is_space = |b: &u8| matches!(b, b' ' | b'\t' | b'\n' | b'\r');
    let spaces = json.as_bytes()[from..].iter().take_while(|b| is_space(b));
    from + spaces.count()
}

fn too_deep() -> SqlError {
    let message = format!("JSON can't be nested deeper than {MAX_DEPTH} levels");
    SqlError::new(code::TOO_COMPLEX, message)
}

/// Refuses JSON that is put together of values that are not too deep themselves. Otherwise, a function that calls
/// itself for each level could run out of stack.
pub(super) fn check_depth(json: &str) -> Result<(), SqlError> {
    let bytes = json.as_bytes();
    let (mut depth, mut at) = (0, 0);
    while let Some(b) = bytes.get(at) {
        match b {
            b'"' => {
                at += 1;
                while bytes[at] != b'"' {
                    at += if bytes[at] == b'\\' { 2 } else { 1 };
                }
            }
            b'{' | b'[' if depth == MAX_DEPTH => return Err(too_deep()),
            b'{' | b'[' => depth += 1,
            b'}' | b']' => depth -= 1,
            _ => {}
        }
        at += 1;
    }
    Ok(())
}

/// Where the value that begins here ends. The text has no mistakes.
fn end_of(json: &str, from: usize) -> usize {
    let bytes = json.as_bytes();
    let mut depth = 0;
    let mut at = from;
    while let Some(b) = bytes.get(at) {
        match b {
            b'"' => {
                at += 1;
                while bytes[at] != b'"' {
                    at += if bytes[at] == b'\\' { 2 } else { 1 };
                }
                at += 1;
            }
            b'{' | b'[' => {
                depth += 1;
                at += 1;
                continue;
            }
            b'}' | b']' => {
                depth -= 1;
                at += 1;
            }
            _ if depth > 0 => {
                at += 1;
                continue;
            }
            _ => {
                let rest = bytes[at..].iter();
                return at + rest.take_while(|b| !b" \t\n\r,]}".contains(b)).count();
            }
        }
        if depth == 0 {
            break;
        }
    }
    at
}

/// The items of an array or the members of an object, which are their names in quotes and their values.
struct Parts<'a> {
    json: &'a str,
    at: usize,
    has_names: bool,
}

impl<'a> Parts<'a> {
    /// `json` is an array or an object.
    fn of(json: &'a str) -> Self {
        Self {
            json,
            at: 1,
            has_names: json.starts_with('{'),
        }
    }

    fn part(&mut self) -> &'a str {
        let start = skip_space(self.json, self.at);
        let end = end_of(self.json, start);
        self.at = skip_space(self.json, end);
        &self.json[start..end]
    }
}

impl<'a> Iterator for Parts<'a> {
    type Item = (&'a str, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        self.at = skip_space(self.json, self.at);
        if matches!(self.json.as_bytes()[self.at], b']' | b'}') {
            return None;
        }
        let name = match self.has_names {
            true => {
                let name = self.part();
                self.at += 1; // The colon
                name
            }
            false => "",
        };
        let value = self.part();
        if self.json.as_bytes()[self.at] == b',' {
            self.at += 1;
        }
        Some((name, value))
    }
}

/// The order of names in a [`Jsonb`].
fn order_names(a: &str, b: &str) -> Ordering {
    a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}

impl Tree {
    /// Reads JSON without mistakes, whose texts are all right.
    fn of(json: &str) -> Result<Self, SqlError> {
        Ok(match Kind::of(json) {
            Kind::Array => {
                let items = Parts::of(json).map(|(_, value)| Self::of(value));
                Self::Array(items.collect::<Result<_, _>>()?)
            }
            Kind::Object => {
                let members = Parts::of(json)
                    .map(|(name, value)| Ok((unquoted(name)?.into_owned(), Self::of(value)?)));
                Self::Object(members.collect::<Result<_, SqlError>>()?)
            }
            _ => Self::Scalar(json.into()),
        })
    }

    /// Sorts the members of all objects, and keeps the last one of each name.
    fn sort(&mut self) {
        match self {
            Self::Scalar(_) => {}
            Self::Array(items) => items.iter_mut().for_each(Self::sort),
            Self::Object(members) => {
                members.iter_mut().for_each(|(_, value)| value.sort());
                members.reverse();
                members.sort_by(|(a, _), (b, _)| order_names(a, b));
                members.dedup_by(|(b, _), (a, _)| a == b);
            }
        }
    }

    fn write(&self, comma: &str, colon: &str, out: &mut String) {
        match self {
            Self::Scalar(json) => out.push_str(json),
            Self::Array(items) => {
                out.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push_str(comma);
                    }
                    item.write(comma, colon, out);
                }
                out.push(']');
            }
            Self::Object(members) => {
                out.push('{');
                for (index, (name, value)) in members.iter().enumerate() {
                    if index > 0 {
                        out.push_str(comma);
                    }
                    out.push_str(&quoted(name));
                    out.push_str(colon);
                    value.write(comma, colon, out);
                }
                out.push('}');
            }
        }
    }

    /// The spaces can be much longer than the rest, so this stops when it gets too long.
    fn write_pretty(&self, depth: usize, out: &mut String) -> Result<(), SqlError> {
        let line = |depth: usize, out: &mut String| {
            let _ = write!(out, "\n{:1$}", "", depth * 4);
        };
        let (open, close) = match self {
            Self::Scalar(json) => {
                out.push_str(json);
                return check_text_len(out.len());
            }
            Self::Array(_) => ('[', ']'),
            Self::Object(_) => ('{', '}'),
        };
        out.push(open);
        let mut is_first = true;
        let mut begin = |out: &mut String| {
            if !std::mem::take(&mut is_first) {
                out.push(',');
            }
            line(depth + 1, out);
        };
        match self {
            Self::Scalar(_) => {}
            Self::Array(items) => {
                for item in items {
                    begin(out);
                    item.write_pretty(depth + 1, out)?;
                }
            }
            Self::Object(members) => {
                for (name, value) in members {
                    begin(out);
                    let _ = write!(out, "{}: ", quoted(name));
                    value.write_pretty(depth + 1, out)?;
                }
            }
        }
        line(depth, out);
        out.push(close);
        check_text_len(out.len())
    }

    fn without_nulls(self) -> Self {
        match self {
            Self::Scalar(_) => self,
            Self::Array(items) => Self::Array(items.into_iter().map(Self::without_nulls).collect()),
            Self::Object(members) => {
                let is_null = |tree: &Self| matches!(tree, Self::Scalar(json) if json == "null");
                let kept = members.into_iter().filter(|(_, value)| !is_null(value));
                let kept = kept.map(|(name, value)| (name, value.without_nulls()));
                Self::Object(kept.collect())
            }
        }
    }

    /// Writes all texts with as few escapes as possible.
    fn respell(&mut self) -> Result<(), SqlError> {
        match self {
            Self::Scalar(json) if json.starts_with('"') => *json = quoted(&unquoted(json)?),
            Self::Scalar(_) => {}
            Self::Array(items) => items.iter_mut().try_for_each(Self::respell)?,
            Self::Object(members) => members.iter_mut().try_for_each(|(_, v)| v.respell())?,
        }
        Ok(())
    }

    /// The items if this is put together with another value, and that isn't also an object.
    fn into_items(self) -> Vec<Self> {
        match self {
            Self::Array(items) => items,
            other => vec![other],
        }
    }

    /// A value with everything around it that a path to it needs: arrays for numbers and objects for names.
    /// `missing` is how many nulls the caller will add itself, because all of them have to fit into one text.
    fn around(path: &[Value], new: &Self, missing: usize) -> Result<Self, SqlError> {
        let steps: Vec<_> = path
            .iter()
            .map(|step| match step {
                Value::Text(step) => (step, index_in(step)),
                _ => unreachable!("a path has only texts"),
            })
            .collect();
        let count = |index: i32| usize::try_from(index).unwrap_or(0);
        let nulls = steps.iter().filter_map(|(_, index)| index.map(count));
        let nulls = nulls.fold(missing, usize::saturating_add);
        // With a comma and a space.
        check_text_len(nulls.saturating_mul("null, ".len()))?;
        let mut tree = new.clone();
        for (step, index) in steps.into_iter().rev() {
            tree = match index {
                Some(index) => {
                    let mut items = Vec::new();
                    fill(&mut items, count(index));
                    items.push(tree);
                    Self::Array(items)
                }
                None => Self::Object(vec![(step.clone(), tree)]),
            };
        }
        Ok(tree)
    }

    /// Changes what is at a path. `level` is how many steps are done.
    fn change(&mut self, path: &[Value], level: usize, change: &Change) -> Result<(), SqlError> {
        let Value::Text(step) = &path[level] else {
            let message = format!("path element at position {} is null", level + 1);
            return Err(SqlError::new(code::NULL_NOT_ALLOWED, message));
        };
        let is_last = level + 1 == path.len();
        match self {
            Self::Scalar(_) => Ok(()),
            Self::Object(members) => {
                let found = members.iter().position(|(name, _)| name == step);
                match (found, change) {
                    (Some(index), Change::Put { .. })
                        if !is_last && matches!(members[index].1, Self::Scalar(_)) =>
                    {
                        Err(is_scalar())
                    }
                    (Some(index), _) if !is_last => {
                        members[index].1.change(path, level + 1, change)
                    }
                    (Some(index), Change::Delete) => {
                        members.remove(index);
                        Ok(())
                    }
                    (None, Change::Put { new }) => {
                        members.push((step.clone(), Self::around(&path[level + 1..], new, 0)?));
                        Ok(())
                    }
                    (Some(index), Change::Set { new, .. } | Change::Put { new }) => {
                        members[index].1 = new.clone();
                        Ok(())
                    }
                    (Some(_), Change::Insert { .. }) => Err(refuse("cannot replace existing key")
                        .hint("Try using the function jsonb_set to replace key value.")),
                    (None, Change::Set { new, is_new: true } | Change::Insert { new, .. })
                        if is_last =>
                    {
                        members.push((step.clone(), new.clone()));
                        Ok(())
                    }
                    (None, _) => Ok(()),
                }
            }
            Self::Array(items) => {
                let step = index_in(step).ok_or_else(|| {
                    let position = level + 1;
                    let message = format!(
                        "path element at position {position} is not an integer: \"{step}\""
                    );
                    SqlError::new(code::INVALID_TEXT, message)
                })?;
                let count = items.len();
                // `None` is before the first one.
                let index = match step {
                    0.. => Some(step as usize),
                    _ => count.checked_sub(step.unsigned_abs() as usize),
                };
                let found = index.filter(|index| *index < count);
                match (found, change) {
                    (Some(index), Change::Put { .. })
                        if !is_last && matches!(items[index], Self::Scalar(_)) =>
                    {
                        Err(is_scalar())
                    }
                    (None, Change::Put { new }) => {
                        let Some(index) = index else {
                            let position = level + 1;
                            let message = format!(
                                "path element at position {position} is out of range: {step}"
                            );
                            return Err(refuse(message));
                        };
                        let new = Self::around(&path[level + 1..], new, index - count)?;
                        fill(items, index);
                        items.push(new);
                        Ok(())
                    }
                    (Some(index), _) if !is_last => items[index].change(path, level + 1, change),
                    (Some(index), Change::Delete) => {
                        items.remove(index);
                        Ok(())
                    }
                    (Some(index), Change::Set { new, .. } | Change::Put { new }) => {
                        items[index] = new.clone();
                        Ok(())
                    }
                    (Some(index), Change::Insert { new, is_after }) => {
                        items.insert(index + usize::from(*is_after), new.clone());
                        Ok(())
                    }
                    (None, Change::Set { new, is_new: true } | Change::Insert { new, .. })
                        if is_last =>
                    {
                        let end = if index.is_none() { 0 } else { count };
                        items.insert(end, new.clone());
                        Ok(())
                    }
                    (None, _) => Ok(()),
                }
            }
        }
    }
}

/// The place in an array that a step of a path stands for. As in Postgres, there can only be spaces before it.
fn index_in(step: &str) -> Option<i32> {
    step.trim_ascii_start().parse().ok()
}

/// Adds nulls to an array until it has so many items.
fn fill(items: &mut Vec<Tree>, count: usize) {
    items.resize_with(count, || Tree::Scalar("null".into()));
}

fn is_scalar() -> SqlError {
    refuse("cannot replace existing key")
        .hint("The path assumes key is a composite object, but it is a scalar value.")
}

/// What happens at a path.
enum Change {
    Delete,
    Set {
        new: Tree,
        is_new: bool,
    },
    Insert {
        new: Tree,
        is_after: bool,
    },
    /// Like `Set`, but it also adds what is missing on the way.
    Put {
        new: Tree,
    },
}

impl Jsonb {
    pub fn parse(text: &str) -> Result<Self, SqlError> {
        Self::from_tree(Reader::read(text, true)?)
    }

    /// The text of a value that is stored.
    pub(super) fn from_stored(text: &str) -> Self {
        Self(text.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn from_tree(mut tree: Tree) -> Result<Self, SqlError> {
        tree.sort();
        Self::from_sorted(&tree)
    }

    fn from_sorted(tree: &Tree) -> Result<Self, SqlError> {
        let mut text = String::new();
        tree.write(", ", ": ", &mut text);
        check_text_len(text.len())?;
        check_depth(&text)?;
        Ok(Self(text))
    }

    fn tree(&self) -> Result<Tree, SqlError> {
        Tree::of(&self.0)
    }

    pub(super) fn pretty(&self) -> Result<String, SqlError> {
        let mut text = String::new();
        self.tree()?.write_pretty(0, &mut text)?;
        Ok(text)
    }

    pub(super) fn without_nulls(&self) -> Result<Self, SqlError> {
        Self::from_sorted(&self.tree()?.without_nulls())
    }

    /// `||`
    pub(super) fn concat(&self, other: &Self) -> Result<Self, SqlError> {
        let both = match (self.tree()?, other.tree()?) {
            (Tree::Object(mut a), Tree::Object(b)) => {
                a.extend(b);
                Tree::Object(a)
            }
            (a, b) => {
                let mut items = a.into_items();
                items.extend(b.into_items());
                return Self::from_sorted(&Tree::Array(items));
            }
        };
        Self::from_tree(both)
    }

    /// Without the members of these names, or the items that are these texts.
    pub(super) fn without_names(&self, names: &[Value]) -> Result<Self, SqlError> {
        let has = |name: &str| {
            let mut names = names.iter();
            names.any(|known| matches!(known, Value::Text(known) if known == name))
        };
        let kept = match self.tree()? {
            Tree::Scalar(_) => return Err(refuse("cannot delete from scalar")),
            Tree::Object(mut members) => {
                members.retain(|(name, _)| !has(name));
                Tree::Object(members)
            }
            Tree::Array(items) => {
                let mut kept = Vec::new();
                for item in items {
                    let is_named = match &item {
                        Tree::Scalar(json) if json.starts_with('"') => has(&unquoted(json)?),
                        _ => false,
                    };
                    if !is_named {
                        kept.push(item);
                    }
                }
                Tree::Array(kept)
            }
        };
        Self::from_sorted(&kept)
    }

    pub(super) fn without_item(&self, index: i64) -> Result<Self, SqlError> {
        match self.tree()? {
            Tree::Scalar(_) => Err(refuse("cannot delete from scalar")),
            Tree::Object(_) => Err(refuse("cannot delete from object using integer index")),
            Tree::Array(mut items) => {
                if let Some(index) = place(index, items.len()) {
                    items.remove(index);
                }
                Self::from_sorted(&Tree::Array(items))
            }
        }
    }

    fn changed(&self, path: &[Value], change: &Change) -> Result<Self, SqlError> {
        if Kind::of(&self.0).is_scalar() {
            let what = match change {
                Change::Delete => "delete",
                _ => "set",
            };
            return Err(refuse(format!("cannot {what} path in scalar")));
        }
        // There is nothing to find in what is empty, not even with a wrong path.
        let can_add = !matches!(change, Change::Delete | Change::Set { is_new: false, .. });
        if path.is_empty() || !can_add && Parts::of(&self.0).next().is_none() {
            return Ok(self.clone());
        }
        let mut tree = self.tree()?;
        tree.change(path, 0, change)?;
        Self::from_tree(tree)
    }

    /// `#-`
    pub(super) fn without_path(&self, path: &[Value]) -> Result<Self, SqlError> {
        self.changed(path, &Change::Delete)
    }

    /// `jsonb_set`. Something new is only added with `is_new`.
    pub(super) fn with(&self, path: &[Value], new: &Self, is_new: bool) -> Result<Self, SqlError> {
        let new = new.tree()?;
        self.changed(path, &Change::Set { new, is_new })
    }

    /// `SET j['a'][1] = new`. The path has only texts.
    pub(super) fn with_put(&self, path: &[Value], new: &Self) -> Result<Self, SqlError> {
        if Kind::of(&self.0).is_scalar() {
            return Err(is_scalar());
        }
        let new = new.tree()?;
        self.changed(path, &Change::Put { new })
    }

    /// `jsonb_insert`
    pub(super) fn with_inserted(
        &self,
        path: &[Value],
        new: &Self,
        is_after: bool,
    ) -> Result<Self, SqlError> {
        let new = new.tree()?;
        self.changed(path, &Change::Insert { new, is_after })
    }

    /// `@>`
    pub(super) fn contains(&self, other: &Self) -> bool {
        let is_scalar = |json: &str| Kind::of(json).is_scalar();
        match (is_scalar(&self.0), is_scalar(&other.0)) {
            // An array also contains a value that isn't in an array itself.
            (false, true) => {
                self.0.starts_with('[')
                    && Parts::of(&self.0).any(|(_, item)| are_equal(item, &other.0))
            }
            _ => contains(&self.0, &other.0),
        }
    }

    /// `?`: whether it has a member of this name, or this text as an item.
    pub(super) fn has_name(&self, name: &str) -> bool {
        let is_name =
            |json: &str| json.starts_with('"') && unquoted(json).is_ok_and(|text| text == name);
        match Kind::of(&self.0) {
            Kind::Object => member(&self.0, name, true).is_ok_and(|found| found.is_some()),
            Kind::Array => Parts::of(&self.0).any(|(_, item)| is_name(item)),
            _ => is_name(&self.0),
        }
    }

    /// Converts a number or a boolean.
    pub(super) fn cast(&self, to: Type) -> Result<Value, SqlError> {
        let kind = Kind::of(&self.0);
        match kind {
            Kind::Bool if to == Type::Bool => Ok(Value::Bool(self.0 == "true")),
            Kind::Number if to != Type::Bool => {
                Value::parse(&self.0, Type::Numeric)?.cast(Type::Numeric, to)
            }
            _ => {
                let what = match kind {
                    Kind::Array | Kind::Object => format!("jsonb {}", kind.name()),
                    Kind::Number => "jsonb numeric".into(),
                    kind => format!("jsonb {}", kind.name()),
                };
                Err(refuse(format!("cannot cast {what} to type {to}")))
            }
        }
    }
}

/// The place of an item, which can be counted from the end.
fn place(index: i64, count: usize) -> Option<usize> {
    let from_start = match index {
        0.. => usize::try_from(index).ok()?,
        _ => count.checked_sub(usize::try_from(index.unsigned_abs()).ok()?)?,
    };
    (from_start < count).then_some(from_start)
}

fn compare_texts(a: &str, b: &str) -> Ordering {
    match (unquoted(a), unquoted(b)) {
        (Ok(a), Ok(b)) => a.cmp(&b),
        _ => a.cmp(b),
    }
}

fn number(json: &str) -> BigDecimal {
    json.parse().unwrap_or_default()
}

/// Compares two values of a [`Jsonb`], in the order of Postgres. What is longer comes later, whatever is in it.
fn compare(a: &str, b: &str) -> Ordering {
    let (kind, other) = (Kind::of(a), Kind::of(b));
    if kind != other {
        return (kind as u8).cmp(&(other as u8));
    }
    match kind {
        Kind::Null => Ordering::Equal,
        Kind::Text => compare_texts(a, b),
        Kind::Bool | Kind::Number if a == b => Ordering::Equal,
        Kind::Bool => a.cmp(b),
        Kind::Number => number(a).cmp(&number(b)),
        Kind::Array | Kind::Object => {
            let by_count = Parts::of(a).count().cmp(&Parts::of(b).count());
            by_count.then_with(|| {
                let mut pairs = Parts::of(a).zip(Parts::of(b)).map(|(a, b)| {
                    let by_name = match kind {
                        Kind::Object => compare_texts(a.0, b.0),
                        _ => Ordering::Equal,
                    };
                    by_name.then_with(|| compare(a.1, b.1))
                });
                pairs.find(|order| order.is_ne()).unwrap_or(Ordering::Equal)
            })
        }
    }
}

fn are_equal(a: &str, b: &str) -> bool {
    /// Only the zeros at the end can differ in equal numbers.
    fn shortest(number: &str) -> &str {
        match number.contains('.') {
            true => number.trim_end_matches('0').trim_end_matches('.'),
            false => number,
        }
    }
    a == b
        || match (Kind::of(a), Kind::of(b)) {
            (Kind::Number, Kind::Number) => shortest(a) == shortest(b),
            (kind, other) => kind == other && compare(a, b).is_eq(),
        }
}

/// Whether all of `b` is in `a`, for values of the same kind.
fn contains(a: &str, b: &str) -> bool {
    let (kind, other) = (Kind::of(a), Kind::of(b));
    match kind {
        _ if kind != other => false,
        // Both have their names in the same order.
        Kind::Object => {
            let mut members = Parts::of(a);
            Parts::of(b).all(|(name, value)| {
                let found = members.find(|(own, _)| *own == name);
                found.is_some_and(|(_, found)| contains(found, value))
            })
        }
        Kind::Array => Parts::of(b).all(|(_, wanted)| {
            Parts::of(a).any(|(_, item)| match Kind::of(wanted).is_scalar() {
                true => are_equal(item, wanted),
                false => contains(item, wanted),
            })
        }),
        _ => are_equal(a, b),
    }
}

/// The value of a member of an object. `is_sorted` is whether it is from a [`Jsonb`].
fn member<'a>(json: &'a str, name: &str, is_sorted: bool) -> Result<Option<&'a str>, SqlError> {
    let mut found = None;
    for (own, value) in Parts::of(json) {
        let own = unquoted(own)?;
        if is_sorted {
            match order_names(&own, name) {
                Ordering::Less => continue,
                Ordering::Equal => return Ok(Some(value)),
                Ordering::Greater => return Ok(None),
            }
        }
        if own == name {
            found = Some(value);
        }
    }
    Ok(found)
}

/// The functions that `json` and `jsonb` have both. What they return is a part of the text.
#[derive(Clone, Copy)]
pub(super) struct Json<'a> {
    text: &'a str,
    is_sorted: bool,
}

impl<'a> Json<'a> {
    /// `None` if the value isn't JSON.
    pub fn of(value: &'a Value) -> Option<Self> {
        let (text, is_sorted) = match value {
            Value::Text(text) => (text.trim_matches([' ', '\t', '\n', '\r']), false),
            Value::Jsonb(json) => (json.as_str(), true),
            _ => return None,
        };
        Some(Self { text, is_sorted })
    }

    /// A value of the same type.
    fn value(self, json: &str) -> Value {
        match self.is_sorted {
            true => Value::Jsonb(Jsonb(json.into())),
            false => Value::Text(json.into()),
        }
    }

    pub fn kind(self) -> Kind {
        Kind::of(self.text)
    }

    fn type_name(self) -> &'static str {
        if self.is_sorted { "jsonb" } else { "json" }
    }

    /// `->` with a name
    pub fn member(self, name: &str) -> Result<Option<Self>, SqlError> {
        if self.kind() != Kind::Object {
            return Ok(None);
        }
        let found = member(self.text, name, self.is_sorted)?;
        Ok(found.map(|text| Self { text, ..self }))
    }

    /// `->` with a number
    pub fn item(self, index: i64) -> Option<Self> {
        // Postgres keeps a `jsonb` without parts as an array with one item, and shows it here.
        if self.is_sorted && self.kind().is_scalar() {
            return matches!(index, 0 | -1).then_some(self);
        }
        if self.kind() != Kind::Array {
            return None;
        }
        let index = match index {
            0.. => usize::try_from(index).ok()?,
            _ => place(index, Parts::of(self.text).count())?,
        };
        let (_, text) = Parts::of(self.text).nth(index)?;
        Some(Self { text, ..self })
    }

    /// `#>`
    pub fn at(self, path: &[Value]) -> Result<Option<Self>, SqlError> {
        let mut json = self;
        for step in path {
            let Value::Text(step) = step else {
                return Ok(None);
            };
            let next = match json.kind() {
                Kind::Object => json.member(step)?,
                Kind::Array => index_in(step).and_then(|n| json.item(n.into())),
                _ => None,
            };
            let Some(next) = next else {
                return Ok(None);
            };
            json = next;
        }
        Ok(Some(json))
    }

    pub fn to_value(self) -> Value {
        self.value(self.text)
    }

    /// `->>`, which shows a text without quotes and a null of JSON as one of SQL.
    pub fn to_text(self) -> Result<Value, SqlError> {
        Ok(match self.kind() {
            Kind::Null => Value::Null,
            Kind::Text => Value::Text(unquoted(self.text)?.into()),
            _ => Value::Text(self.text.into()),
        })
    }

    pub fn len(self) -> Result<i64, SqlError> {
        match self.kind() {
            Kind::Array => Ok(Parts::of(self.text).count() as i64),
            Kind::Object => Err(refuse("cannot get array length of a non-array")),
            _ => Err(refuse("cannot get array length of a scalar")),
        }
    }

    /// The items of an array, as JSON or as text.
    pub fn items(self, as_text: bool) -> Result<Value, SqlError> {
        let message = match (self.kind(), self.is_sorted) {
            (Kind::Array, _) => return self.values(as_text),
            (Kind::Object, true) => "cannot extract elements from an object",
            (_, true) => "cannot extract elements from a scalar",
            (Kind::Object, false) => "cannot call json_array_elements on a non-array",
            (_, false) => "cannot call json_array_elements on a scalar",
        };
        Err(refuse(message))
    }

    fn values(self, as_text: bool) -> Result<Value, SqlError> {
        let values = Parts::of(self.text).map(|(_, text)| {
            let json = Self { text, ..self };
            match as_text {
                true => json.to_text(),
                false => Ok(json.to_value()),
            }
        });
        Value::array(values.collect::<Result<_, _>>()?)
    }

    fn check_object(self, function: &str) -> Result<(), SqlError> {
        let what = match self.kind() {
            Kind::Object => return Ok(()),
            _ if function == "each" => "a non-object",
            Kind::Array => "an array",
            _ => "a scalar",
        };
        let ty = self.type_name();
        Err(refuse(format!("cannot call {ty}_{function} on {what}")))
    }

    /// The names of an object's members, for a function of this name.
    pub fn names(self, function: &str) -> Result<Value, SqlError> {
        self.check_object(function)?;
        let names = Parts::of(self.text).map(|(name, _)| Ok(Value::Text(unquoted(name)?.into())));
        Value::array(names.collect::<Result<_, SqlError>>()?)
    }

    /// The values of an object's members.
    pub fn member_values(self, as_text: bool) -> Result<Value, SqlError> {
        self.check_object("each")?;
        self.values(as_text)
    }

    pub fn without_nulls(self) -> Result<Value, SqlError> {
        check_depth(self.text)?;
        let mut text = String::new();
        let mut kept = Tree::of(self.text)?.without_nulls();
        kept.respell()?;
        kept.write(",", ":", &mut text);
        Ok(Value::Text(text))
    }
}

/// `to_json`: writes a value of this type as JSON.
pub(super) fn of_value(value: &Value, ty: Type) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Bool(b) => b.to_string(),
        Value::Text(text) if ty == Type::Json => text.clone(),
        Value::Jsonb(json) => json.0.clone(),
        Value::Int(_) if ty.is_integer() => value.to_string(),
        Value::Numeric(_) => value.to_string(),
        Value::Real(n) if n.0.is_finite() => value.to_string(),
        Value::Double(n) if n.0.is_finite() => value.to_string(),
        _ if value.infinite().is_some() => quoted(&value.to_string()),
        Value::Timestamp(_) => quoted(&value.to_string().replacen(' ', "T", 1)),
        Value::Timestamptz(_) => quoted(&(value.to_string().replacen(' ', "T", 1) + ":00")),
        Value::Array(items) => {
            let element = ty.element().unwrap_or(Type::Text);
            let items: Vec<_> = items.iter().map(|item| of_value(item, element)).collect();
            format!("[{}]", items.join(","))
        }
        value => quoted(&value.to_text(ty)),
    }
}

impl PartialEq for Jsonb {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Jsonb {}

impl PartialOrd for Jsonb {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Jsonb {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.0 == other.0 {
            return Ordering::Equal;
        }
        // Postgres takes a value for an array with one item here, so that it comes after an empty one.
        let count = |json: &str| match Kind::of(json) {
            Kind::Array => Some((Parts::of(json).count(), true)),
            Kind::Object => None,
            _ => Some((1, false)),
        };
        match (count(&self.0), count(&other.0)) {
            (Some(a), Some(b)) if a != b => a.cmp(&b),
            _ => compare(&self.0, &other.0),
        }
    }
}

impl Hash for Jsonb {
    fn hash<H: Hasher>(&self, state: &mut H) {
        fn add<H: Hasher>(json: &str, state: &mut H) {
            match Kind::of(json) {
                Kind::Number => number(json).hash(state),
                Kind::Array | Kind::Object => {
                    for (name, value) in Parts::of(json) {
                        name.hash(state);
                        add(value, state);
                    }
                    ']'.hash(state);
                }
                _ => json.hash(state),
            }
        }
        add(&self.0, state);
    }
}
