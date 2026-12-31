//! The rows of `COPY` as text, CSV and in Postgres's binary format.

use std::ops::Range;
use std::sync::Arc;

use super::error::{SqlError, code};
use super::value::{Type, Value};

/// How the rows look.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum CopyFormat {
    Binary,
    Text(TextFormat),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TextFormat {
    pub delimiter: u8,
    pub null: String,
    pub header: bool,
    /// `None` for the format `text`.
    pub csv: Option<CsvFormat>,
}

/// The lists have an entry for each column.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CsvFormat {
    pub quote: u8,
    pub escape: u8,
    pub force_quote: Vec<bool>,
    pub force_not_null: Vec<bool>,
    pub force_null: Vec<bool>,
}

/// How every binary copy starts. Two numbers come after it, which are always 0 here.
const SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";
/// How many bytes of a row that isn't complete are kept. A row that fits into a transaction has less than that, however
/// it is written.
const MAX_ROW: usize = 16 << 20;

fn wrong(message: impl Into<String>) -> SqlError {
    SqlError::new(code::BAD_COPY, message)
}

impl CopyFormat {
    pub fn is_binary(&self) -> bool {
        matches!(self, Self::Binary)
    }

    /// What comes before the first row.
    pub fn start(&self, names: &[String], out: &mut Vec<u8>) {
        match self {
            Self::Binary => {
                out.extend(SIGNATURE);
                out.extend([0; 8]);
            }
            Self::Text(format) if format.header => {
                for (index, name) in names.iter().enumerate() {
                    if index > 0 {
                        out.push(format.delimiter);
                    }
                    format.write(name, false, names.len() == 1, out);
                }
                out.push(b'\n');
            }
            Self::Text(_) => {}
        }
    }

    pub fn write_row(&self, row: &[Value], types: &[Type], out: &mut Vec<u8>) {
        let values = row.iter().zip(types);
        let Self::Text(format) = self else {
            out.extend((row.len() as i16).to_be_bytes());
            for (value, ty) in values {
                if value.is_null() {
                    out.extend((-1i32).to_be_bytes());
                    continue;
                }
                let start = out.len();
                out.extend([0; 4]);
                value.to_binary(*ty, out);
                let len = (out.len() - start - 4) as i32;
                out[start..start + 4].copy_from_slice(&len.to_be_bytes());
            }
            return;
        };
        for (index, (value, ty)) in values.enumerate() {
            if index > 0 {
                out.push(format.delimiter);
            }
            if value.is_null() {
                out.extend(format.null.as_bytes());
                continue;
            }
            let csv = format.csv.as_ref();
            let force = csv.is_some_and(|csv| csv.force_quote[index]);
            format.write(&value.to_text(*ty), force, row.len() == 1, out);
        }
        out.push(b'\n');
    }

    /// What comes after the last row.
    pub fn end(&self, out: &mut Vec<u8>) {
        if self.is_binary() {
            out.extend((-1i16).to_be_bytes());
        }
    }
}

impl TextFormat {
    /// `is_alone` says that the row has no other value.
    fn write(&self, text: &str, force_quote: bool, is_alone: bool, out: &mut Vec<u8>) {
        let bytes = text.as_bytes();
        if let Some(csv) = &self.csv {
            let is_special = |b: &u8| [self.delimiter, csv.quote, b'\n', b'\r'].contains(b);
            let needs_quote = force_quote
                || text == self.null
                || is_alone && text == "\\."
                || bytes.iter().any(is_special);
            if !needs_quote {
                out.extend(bytes);
                return;
            }
            out.push(csv.quote);
            for byte in bytes {
                if [csv.quote, csv.escape].contains(byte) {
                    out.push(csv.escape);
                }
                out.push(*byte);
            }
            out.push(csv.quote);
            return;
        }
        for byte in bytes {
            let letter = match byte {
                0x08 => b'b',
                0x0c => b'f',
                b'\n' => b'n',
                b'\r' => b'r',
                b'\t' => b't',
                0x0b => b'v',
                b'\\' => b'\\',
                byte if *byte == self.delimiter => *byte,
                byte => {
                    out.push(*byte);
                    continue;
                }
            };
            out.extend([b'\\', letter]);
        }
    }
}

/// How lines end. The first one decides about all.
#[derive(Clone, Copy, Debug, PartialEq)]
enum LineEnd {
    N,
    R,
    RN,
}

/// Reads rows out of data that comes in pieces, which can end anywhere.
#[derive(Debug)]
pub(crate) struct CopyReader {
    format: Arc<CopyFormat>,
    columns: Vec<(String, Type)>,
    /// What came and isn't read yet begins at `start`.
    buffer: Vec<u8>,
    start: usize,
    /// How far the end of the line was looked for already.
    looked: usize,
    is_in_line: bool,
    in_quotes: bool,
    after_escape: bool,
    line_end: Option<LineEnd>,
    /// Whether the start or the names of the columns have been read.
    has_begun: bool,
    has_ended: bool,
    /// The number of the last line, or of the last row in a binary copy.
    pub line: u64,
    /// The column whose value is being read.
    pub column: Option<usize>,
    /// How many bytes all rows so far had.
    pub read: usize,
}

impl CopyReader {
    pub fn new(format: Arc<CopyFormat>, columns: Vec<(String, Type)>) -> Self {
        let has_begun = matches!(&*format, CopyFormat::Text(format) if !format.header);
        Self {
            format,
            columns,
            buffer: Vec::new(),
            start: 0,
            looked: 0,
            is_in_line: false,
            in_quotes: false,
            after_escape: false,
            line_end: None,
            has_begun,
            has_ended: false,
            line: 0,
            column: None,
            read: 0,
        }
    }

    /// The name of a column of the data.
    pub fn name(&self, column: usize) -> &str {
        &self.columns[column].0
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<(), SqlError> {
        if self.has_ended {
            return match self.format.is_binary() && !bytes.is_empty() {
                true => Err(wrong("received copy data after EOF marker")),
                false => Ok(()),
            };
        }
        self.buffer.drain(..self.start);
        self.looked = self.looked.saturating_sub(self.start);
        self.start = 0;
        self.buffer.extend(bytes);
        Ok(())
    }

    /// The next row, or `None` if it needs more data. `is_last` says that nothing more comes.
    pub fn next(&mut self, is_last: bool) -> Result<Option<Vec<Value>>, SqlError> {
        if self.has_ended {
            return Ok(None);
        }
        let before = self.start;
        let format = self.format.clone();
        let row = match &*format {
            CopyFormat::Binary => self.next_binary(is_last)?,
            CopyFormat::Text(format) => loop {
                let Some(line) = self.next_line(format, is_last)? else {
                    break None;
                };
                if std::mem::replace(&mut self.has_begun, true) {
                    break Some(self.values(format, line)?);
                }
            },
        };
        self.read += self.start - before;
        if row.is_none() && !self.has_ended && self.buffer.len() - self.start > MAX_ROW {
            return Err(SqlError::new(code::TOO_LARGE, "a row is too long"));
        }
        Ok(row)
    }

    /// Where the next line is in the buffer, without its end.
    fn next_line(
        &mut self,
        format: &TextFormat,
        is_last: bool,
    ) -> Result<Option<Range<usize>>, SqlError> {
        let csv = format.csv.as_ref();
        let start = self.start;
        if start == self.buffer.len() {
            return Ok(None);
        }
        if !std::mem::replace(&mut self.is_in_line, true) {
            (self.in_quotes, self.after_escape) = (false, false);
            self.line += 1;
        }
        while let Some(byte) = self.buffer.get(self.looked).copied() {
            let at = self.looked;
            let next = self.buffer.get(at + 1).copied();
            let is_at_end = next.is_none() && !is_last;
            if byte == b'\\' && (csv.is_none() || at == start) {
                if is_at_end {
                    break;
                }
                if next == Some(b'.') {
                    let after = self.buffer.get(at + 2);
                    if after.is_none() && !is_last {
                        break;
                    }
                    if after.is_none_or(|b| b"\n\r".contains(b)) {
                        // That was all, whatever comes after it.
                        self.has_ended = true;
                        self.start = self.buffer.len();
                        self.looked = self.start;
                        return Ok((at > start).then_some(start..at));
                    }
                    if csv.is_none() {
                        return Err(wrong("end-of-copy marker corrupt"));
                    }
                }
                if csv.is_none() {
                    // Whatever comes after it is part of the value, also the end of a line.
                    self.looked += 2;
                    continue;
                }
            }
            if let Some(csv) = csv {
                if self.in_quotes && byte == csv.escape && csv.escape != csv.quote {
                    self.after_escape = !self.after_escape;
                }
                if byte == csv.quote && !self.after_escape {
                    self.in_quotes = !self.in_quotes;
                }
                if byte != csv.escape {
                    self.after_escape = false;
                }
                if self.in_quotes {
                    self.line += u64::from(byte == b'\n');
                    self.looked += 1;
                    if !self.after_escape {
                        self.skip_until(|b| b == b'\n' || b == csv.quote || b == csv.escape);
                    }
                    continue;
                }
            }
            let end = match byte {
                b'\r' if is_at_end => break,
                b'\r' if next == Some(b'\n') && self.line_end != Some(LineEnd::R) => LineEnd::RN,
                b'\r' => LineEnd::R,
                b'\n' => LineEnd::N,
                _ => {
                    self.looked += 1;
                    let special = csv.map_or([b'\\'; 2], |csv| [csv.quote, csv.escape]);
                    self.skip_until(|b| b == b'\n' || b == b'\r' || special.contains(&b));
                    continue;
                }
            };
            if *self.line_end.get_or_insert(end) != end {
                let kind = if csv.is_some() { "unquoted" } else { "literal" };
                let name = match end {
                    LineEnd::N => "newline",
                    LineEnd::R | LineEnd::RN => "carriage return",
                };
                let hint = match csv {
                    Some(_) => "Use a quoted CSV field for it.",
                    None if end == LineEnd::N => "Use \"\\n\" for it.",
                    None => "Use \"\\r\" for it.",
                };
                return Err(wrong(format!("{kind} {name} found in data")).hint(hint));
            }
            let length = if end == LineEnd::RN { 2 } else { 1 };
            self.start = at + length;
            self.looked = self.start;
            self.is_in_line = false;
            return Ok(Some(start..at));
        }
        if !is_last {
            return Ok(None);
        }
        let end = self.buffer.len();
        self.start = end;
        self.looked = end;
        self.is_in_line = false;
        Ok(Some(start..end))
    }

    /// Goes past bytes that mean nothing for where a line ends.
    fn skip_until(&mut self, is_special: impl Fn(u8) -> bool) {
        let rest = &self.buffer[self.looked..];
        let length = rest.iter().position(|b| is_special(*b));
        self.looked += length.unwrap_or(rest.len());
    }

    /// The values of a line, if they are there as they are and it is as long as it should be. That is so for most.
    fn plain_values(
        &mut self,
        format: &TextFormat,
        line: &Range<usize>,
    ) -> Result<Option<Vec<Value>>, SqlError> {
        let line = &self.buffer[line.clone()];
        let delimiters = line.iter().filter(|b| **b == format.delimiter).count();
        let special = format.csv.as_ref().map_or(b'\\', |csv| csv.quote);
        if delimiters + 1 != self.columns.len() || line.contains(&special) {
            return Ok(None);
        }
        let fields = line.split(|b| *b == format.delimiter);
        let mut values = Vec::with_capacity(self.columns.len());
        for (index, (field, (_, ty))) in fields.zip(&self.columns).enumerate() {
            self.column = Some(index);
            let can_be_null = !(format.csv.as_ref()).is_some_and(|csv| csv.force_not_null[index]);
            values.push(match can_be_null && field == format.null.as_bytes() {
                true => Value::Null,
                false => Value::parse(text(field)?, *ty)?,
            });
        }
        self.column = None;
        Ok(Some(values))
    }

    /// The values of a line.
    fn values(&mut self, format: &TextFormat, line: Range<usize>) -> Result<Vec<Value>, SqlError> {
        match self.plain_values(format, &line)? {
            Some(values) => Ok(values),
            None => self.any_values(format, line),
        }
    }

    fn any_values(
        &mut self,
        format: &TextFormat,
        line: Range<usize>,
    ) -> Result<Vec<Value>, SqlError> {
        let line = &self.buffer[line];
        // All of them first, because one too many or one too few is the reason if a value is in the wrong column.
        let mut texts = Vec::with_capacity(line.len());
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut at = 0;
        for index in 0..self.columns.len() {
            if at > line.len() {
                break;
            }
            let start = texts.len();
            let is_null = match &format.csv {
                Some(csv) => {
                    let (end, was_quoted) = csv.read(format.delimiter, line, at, &mut texts)?;
                    at = end + 1;
                    let can_be_null = match was_quoted {
                        true => csv.force_null[index],
                        false => !csv.force_not_null[index],
                    };
                    can_be_null && texts[start..] == *format.null.as_bytes()
                }
                None => {
                    let end = unescape(format.delimiter, line, at, &mut texts);
                    let raw = &line[at..end];
                    at = end + 1;
                    raw == format.null.as_bytes()
                }
            };
            fields.push((start..texts.len(), is_null));
        }
        if at <= line.len() && !(self.columns.is_empty() && line.is_empty()) {
            return Err(wrong("extra data after last expected column"));
        }
        let mut values = Vec::with_capacity(self.columns.len());
        for (index, (name, ty)) in self.columns.iter().enumerate() {
            let Some((field, is_null)) = fields.get(index).cloned() else {
                return Err(wrong(format!("missing data for column \"{name}\"")));
            };
            self.column = Some(index);
            values.push(match is_null {
                true => Value::Null,
                false => Value::parse(text(&texts[field])?, *ty)?,
            });
            self.column = None;
        }
        Ok(values)
    }

    fn next_binary(&mut self, is_last: bool) -> Result<Option<Vec<Value>>, SqlError> {
        let rest = &self.buffer[self.start..];
        let mut reader = Bytes(rest);
        if !self.has_begun {
            let Some(length) = reader.start(is_last)? else {
                return Ok(None);
            };
            self.has_begun = true;
            self.start += length;
            return self.next_binary(is_last);
        }
        if rest.is_empty() {
            return Ok(None);
        }
        // A long row comes in many pieces, and its values are only read once all of them are there.
        if !is_last && !Bytes(rest).has_row(self.columns.len()) {
            return Ok(None);
        }
        self.line += 1;
        let row = reader.row(&self.columns);
        let length = rest.len() - reader.0.len();
        match row {
            Some(Ok(Some(values))) => {
                self.start += length;
                Ok(Some(values))
            }
            Some(Ok(None)) => {
                self.has_ended = true;
                match reader.0.is_empty() {
                    true => Ok(None),
                    false => Err(wrong("received copy data after EOF marker")),
                }
            }
            Some(Err(e)) => Err(e),
            None if is_last => Err(wrong("unexpected EOF in COPY data")),
            None => {
                self.line -= 1;
                Ok(None)
            }
        }
    }
}

/// What is left of a binary copy. `None` means that there isn't enough of it yet.
struct Bytes<'a>(&'a [u8]);

impl<'a> Bytes<'a> {
    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(taken)
    }

    fn i32(&mut self) -> Option<i32> {
        let bytes = self.take(4)?;
        Some(i32::from_be_bytes(bytes.try_into().ok()?))
    }

    /// The length of what comes before the first row.
    fn start(&mut self, is_last: bool) -> Result<Option<usize>, SqlError> {
        let known = self.0.len().min(SIGNATURE.len());
        if self.0[..known] != SIGNATURE[..known] || is_last && known < SIGNATURE.len() {
            return Err(wrong("COPY file signature not recognized"));
        }
        let mut read = || {
            self.take(SIGNATURE.len())?;
            Some((self.i32()?, self.i32()?))
        };
        let Some((flags, more)) = read() else {
            return match is_last {
                true => Err(wrong("invalid COPY file header (missing flags)")),
                false => Ok(None),
            };
        };
        if flags as u32 >> 16 != 0 {
            return Err(wrong("unrecognized critical flags in COPY file header"));
        }
        let more = usize::try_from(more);
        let more = more.map_err(|_| wrong("invalid COPY file header (missing length)"))?;
        match self.take(more) {
            Some(_) => Ok(Some(SIGNATURE.len() + 8 + more)),
            None if is_last => Err(wrong("invalid COPY file header (wrong length)")),
            None => Ok(None),
        }
    }

    /// Whether the next row is complete, or has an error that shows already.
    fn has_row(mut self, columns: usize) -> bool {
        let Some(count) = self.take(2) else {
            return false;
        };
        let count = i16::from_be_bytes([count[0], count[1]]);
        if usize::try_from(count) != Ok(columns) {
            return true;
        }
        (0..columns).all(|_| match self.i32().map(usize::try_from) {
            Some(Ok(length)) => self.take(length).is_some(),
            // It is null, or `row` refuses it.
            Some(Err(_)) => true,
            None => false,
        })
    }

    /// The next row, or `None` in it at the end of all rows.
    #[allow(clippy::type_complexity)]
    fn row(&mut self, columns: &[(String, Type)]) -> Option<Result<Option<Vec<Value>>, SqlError>> {
        let count = self.take(2)?;
        let count = i16::from_be_bytes([count[0], count[1]]);
        if count == -1 {
            return Some(Ok(None));
        }
        if usize::try_from(count) != Ok(columns.len()) {
            let expected = columns.len();
            let message = format!("row field count is {count}, expected {expected}");
            return Some(Err(wrong(message)));
        }
        let mut values = Vec::with_capacity(columns.len());
        for (_, ty) in columns {
            let length = self.i32()?;
            if length == -1 {
                values.push(Value::Null);
                continue;
            }
            let Ok(length) = usize::try_from(length) else {
                return Some(Err(wrong("invalid field size")));
            };
            match Value::from_binary(self.take(length)?, *ty) {
                Ok(value) => values.push(value),
                Err(e) => return Some(Err(e)),
            }
        }
        Some(Ok(Some(values)))
    }
}

impl CsvFormat {
    /// Reads the value that starts at a place of a line. Returns where it ends, and whether a part of it was quoted.
    fn read(
        &self,
        delimiter: u8,
        line: &[u8],
        mut at: usize,
        out: &mut Vec<u8>,
    ) -> Result<(usize, bool), SqlError> {
        let mut was_quoted = false;
        loop {
            match line.get(at) {
                Some(byte) if *byte == self.quote => was_quoted = true,
                Some(byte) if *byte != delimiter => {
                    out.push(*byte);
                    at += 1;
                    continue;
                }
                _ => return Ok((at, was_quoted)),
            }
            at += 1;
            loop {
                let Some(byte) = line.get(at).copied() else {
                    return Err(wrong("unterminated CSV quoted field"));
                };
                at += 1;
                if byte == self.escape
                    && let Some(next) = line.get(at)
                    && [self.escape, self.quote].contains(next)
                {
                    out.push(*next);
                    at += 1;
                } else if byte == self.quote {
                    break;
                } else {
                    out.push(byte);
                }
            }
        }
    }
}

/// Reads the value of the format `text` that starts at a place of a line. Returns where it ends.
fn unescape(delimiter: u8, line: &[u8], mut at: usize, out: &mut Vec<u8>) -> usize {
    while let Some(byte) = line.get(at).copied() {
        if byte == delimiter {
            break;
        }
        at += 1;
        if byte != b'\\' {
            out.push(byte);
            continue;
        }
        let Some(byte) = line.get(at).copied() else {
            break;
        };
        at += 1;
        let has_hex = line.get(at).is_some_and(u8::is_ascii_hexdigit);
        // Up to `most` more digits.
        let mut number = |first: u32, base: u32, most: usize| {
            let mut number = first;
            for _ in 0..most {
                let digit = line.get(at).and_then(|b| char::from(*b).to_digit(base));
                let Some(digit) = digit else {
                    break;
                };
                number = number * base + digit;
                at += 1;
            }
            number as u8
        };
        let read = match byte {
            b'0'..=b'7' => number(u32::from(byte - b'0'), 8, 2),
            b'x' if has_hex => number(0, 16, 2),
            b'b' => 0x08,
            b'f' => 0x0c,
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'v' => 0x0b,
            byte => byte,
        };
        out.push(read);
    }
    at
}

fn text(bytes: &[u8]) -> Result<&str, SqlError> {
    let invalid = || SqlError::new(code::NOT_UTF8, "the data is not valid UTF-8");
    let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    match text.contains('\0') {
        true => Err(invalid()),
        false => Ok(text),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader that has got this line.
    fn reader(format: &TextFormat, line: &[u8]) -> CopyReader {
        let columns = [Type::Int8, Type::Text, Type::Text].map(|ty| (String::from("c"), ty));
        let format = Arc::new(CopyFormat::Text(format.clone()));
        let mut reader = CopyReader::new(format, columns.to_vec());
        reader.push(line).unwrap();
        reader
    }

    #[test]
    fn plain_lines_have_the_same_values_either_way() {
        let text = TextFormat {
            delimiter: b',',
            null: "n".into(),
            header: false,
            csv: None,
        };
        let csv = CsvFormat {
            quote: b'"',
            escape: b'\\',
            force_quote: vec![false; 3],
            force_not_null: vec![false, false, true],
            force_null: vec![false, true, false],
        };
        let formats = [
            text.clone(),
            TextFormat {
                csv: Some(csv),
                ..text
            },
        ];
        let mut random = crate::sim::Rng(1);
        let mut plain = 0;
        for _ in 0..20_000 {
            let pieces = [
                "1", "2", ",", ",", ",", "n", "x", "\\", "\"", "\u{e9}", "\0",
            ];
            let count = random.below(9);
            let line = (0..count).map(|_| pieces[random.below(pieces.len() as u64) as usize]);
            let line = String::from("1,") + &line.collect::<String>();
            for format in &formats {
                let whole = 0..line.len();
                let mut one = reader(format, line.as_bytes());
                let found = match one.plain_values(format, &whole) {
                    Ok(None) => continue,
                    Ok(Some(values)) => Ok(values),
                    Err(e) => Err(e),
                };
                plain += 1;
                let mut other = reader(format, line.as_bytes());
                let expected = other.any_values(format, whole);
                assert_eq!(found, expected, "{line:?}");
                assert_eq!(one.column, other.column, "{line:?}");
            }
        }
        assert!(plain > 1_000, "{plain}");
    }

    /// Whatever pieces the data comes in, the lines are the same.
    #[test]
    fn lines_end_in_the_same_places_in_any_pieces() {
        let format = |csv| TextFormat {
            delimiter: b',',
            null: String::new(),
            header: false,
            csv,
        };
        let csv = |escape| CsvFormat {
            quote: b'"',
            escape,
            force_quote: vec![false],
            force_not_null: vec![false],
            force_null: vec![false],
        };
        let formats = [
            format(None),
            format(Some(csv(b'"'))),
            format(Some(csv(b'e'))),
        ];
        let mut random = crate::sim::Rng(1);
        for _ in 0..5_000 {
            let bytes = b"xxxxxe\"\\\n\n\r";
            let data =
                (0..random.below(20)).map(|_| bytes[random.below(bytes.len() as u64) as usize]);
            let data: Vec<_> = data.collect();
            for format in &formats {
                let rows = |size: usize| {
                    let whole = Arc::new(CopyFormat::Text(format.clone()));
                    let mut reader = CopyReader::new(whole, vec![("c".into(), Type::Text)]);
                    let mut rows = Vec::new();
                    let pieces = data.chunks(size).map(|piece| (piece, false));
                    for (piece, is_last) in pieces.chain([(&[][..], true)]) {
                        reader.push(piece)?;
                        while let Some(row) = reader.next(is_last)? {
                            rows.push((reader.line, row));
                        }
                    }
                    Ok::<_, SqlError>(rows)
                };
                assert_eq!(
                    rows(1),
                    rows(data.len().max(1)),
                    "{:?}",
                    String::from_utf8_lossy(&data)
                );
            }
        }
    }
}
