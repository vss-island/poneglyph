//! Reads times by a pattern, for `to_date` and `to_timestamp`.
//!
//! What a separator or a space stands for depends on what was skipped before it, so this goes through the pattern in the
//! same way as Postgres.

use std::iter::Peekable;

use chrono::{Datelike, NaiveDate};

use super::super::super::error::{SqlError, code};
use super::super::super::value::MICROS_PER_DAY;
use super::super::read_plain;
use super::{DAYS, Key, MONTHS, ROMAN, find_key, first_week, julian, take_ending, take_prefix};

/// The number of 1970-01-01, counted from a day in antiquity.
const EPOCH: i64 = 2_440_588;

/// A time from a text, in parts that are in their ranges.
pub(in super::super) struct Moment {
    /// Days since 1970, also for what isn't a day in a calendar of ours.
    pub(in super::super) day: i64,
    /// Microseconds since the day began.
    pub(in super::super) micros: i64,
    /// What to subtract, in microseconds.
    pub(in super::super) offset: i64,
    /// The `3` of an `FF3`.
    pub(in super::super) digits: Option<u32>,
}

/// One step of a pattern.
#[derive(Clone, Copy, Debug)]
enum Node<'a> {
    Field {
        key: Key,
        name: &'a str,
        is_short: bool,
        /// `TH` or `th`, which stands for two characters.
        has_ending: bool,
    },
    /// A space or a sign, outside quotes.
    Separator,
    Plain(char),
}

struct Nodes<'a> {
    pattern: &'a str,
    /// What is left of a text in quotes.
    quoted: std::vec::IntoIter<char>,
}

impl<'a> Iterator for Nodes<'a> {
    type Item = Node<'a>;

    fn next(&mut self) -> Option<Node<'a>> {
        loop {
            if let Some(c) = self.quoted.next() {
                return Some(Node::Plain(c));
            }
            if self.pattern.is_empty() {
                return None;
            }
            let (is_short, _) = take_prefix(&mut self.pattern);
            if let Some((key, _, len)) = find_key(self.pattern) {
                let (name, rest) = self.pattern.split_at(len);
                self.pattern = rest;
                let has_ending = matches!(take_ending(&mut self.pattern), Some(Some(_)));
                return Some(Node::Field {
                    key,
                    name,
                    is_short,
                    has_ending,
                });
            }
            let is_quoted = self.pattern.starts_with('"');
            let mut text = String::new();
            self.pattern = read_plain(self.pattern, &mut text);
            if is_quoted {
                self.quoted = text.chars().collect::<Vec<_>>().into_iter();
            } else if let Some(c) = text.chars().next() {
                return Some(match is_space(c) || is_separator(c) {
                    true => Node::Separator,
                    false => Node::Plain(c),
                });
            }
        }
    }
}

fn is_space(c: char) -> bool {
    c.is_ascii_whitespace() || c == '\x0b'
}

fn is_separator(c: char) -> bool {
    c.is_ascii_punctuation()
}

/// Whether the number of a field ends at something that is no digit, so that it can have any length.
fn ends_itself(next: Option<&Node>) -> bool {
    match next {
        Some(Node::Field { key, .. }) => !is_number(*key),
        Some(Node::Plain(c)) => !c.is_ascii_digit(),
        Some(Node::Separator) | None => true,
    }
}

fn is_number(key: Key) -> bool {
    !matches!(
        key,
        Key::Era
            | Key::DottedEra
            | Key::HalfDay
            | Key::DottedHalfDay
            | Key::DayName
            | Key::ShortDayName
            | Key::Exact
            | Key::MonthName
            | Key::ShortMonthName
            | Key::RomanMonth
            | Key::Offset
            | Key::OffsetHours
            | Key::Zone
    )
}

/// Whether a field belongs to the calendar with months or to that with weeks. The two can't be mixed.
fn is_of_weeks(key: Key) -> Option<bool> {
    match key {
        Key::IsoDayOfYear | Key::IsoWeekday | Key::IsoWeek | Key::IsoYear(_) => Some(true),
        Key::DayOfYear
        | Key::Day
        | Key::Weekday
        | Key::Month
        | Key::MonthName
        | Key::ShortMonthName
        | Key::RomanMonth
        | Key::Week
        | Key::WeekOfMonth
        | Key::Year(_)
        | Key::YearWithComma => Some(false),
        _ => None,
    }
}

fn invalid(message: String) -> SqlError {
    SqlError::new(code::INVALID_DATETIME, message)
}

/// What the fields said. Those that are 0 count as if they were missing.
#[derive(Default)]
struct Found {
    is_of_weeks: Option<bool>,
    has_half_day: bool,
    is_afternoon: i64,
    is_before_christ: i64,
    hour: i64,
    minute: i64,
    second: i64,
    second_of_day: i64,
    millis: i64,
    micros: i64,
    digits: Option<u32>,
    /// From Sunday, which is 1.
    weekday: i64,
    day: i64,
    day_of_year: i64,
    month: i64,
    year: i64,
    /// How many digits of the year the pattern had.
    year_digits: u32,
    century: i64,
    week: i64,
    week_of_month: i64,
    julian: i64,
    offset_sign: i64,
    offset_hours: i64,
    offset_minutes: i64,
}

/// Keeps what a field said, unless the same field said something else before.
fn set(field: &mut i64, n: i64, name: &str) -> Result<(), SqlError> {
    if *field != 0 && *field != n {
        let message = format!("conflicting values for \"{name}\" field in formatting string");
        return Err(invalid(message));
    }
    *field = n;
    Ok(())
}

struct Reader<'a> {
    text: &'a str,
    /// Where in the text it is.
    at: usize,
}

/// A field that is being read.
struct Field<'a> {
    name: &'a str,
    /// Whether it takes all digits that there are.
    is_open: bool,
}

/// At most so many bytes, at the end of a character.
fn floor(text: &str, len: usize) -> usize {
    let ends = (0..=len.min(text.len())).rev();
    ends.into_iter()
        .find(|end| text.is_char_boundary(*end))
        .unwrap_or(0)
}

/// The number that a text starts with, after spaces, and how many bytes were read. Like `strtol` in C.
fn leading_number(text: &str) -> (i64, usize) {
    let start = text.trim_start_matches(is_space);
    let (is_negative, digits) = match start.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, start.strip_prefix('+').unwrap_or(start)),
    };
    let mut n: i64 = 0;
    let mut len = 0;
    for b in digits.bytes().take_while(u8::is_ascii_digit) {
        n = n.saturating_mul(10).saturating_add(i64::from(b - b'0'));
        len += 1;
    }
    if len == 0 {
        return (0, 0);
    }
    let n = if is_negative { -n } else { n };
    (n, text.len() - digits.len() + len)
}

impl Reader<'_> {
    fn rest(&self) -> &str {
        &self.text[self.at..]
    }

    fn next(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn skip(&mut self) {
        self.at += self.next().map_or(0, char::len_utf8);
    }

    fn skip_spaces(&mut self) -> i64 {
        let start = self.at;
        self.at = self.text.len() - self.rest().trim_start_matches(is_space).len();
        (self.at - start) as i64
    }

    /// Reads a number with so many digits, or with any if the field is open. Returns it with the length that was read.
    fn number(&mut self, field: &Field, digits: usize) -> Result<(i64, usize), SqlError> {
        let start = self.at;
        let name = field.name;
        self.skip_spaces();
        let rest = self.rest();
        // Postgres counts bytes, but a character that isn't ASCII is no digit either way.
        let shown = &rest[..floor(rest, digits)];
        let refuse = || Err(invalid(format!("invalid value \"{shown}\" for \"{name}\"")));
        let hint = "If your source string is not fixed-width, try using the \"FM\" modifier.";
        let (n, len) = if field.is_open {
            leading_number(rest)
        } else {
            if rest.len() < digits {
                let message = format!("source string too short for \"{name}\" formatting field");
                return Err(invalid(message).hint(hint));
            }
            let (n, len) = leading_number(shown);
            if len > 0 && len < digits {
                return refuse().map_err(|error| error.hint(hint));
            }
            (n, len)
        };
        let has_none = match field.is_open {
            true => len == 0,
            false => self.at + len == start,
        };
        if has_none {
            return refuse();
        }
        if i32::try_from(n).is_err() {
            let message = format!("value for \"{name}\" in source string is out of range");
            return Err(SqlError::new(code::DATETIME_OUT_OF_RANGE, message));
        }
        self.at += len;
        Ok((n, self.at - start))
    }

    /// Reads one of the names, in any case. Returns its place among them.
    fn name<'n>(
        &mut self,
        names: impl IntoIterator<Item = &'n str>,
        field: &Field,
    ) -> Result<i64, SqlError> {
        let rest = self.rest().as_bytes();
        for (place, name) in (0..).zip(names) {
            let start = rest.get(..name.len());
            if start.is_some_and(|start| start.eq_ignore_ascii_case(name.as_bytes())) {
                self.at += name.len();
                return Ok(place);
            }
        }
        let shown = self.rest().split(is_space).next().unwrap_or_default();
        let message = format!("invalid value \"{shown}\" for \"{}\"", field.name);
        Err(invalid(message))
    }
}

/// The year, month and day.
fn from_julian(day: i64) -> Option<(i64, i64, i64)> {
    let day = i32::try_from(day - EPOCH).ok()?;
    let day = NaiveDate::from_epoch_days(day)?;
    Some((day.year().into(), day.month().into(), day.day().into()))
}

fn short<'a>(names: &'a [&str]) -> impl Iterator<Item = &'a str> {
    names.iter().map(|name| &name[..3])
}

/// The year for a number with fewer than four digits: the one nearest to 2020.
fn whole_year(year: i64, len: usize) -> i64 {
    match year {
        year if len >= 4 => year,
        ..70 => year + 2_000,
        70..100 => year + 1_900,
        100..520 => year + 2_000,
        520..1_000 => year + 1_000,
        year => year,
    }
}

fn found(text: &str, pattern: &str) -> Result<Found, SqlError> {
    let nodes = Nodes {
        pattern,
        quoted: Vec::new().into_iter(),
    };
    let mut nodes: Peekable<Nodes> = nodes.peekable();
    let mut found = Found::default();
    let mut reader = Reader { text, at: 0 };
    let mut is_exact = false;
    let mut is_first = true;
    // How many characters were skipped that the pattern doesn't have.
    let mut extra = 0;
    while reader.at < text.len()
        && let Some(node) = nodes.next()
    {
        let can_follow_spaces = match node {
            Node::Field { key, .. } => key != Key::Exact,
            _ => is_first,
        };
        if !is_exact && can_follow_spaces {
            extra += reader.skip_spaces();
        }
        is_first = false;
        match node {
            Node::Separator if !is_exact => {
                extra -= 1;
                if reader
                    .next()
                    .is_some_and(|c| is_space(c) || is_separator(c))
                {
                    reader.skip();
                    extra += 1;
                }
            }
            // What was skipped before may have been this one.
            Node::Plain(_) if !is_exact && extra > 0 => extra -= 1,
            Node::Separator | Node::Plain(_) => reader.skip(),
            Node::Field {
                key,
                name,
                is_short,
                has_ending,
            } => {
                if let Some(is_of_weeks) = is_of_weeks(key)
                    && *found.is_of_weeks.get_or_insert(is_of_weeks) != is_of_weeks
                {
                    let message = "invalid combination of date conventions";
                    return Err(invalid(message.into()).hint(
                        "Do not mix Gregorian and ISO week date conventions in a formatting template.",
                    ));
                }
                let field = Field {
                    name,
                    is_open: is_short || has_ending || ends_itself(nodes.peek()),
                };
                if key == Key::Exact {
                    is_exact = true;
                } else {
                    found.read(key, &field, &mut reader, extra)?;
                    if has_ending && is_number(key) && key != Key::OffsetMinutes {
                        reader.skip();
                        reader.skip();
                    }
                }
                if !is_exact {
                    extra = reader.skip_spaces();
                }
            }
        }
    }
    Ok(found)
}

impl Found {
    fn read(
        &mut self,
        key: Key,
        field: &Field,
        reader: &mut Reader,
        extra: i64,
    ) -> Result<(), SqlError> {
        let name = field.name;
        let (place, digits) = match key {
            Key::Exact => return Ok(()),
            Key::Offset | Key::Zone => {
                let message = format!("formatting field \"{name}\" is only supported in to_char");
                return Err(SqlError::new(code::UNSUPPORTED, message));
            }
            Key::HalfDay | Key::DottedHalfDay => {
                let names = match key {
                    Key::HalfDay => ["am", "pm"],
                    _ => ["a.m.", "p.m."],
                };
                self.has_half_day = true;
                return set(&mut self.is_afternoon, reader.name(names, field)?, name);
            }
            Key::Era | Key::DottedEra => {
                let names = match key {
                    Key::Era => ["ad", "bc"],
                    _ => ["a.d.", "b.c."],
                };
                return set(&mut self.is_before_christ, reader.name(names, field)?, name);
            }
            Key::MonthName => {
                return set(&mut self.month, reader.name(MONTHS, field)? + 1, name);
            }
            Key::ShortMonthName => {
                let month = reader.name(short(&MONTHS), field)?;
                return set(&mut self.month, month + 1, name);
            }
            Key::RomanMonth => {
                // From the last one, because `X` is also the start of `XII`.
                let month = 12 - reader.name(ROMAN.into_iter().rev(), field)?;
                return set(&mut self.month, month, name);
            }
            Key::DayName | Key::ShortDayName => {
                let day = match key {
                    Key::DayName => reader.name(DAYS, field)?,
                    _ => reader.name(short(&DAYS), field)?,
                };
                // Compared before 1 is added, so that naming most days twice is refused, as in Postgres.
                set(&mut self.weekday, day, name)?;
                self.weekday += 1;
                return Ok(());
            }
            Key::YearWithComma => return self.year_with_comma(field, reader),
            Key::OffsetHours => {
                let next = reader.next().filter(|c| matches!(c, '+' | '-' | ' '));
                if next.is_some() {
                    reader.skip();
                }
                // The minus may have been taken for a separator.
                let has_skipped = extra > 0 && reader.text[..reader.at].ends_with('-');
                self.offset_sign = match next {
                    Some('-') => -1,
                    None if has_skipped => -1,
                    _ => 1,
                };
                (&mut self.offset_hours, 2)
            }
            Key::OffsetMinutes => {
                if self.offset_sign == 0 {
                    self.offset_sign = 1;
                }
                (&mut self.offset_minutes, 2)
            }
            Key::Hour | Key::Hour12 => {
                self.has_half_day |= key == Key::Hour12;
                (&mut self.hour, 2)
            }
            Key::Minute => (&mut self.minute, 2),
            Key::Second => (&mut self.second, 2),
            Key::SecondOfDay => (&mut self.second_of_day, name.len()),
            Key::Fraction(digits) => {
                let is_millis = name.eq_ignore_ascii_case("MS");
                let place = match is_millis {
                    true => &mut self.millis,
                    false => &mut self.micros,
                };
                let (n, len) = reader.number(field, digits as usize)?;
                set(place, n, name)?;
                // 25 is 0.25, but 025 is 0.025.
                let whole = if is_millis { 3 } else { 6 };
                if len < whole {
                    *place *= 10_i64.pow((whole - len) as u32);
                }
                if name[..2].eq_ignore_ascii_case("FF") {
                    self.digits = Some(digits);
                }
                return Ok(());
            }
            Key::Month => (&mut self.month, 2),
            Key::DayOfYear | Key::IsoDayOfYear => (&mut self.day_of_year, 3),
            Key::Day => (&mut self.day, 2),
            Key::Weekday => (&mut self.weekday, 1),
            Key::IsoWeekday => {
                set(&mut self.weekday, reader.number(field, 1)?.0, name)?;
                self.weekday = match self.weekday + 1 {
                    8.. => 1,
                    day => day,
                };
                return Ok(());
            }
            Key::Week | Key::IsoWeek => (&mut self.week, 2),
            Key::WeekOfMonth => (&mut self.week_of_month, 1),
            // It doesn't say which day is meant.
            Key::Quarter => return reader.number(field, 1).map(drop),
            Key::Century => (&mut self.century, 2),
            Key::Julian => (&mut self.julian, 1),
            Key::Year(digits) | Key::IsoYear(digits) => {
                let (year, len) = reader.number(field, digits as usize)?;
                set(&mut self.year, year, name)?;
                if digits < 4 {
                    self.year = whole_year(year, len);
                }
                self.year_digits = digits;
                return Ok(());
            }
        };
        set(place, reader.number(field, digits)?.0, name)
    }

    /// `2,026`
    fn year_with_comma(&mut self, field: &Field, reader: &mut Reader) -> Result<(), SqlError> {
        let refuse = || invalid("invalid input string for \"Y,YYY\"".into());
        let (thousands, len) = leading_number(reader.rest());
        let rest = &reader.rest()[len..];
        let rest = rest.strip_prefix(',').filter(|_| len > 0);
        let rest = rest.ok_or_else(refuse)?;
        let spaces = rest.len() - rest.trim_start_matches(is_space).len();
        let digits = &rest[spaces..];
        let (years, years_len) = leading_number(&digits[..floor(digits, 3)]);
        if years_len == 0 {
            return Err(refuse());
        }
        let year = thousands.saturating_mul(1_000).saturating_add(years);
        if i32::try_from(year).is_err() {
            let message = "value for \"Y,YYY\" in source string is out of range";
            return Err(SqlError::new(code::DATETIME_OUT_OF_RANGE, message));
        }
        reader.at += len + 1 + spaces + years_len;
        set(&mut self.year, year, field.name)?;
        self.year_digits = 4;
        Ok(())
    }

    /// The hour, minute and second.
    fn time(&self) -> Result<(i64, i64, i64), SqlError> {
        let of_day = self.second_of_day;
        let or = |n: i64, other: i64| if n != 0 { n } else { other };
        let mut hour = or(self.hour, of_day / 3_600);
        if self.has_half_day {
            if !(1..=12).contains(&hour) {
                let message = format!("hour \"{hour}\" is invalid for the 12-hour clock");
                return Err(invalid(message)
                    .hint("Use the 24-hour clock, or give an hour between 1 and 12."));
            }
            hour = hour % 12 + 12 * self.is_afternoon;
        }
        let minute = or(self.minute, of_day % 3_600 / 60);
        Ok((hour, minute, or(self.second, of_day % 60)))
    }

    /// The year, counted so that 0 is the one before the first.
    fn whole_year(&self) -> i64 {
        let is_before = self.is_before_christ != 0;
        let century = if is_before {
            -self.century
        } else {
            self.century
        };
        if self.year == 0 {
            return match century {
                0 => 0,
                1.. => (century - 1) * 100 + 1,
                _ => century * 100 + 1,
            };
        }
        if century != 0 && self.year_digits <= 2 {
            return match (self.year % 100, century >= 0) {
                (0, true) => century * 100,
                (0, false) => century * 100 + 1,
                (year, true) => (century - 1) * 100 + year,
                (year, false) => (century + 1) * 100 - year + 1,
            };
        }
        let year = if is_before { -self.year } else { self.year };
        if year < 0 { year + 1 } else { year }
    }

    /// The number of the day, counted from one in antiquity. `None` if there is no such day.
    fn julian(&self) -> Result<Option<i64>, SqlError> {
        let (mut year, mut month, mut day) = (self.whole_year(), 1, 1);
        if self.julian != 0 {
            let Some(date) = from_julian(self.julian) else {
                return Ok(None);
            };
            (year, month, day) = date;
        }
        let mut day_of_year = self.day_of_year;
        if self.week != 0 {
            if self.is_of_weeks == Some(true) {
                let monday = first_week(year) + (self.week - 1) * 7;
                let days = match self.weekday {
                    0 => 0,
                    2.. => self.weekday - 2,
                    _ => 6,
                };
                let Some(date) = from_julian(monday + days) else {
                    return Ok(None);
                };
                (year, month, day) = date;
            } else {
                day_of_year = (self.week - 1) * 7 + 1;
            }
        }
        if self.week_of_month != 0 {
            day = (self.week_of_month - 1) * 7 + 1;
        } else if self.day != 0 {
            day = self.day;
        }
        if self.month != 0 {
            month = self.month;
        }
        if day_of_year != 0 && (month <= 1 || day <= 1) {
            if year == 0 && self.is_before_christ == 0 {
                let message = "cannot calculate day of year without year information";
                return Err(invalid(message.into()));
            }
            if self.is_of_weeks == Some(true) {
                let Some(date) = from_julian(first_week(year) - 1 + day_of_year) else {
                    return Ok(None);
                };
                (year, month, day) = date;
            } else {
                // After the last month comes a 13th, which is refused below if it counts.
                let days_before = |month: i64| match month {
                    13 => julian(year + 1, 1, 1) - julian(year, 1, 1),
                    month => julian(year, month, 1) - julian(year, 1, 1),
                };
                let its_month = (2..=13)
                    .rev()
                    .find(|month| days_before(*month) < day_of_year)
                    .unwrap_or(1);
                if month <= 1 {
                    month = its_month;
                }
                if day <= 1 {
                    day = day_of_year - days_before(its_month);
                }
            }
        }
        let last = match month {
            1..=11 => julian(year, month + 1, 1) - julian(year, month, 1),
            12 => 31,
            _ => return Ok(None),
        };
        Ok((1..=last).contains(&day).then(|| julian(year, month, day)))
    }
}

pub(in super::super) fn read(text: &str, pattern: &str) -> Result<Moment, SqlError> {
    let found = found(text, pattern)?;
    let out_of_range = || {
        let message = format!("date/time field value out of range: \"{text}\"");
        SqlError::new(code::DATETIME_OUT_OF_RANGE, message)
    };
    let (hour, minute, second) = found.time()?;
    let day = found.julian()?.ok_or_else(out_of_range)?;
    let fraction = found.millis * 1_000 + found.micros;
    let fits = (0..24).contains(&hour)
        && (0..60).contains(&minute)
        && (0..60).contains(&second)
        && (0..1_000_000).contains(&fraction);
    if !fits {
        return Err(out_of_range());
    }
    let (hours, minutes) = (found.offset_hours, found.offset_minutes);
    if !(0..=15).contains(&hours) || !(0..60).contains(&minutes) {
        let message = format!("time zone displacement out of range: \"{text}\"");
        return Err(SqlError::new(code::INVALID_OFFSET, message));
    }
    let micros = (hour * 3_600 + minute * 60 + second) * 1_000_000 + fraction;
    debug_assert!(micros < MICROS_PER_DAY);
    Ok(Moment {
        day: day - EPOCH,
        micros,
        offset: found.offset_sign * (hours * 60 + minutes) * 60_000_000,
        digits: found.digits,
    })
}
