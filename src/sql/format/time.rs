//! Patterns such as `YYYY-MM-DD HH24:MI`.

mod read;

use chrono::{DateTime, Datelike, NaiveDate, Timelike};

use super::super::error::{SqlError, code};
use super::super::expr::check_text_len;
use super::super::value::Value;
use super::{ordinal, read_plain};
pub(super) use read::read;

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];

const ROMAN: [&str; 12] = [
    "I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Key {
    /// `AD` or `BC`
    Era,
    /// The same with dots.
    DottedEra,
    HalfDay,
    DottedHalfDay,
    Century,
    DayName,
    ShortDayName,
    DayOfYear,
    IsoDayOfYear,
    Day,
    /// The number of a day in the week, from Sunday.
    Weekday,
    /// The same from Monday.
    IsoWeekday,
    /// So many digits of a second.
    Fraction(u32),
    /// It only matters for reading.
    Exact,
    Hour,
    Hour12,
    Week,
    IsoWeek,
    WeekOfMonth,
    /// The last digits of the year.
    Year(u32),
    IsoYear(u32),
    YearWithComma,
    /// Days since a day in antiquity.
    Julian,
    Minute,
    Month,
    MonthName,
    ShortMonthName,
    RomanMonth,
    /// The distance from UTC, in hours and minutes.
    Offset,
    OffsetHours,
    OffsetMinutes,
    Quarter,
    Second,
    SecondOfDay,
    Zone,
}

/// Those that start with the same letter are looked for in this order. All but those with small letters can also be written
/// in lower case.
const KEYS: &[(&str, Key)] = &[
    ("A.D.", Key::DottedEra),
    ("A.M.", Key::DottedHalfDay),
    ("AD", Key::Era),
    ("AM", Key::HalfDay),
    ("B.C.", Key::DottedEra),
    ("BC", Key::Era),
    ("CC", Key::Century),
    ("DAY", Key::DayName),
    ("DDD", Key::DayOfYear),
    ("DD", Key::Day),
    ("DY", Key::ShortDayName),
    ("Day", Key::DayName),
    ("Dy", Key::ShortDayName),
    ("D", Key::Weekday),
    ("FF1", Key::Fraction(1)),
    ("FF2", Key::Fraction(2)),
    ("FF3", Key::Fraction(3)),
    ("FF4", Key::Fraction(4)),
    ("FF5", Key::Fraction(5)),
    ("FF6", Key::Fraction(6)),
    ("FX", Key::Exact),
    ("HH24", Key::Hour),
    ("HH12", Key::Hour12),
    ("HH", Key::Hour12),
    ("IDDD", Key::IsoDayOfYear),
    ("ID", Key::IsoWeekday),
    ("IW", Key::IsoWeek),
    ("IYYY", Key::IsoYear(4)),
    ("IYY", Key::IsoYear(3)),
    ("IY", Key::IsoYear(2)),
    ("I", Key::IsoYear(1)),
    ("J", Key::Julian),
    ("MI", Key::Minute),
    ("MM", Key::Month),
    ("MONTH", Key::MonthName),
    ("MON", Key::ShortMonthName),
    ("MS", Key::Fraction(3)),
    ("Month", Key::MonthName),
    ("Mon", Key::ShortMonthName),
    ("OF", Key::Offset),
    ("P.M.", Key::DottedHalfDay),
    ("PM", Key::HalfDay),
    ("Q", Key::Quarter),
    ("RM", Key::RomanMonth),
    ("SSSSS", Key::SecondOfDay),
    ("SSSS", Key::SecondOfDay),
    ("SS", Key::Second),
    ("TZH", Key::OffsetHours),
    ("TZM", Key::OffsetMinutes),
    ("TZ", Key::Zone),
    ("US", Key::Fraction(6)),
    ("WW", Key::Week),
    ("W", Key::WeekOfMonth),
    ("Y,YYY", Key::YearWithComma),
    ("YYYY", Key::Year(4)),
    ("YYY", Key::Year(3)),
    ("YY", Key::Year(2)),
    ("Y", Key::Year(1)),
];

/// How the letters of a name are written.
#[derive(Clone, Copy, Debug)]
enum Style {
    Upper,
    Title,
    Lower,
}

impl Style {
    fn apply(self, name: &str) -> String {
        match self {
            Self::Upper => name.to_ascii_uppercase(),
            Self::Title => name.into(),
            Self::Lower => name.to_ascii_lowercase(),
        }
    }
}

/// Finds what a pattern starts with, and its length.
fn find_key(pattern: &str) -> Option<(Key, Style, usize)> {
    KEYS.iter().find_map(|(name, key)| {
        let start = pattern.as_bytes().get(..name.len())?;
        let has_small = name.bytes().any(|b| b.is_ascii_lowercase());
        let style = if start == name.as_bytes() {
            if has_small {
                Style::Title
            } else {
                Style::Upper
            }
        } else if !has_small && start == name.to_ascii_lowercase().as_bytes() {
            Style::Lower
        } else {
            return None;
        };
        Some((*key, style, name.len()))
    })
}

/// Reads `FM` and `TM`. Returns whether it was the one or the other.
fn take_prefix(pattern: &mut &str) -> (bool, bool) {
    for (name, found) in [("FM", (true, false)), ("TM", (false, true))] {
        let start = pattern.get(..2).unwrap_or_default();
        if start == name || start == name.to_ascii_lowercase() {
            *pattern = &pattern[2..];
            return found;
        }
    }
    (false, false)
}

/// Reads what can follow a key: `TH`, `th` or `SP`, which does nothing. Returns whether it is in upper case.
fn take_ending(pattern: &mut &str) -> Option<Option<bool>> {
    [("TH", Some(true)), ("th", Some(false)), ("SP", None)]
        .into_iter()
        .find_map(|(name, is_upper)| {
            *pattern = pattern.strip_prefix(name)?;
            Some(is_upper)
        })
}

/// A time in parts. Those of a length of time can be negative.
struct Parts {
    is_interval: bool,
    has_zone: bool,
    year: i64,
    month: i64,
    day: i64,
    day_of_year: i64,
    /// From Sunday
    weekday: usize,
    hour: i64,
    minute: i64,
    second: i64,
    micros: i64,
}

impl Parts {
    fn of(value: &Value) -> Self {
        let of_moment = |micros: i64| {
            let time = DateTime::from_timestamp_micros(micros).expect("every value has a time");
            let time = time.naive_utc();
            Self {
                hour: time.hour().into(),
                minute: time.minute().into(),
                second: time.second().into(),
                micros: micros.rem_euclid(1_000_000),
                has_zone: matches!(value, Value::Timestamptz(_)),
                ..Self::of_day(time.date())
            }
        };
        let (months, days, micros) = match value {
            Value::Timestamptz(micros) | Value::Timestamp(micros) => return of_moment(*micros),
            Value::Date(day) => {
                let day = NaiveDate::from_epoch_days(*day).expect("every value has a day");
                return Self::of_day(day);
            }
            // Postgres takes it for a length of time.
            Value::Time(micros) => (0, 0, *micros),
            Value::Interval(span) => (span.months, span.days, span.micros),
            value => unreachable!("{value:?} is not a time"),
        };
        let (months, days) = (i64::from(months), i64::from(days));
        Self {
            is_interval: true,
            has_zone: false,
            year: months / 12,
            month: months % 12,
            day: days,
            day_of_year: months * 30 + days,
            weekday: 0,
            hour: micros / 3_600_000_000,
            minute: micros / 60_000_000 % 60,
            second: micros / 1_000_000 % 60,
            micros: micros % 1_000_000,
        }
    }

    fn of_day(date: NaiveDate) -> Self {
        Self {
            is_interval: false,
            // Postgres takes a day for the moment when it starts.
            has_zone: true,
            year: date.year().into(),
            month: date.month().into(),
            day: date.day().into(),
            day_of_year: date.ordinal().into(),
            weekday: date.weekday().num_days_from_sunday() as usize,
            hour: 0,
            minute: 0,
            second: 0,
            micros: 0,
        }
    }

    fn julian(&self) -> i64 {
        julian(self.year, self.month, self.day)
    }

    /// The year that the week belongs to, and the first day of that year's first week.
    fn iso_year(&self) -> (i64, i64) {
        let day = self.julian();
        let next = first_week(self.year + 1);
        let own = first_week(self.year);
        if day >= next {
            (self.year + 1, next)
        } else if day >= own {
            (self.year, own)
        } else {
            (self.year - 1, first_week(self.year - 1))
        }
    }
}

/// The number of a day, counted from one in antiquity. Also works for what isn't a day, which comes from lengths of time.
fn julian(year: i64, month: i64, day: i64) -> i64 {
    let (year, month) = match month > 2 {
        true => (year + 4_800, month + 1),
        false => (year + 4_799, month + 13),
    };
    let century = year / 100;
    year * 365 - 32_167 + year / 4 - century + century / 4 + 7_834 * month / 256 + day
}

/// The Monday of the week with January 4.
fn first_week(year: i64) -> i64 {
    let day = julian(year, 1, 4);
    day - day.rem_euclid(7)
}

pub(super) fn format(of: &Value, mut pattern: &str) -> Result<String, SqlError> {
    let parts = Parts::of(of);
    let mut result = String::new();
    while !pattern.is_empty() {
        let (is_short, is_local) = take_prefix(&mut pattern);
        let Some((key, style, len)) = find_key(pattern) else {
            pattern = read_plain(pattern, &mut result);
            continue;
        };
        pattern = &pattern[len..];
        let start = result.len();
        let is_number = write(&parts, key, style, (is_short, is_local), &mut result)?;
        if let Some(Some(is_upper)) = take_ending(&mut pattern)
            && is_number
            && result.len() > start
        {
            let ending = ordinal(&result[start..], is_upper)?;
            result.push_str(ending);
        }
        check_text_len(result.len())?;
    }
    check_text_len(result.len())?;
    Ok(result)
}

/// Writes one part. Returns whether it is a number that can have an ending.
fn write(
    of: &Parts,
    key: Key,
    style: Style,
    (is_short, is_local): (bool, bool),
    result: &mut String,
) -> Result<bool, SqlError> {
    let needs_day = matches!(
        key,
        Key::Era
            | Key::DottedEra
            | Key::DayName
            | Key::ShortDayName
            | Key::Weekday
            | Key::IsoWeekday
            | Key::MonthName
            | Key::ShortMonthName
            | Key::Offset
            | Key::OffsetHours
            | Key::OffsetMinutes
            | Key::Zone
    );
    if needs_day && of.is_interval {
        let message = "invalid format specification for an interval value";
        return Err(SqlError::new(code::INVALID_DATETIME, message)
            .hint("Intervals are not tied to specific calendar dates."));
    }
    // One more for the sign, unless there is no place at all.
    let number = |n: i64, width: usize| match is_short {
        true => n.to_string(),
        false => format!("{n:0width$}", width = width + usize::from(n < 0)),
    };
    let padded = |name: &str, width: usize| match is_short || is_local {
        true => style.apply(name),
        false => format!("{:width$}", style.apply(name)),
    };
    // The width comes from the year of the day, also for that of the week.
    let year_of = |year: i64, digits: u32| {
        let width = digits as usize + usize::from(of.year < 0);
        match digits {
            1 => (year % 10).to_string(),
            _ if is_short => (year % 10_i64.pow(digits.min(3))).to_string(),
            _ => format!("{:0width$}", year % 10_i64.pow(digits)),
        }
    };
    let text = match key {
        Key::Exact => return Ok(false),
        Key::Era | Key::DottedEra | Key::HalfDay | Key::DottedHalfDay => {
            let is_late = of.hour % 24 >= 12;
            let name = match (key, is_late) {
                // There are no years before the first one.
                (Key::Era, _) => "AD",
                (Key::DottedEra, _) => "A.D.",
                (Key::HalfDay, true) => "PM",
                (Key::HalfDay, false) => "AM",
                (_, true) => "P.M.",
                (_, false) => "A.M.",
            };
            result.push_str(&style.apply(name));
            return Ok(false);
        }
        // The time zone is always UTC.
        Key::Zone => {
            if of.has_zone {
                result.push_str(&style.apply("UTC"));
            }
            return Ok(false);
        }
        Key::Offset | Key::OffsetHours => {
            let is_short = is_short && key == Key::Offset;
            result.push_str(if is_short { "+0" } else { "+00" });
            return Ok(false);
        }
        Key::OffsetMinutes => {
            result.push_str("00");
            return Ok(false);
        }
        Key::DayName => {
            result.push_str(&padded(DAYS[of.weekday], 9));
            return Ok(false);
        }
        Key::ShortDayName => {
            result.push_str(&style.apply(&DAYS[of.weekday][..3]));
            return Ok(false);
        }
        Key::MonthName => {
            result.push_str(&padded(MONTHS[of.month as usize - 1], 9));
            return Ok(false);
        }
        Key::ShortMonthName => {
            result.push_str(&style.apply(&MONTHS[of.month as usize - 1][..3]));
            return Ok(false);
        }
        Key::RomanMonth => {
            let month = match of.month {
                0 if of.year == 0 => return Ok(false),
                0 if of.year > 0 => 12,
                0 => 1,
                month if month < 0 => month + 13,
                month => month,
            };
            let name = style.apply(ROMAN[month as usize - 1]);
            result.push_str(&match is_short {
                true => name,
                false => format!("{name:4}"),
            });
            return Ok(false);
        }
        Key::Hour12 => {
            let hour = match of.hour % 12 {
                0 => 12,
                hour => hour,
            };
            // The sign gets a place even if it doesn't show.
            let width = if of.hour < 0 { 3 } else { 2 };
            match is_short {
                true => hour.to_string(),
                false => format!("{hour:0width$}"),
            }
        }
        Key::Hour => number(of.hour, 2),
        Key::Minute => number(of.minute, 2),
        Key::Second => number(of.second, 2),
        Key::Fraction(digits) => {
            let n = of.micros / 10_i64.pow(6 - digits);
            format!("{n:0width$}", width = digits as usize)
        }
        Key::SecondOfDay => (of.hour * 3_600 + of.minute * 60 + of.second).to_string(),
        Key::Month => number(of.month, 2),
        Key::DayOfYear | Key::IsoDayOfYear => {
            let day = match key {
                Key::DayOfYear => of.day_of_year,
                _ => of.julian() - of.iso_year().1 + 1,
            };
            match is_short {
                true => day.to_string(),
                false => format!("{day:03}"),
            }
        }
        Key::Day if is_short => of.day.to_string(),
        Key::Day => format!("{:02}", of.day),
        Key::Weekday => (of.weekday + 1).to_string(),
        Key::IsoWeekday => (if of.weekday == 0 { 7 } else { of.weekday }).to_string(),
        Key::Week | Key::IsoWeek => {
            let week = match key {
                Key::Week => (of.day_of_year - 1) / 7 + 1,
                _ => (of.julian() - of.iso_year().1) / 7 + 1,
            };
            match is_short {
                true => week.to_string(),
                false => format!("{week:02}"),
            }
        }
        Key::WeekOfMonth => ((of.day - 1) / 7 + 1).to_string(),
        Key::Quarter if of.month == 0 => return Ok(false),
        Key::Quarter => ((of.month - 1) / 3 + 1).to_string(),
        Key::Century => {
            let century = match of.year {
                year if of.is_interval => year / 100,
                year => (year - 1) / 100 + 1,
            };
            number(century, 2)
        }
        Key::YearWithComma => {
            format!("{},{:03}", of.year / 1_000, of.year % 1_000)
        }
        Key::Year(4) | Key::IsoYear(4) => {
            let year = match key {
                Key::Year(_) => of.year,
                _ => of.iso_year().0,
            };
            let width = if of.year < 0 { 5 } else { 4 };
            match is_short {
                true => year.to_string(),
                false => format!("{year:0width$}"),
            }
        }
        Key::Year(digits) => year_of(of.year, digits),
        Key::IsoYear(digits) => year_of(of.iso_year().0, digits),
        Key::Julian => of.julian().to_string(),
    };
    result.push_str(&text);
    Ok(true)
}
