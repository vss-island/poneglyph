//! Functions of numbers, texts and times that need nothing but their arguments. They are listed in [`SIGNATURES`] with
//! the types that they take in Postgres.

mod floats;
mod hash;
mod statistics;
mod texts;

use std::sync::LazyLock;

use bigdecimal::num_bigint::{BigInt, Sign};
use bigdecimal::{BigDecimal, One, RoundingMode, Signed, ToPrimitive, Zero};
use chrono::{DateTime, Datelike, Days, Months, NaiveDate, NaiveDateTime, Timelike};
use jiff::civil;
use jiff::tz::{self, AmbiguousOffset, Offset, TimeZone, TimeZoneDatabase};
use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};
use sha2::{Sha224, Sha256, Sha384, Sha512};

use super::error::{SqlError, code};
use super::expr::{ArithOp, check_text_len, divide, multiply, no_distance};
use super::float::Double;
use super::format::{Number, date_from, format_number, format_time, moment_from, number_from};
use super::interval::{self, Interval};
use super::json::Json;
use super::logarithm::{self, BAD_LOGARITHM};
use super::pattern;
use super::value::{
    MAX_SCALE, MICROS_PER_DAY, Type, Value, check_numeric, date, integer, out_of_range,
};

pub(crate) use floats::Float;
pub(crate) use statistics::{Ordered, Statistic, check_percentile};
pub(crate) use texts::{format, split};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Pure {
    // Of numbers
    Round,
    Trunc,
    Ceil,
    Floor,
    Sign,
    Sqrt,
    Power,
    /// `<<`, by the type of the number.
    ShiftLeft(Type),
    ShiftRight(Type),
    Exp,
    Ln,
    Log,
    /// With a base.
    LogOf,
    Pi,
    // Of texts
    Substring,
    Left,
    Right,
    PadLeft,
    PadRight,
    Repeat,
    Replace,
    Translate,
    Trim,
    TrimLeft,
    TrimRight,
    Position,
    SplitPart,
    Reverse,
    Capitals,
    StartsWith,
    Ascii,
    Char,
    /// Of a 32-bit number.
    ShortHex,
    Hex,
    Md5,
    /// `to_char`
    Format,
    /// The same for a bigint.
    FormatLong,
    /// `to_number`, `to_date` and `to_timestamp` with a pattern.
    ReadNumber,
    ReadDate,
    ReadMoment,
    // With regular expressions
    RegexReplace,
    /// `regexp_match`: the groups of the first match.
    RegexMatch,
    /// Those of all matches, for `regexp_matches`, which returns a row for each.
    RegexMatches,
    RegexSplit,
    /// The same for `regexp_split_to_table`.
    RegexSplitRows,
    RegexCount,
    RegexInstr,
    RegexLike,
    /// `regexp_substr`
    RegexSubstring,
    /// `substring('abc' FROM 'b.')`
    RegexSubstringOf,
    // Of times
    /// `extract`, which gives a numeric.
    Extract,
    /// `date_part`, which gives a double precision.
    DatePart,
    DateTrunc,
    MakeDate,
    ToTimestamp,
    /// Whether it isn't `infinity`
    IsFinite,
    /// `age`: the time between two moments, in years, months and days.
    Age,
    JustifyDays,
    JustifyHours,
    JustifyInterval,
    /// `date_bin`: the start of the step that a moment is in.
    DateBin,
    /// A moment, a time or a length of time with another length added.
    Add,
    Subtract,
    /// A length of time by a number.
    Multiply,
    Divide,
    /// The first argument by the second one.
    MultiplyBy,
    // Of JSON
    /// `->`, with a name or a number
    JsonGet,
    JsonGetText,
    /// `#>`, with the names and numbers on the way
    JsonAt,
    JsonTextAt,
    JsonContains,
    JsonIsContained,
    /// Whether there are members, or texts in an array, of all names, or of one of them.
    JsonHasAll,
    JsonHasAny,
    JsonConcat,
    JsonRemove,
    JsonRemoveAt,
    JsonSet,
    JsonInsert,
    JsonKind,
    JsonLength,
    JsonStripNulls,
    JsonPretty,
    /// The items of an array, for the functions that return a row for each.
    JsonItems,
    JsonItemTexts,
    JsonNames,
    /// The same for a function that also returns the values.
    JsonMemberNames,
    JsonMemberValues,
    JsonMemberTexts,
    /// What is before and after the first `=` in each text of an array.
    OptionNames,
    OptionValues,
    /// `AT TIME ZONE`: what the clocks of a place show at a moment.
    InZone,
    /// The moment when the clocks of a place show something.
    OfZone,
    Float(Float),
    // Of the values of a group
    /// From the count and the sums, and from all values.
    OfSums(Statistic),
    OfList(Statistic),
    Bits(ArithOp),
    Ordered(Ordered),
    // More of numbers
    /// `div`: how many times a number goes into another one.
    WholeQuotient,
    /// `gcd` and `lcm`, by the type of the numbers.
    CommonDivisor(Type),
    CommonMultiple(Type),
    Factorial,
    Scale,
    LeastScale,
    TrimScale,
    /// `width_bucket`
    Bucket,
    // More of texts and bytes
    Overlay,
    /// The regular expression for a pattern of `SIMILAR TO`, with its escape character.
    Similar,
    /// With this many bits.
    Sha(u16),
    /// `hashtext`, and `hashtextextended` with a seed.
    Hash,
    GetByte,
    SetByte,
    // More of times
    MakeTime,
    MakeMoment(Type),
    MakeInterval,
}

/// The name of a function, the types that it takes, and the type of the result.
pub(super) type Signature = (&'static str, &'static [Type], Type, Pure);

/// If several of a name fit, the one with the most equal types is taken, and then the first one.
#[rustfmt::skip]
pub(super) const SIGNATURES: &[Signature] = {
    use Pure::*;
    use floats::Float::*;
    const TEXTS: Type = Type::TEXTS;
    use Type::{Bool, Bytea, Date, Double, Int4, Int8, Interval, Json, Jsonb, Numeric, Real, Text, Time, Timestamp, Timestamptz};
    &[
        ("round", &[Double], Double, Round),
        ("round", &[Numeric], Numeric, Round),
        ("round", &[Numeric, Int4], Numeric, Round),
        ("trunc", &[Double], Double, Trunc),
        ("trunc", &[Numeric], Numeric, Trunc),
        ("trunc", &[Numeric, Int4], Numeric, Trunc),
        ("ceil", &[Double], Double, Ceil),
        ("ceil", &[Numeric], Numeric, Ceil),
        ("ceiling", &[Double], Double, Ceil),
        ("ceiling", &[Numeric], Numeric, Ceil),
        ("floor", &[Double], Double, Floor),
        ("floor", &[Numeric], Numeric, Floor),
        ("sign", &[Double], Double, Sign),
        ("sign", &[Numeric], Numeric, Sign),
        ("sqrt", &[Double], Double, Sqrt),
        ("sqrt", &[Numeric], Numeric, Sqrt),
        ("power", &[Double, Double], Double, Power),
        ("power", &[Numeric, Numeric], Numeric, Power),
        ("pow", &[Double, Double], Double, Power),
        ("pow", &[Numeric, Numeric], Numeric, Power),
        ("exp", &[Double], Double, Exp),
        ("exp", &[Numeric], Numeric, Exp),
        ("ln", &[Double], Double, Ln),
        ("ln", &[Numeric], Numeric, Ln),
        ("log", &[Double], Double, Log),
        ("log", &[Numeric], Numeric, Log),
        ("log10", &[Double], Double, Log),
        ("log10", &[Numeric], Numeric, Log),
        ("log", &[Numeric, Numeric], Numeric, LogOf),
        ("pi", &[], Double, Pi),
        ("substr", &[Text, Int4], Text, Substring),
        ("substr", &[Text, Int4, Int4], Text, Substring),
        ("substring", &[Text, Text], Text, RegexSubstringOf),
        ("substring", &[Text, Int4], Text, Substring),
        ("substring", &[Text, Int4, Int4], Text, Substring),
        ("left", &[Text, Int4], Text, Left),
        ("right", &[Text, Int4], Text, Right),
        ("lpad", &[Text, Int4], Text, PadLeft),
        ("lpad", &[Text, Int4, Text], Text, PadLeft),
        ("rpad", &[Text, Int4], Text, PadRight),
        ("rpad", &[Text, Int4, Text], Text, PadRight),
        ("repeat", &[Text, Int4], Text, Repeat),
        ("replace", &[Text, Text, Text], Text, Replace),
        ("translate", &[Text, Text, Text], Text, Translate),
        ("btrim", &[Text], Text, Trim),
        ("btrim", &[Text, Text], Text, Trim),
        ("ltrim", &[Text], Text, TrimLeft),
        ("ltrim", &[Text, Text], Text, TrimLeft),
        ("rtrim", &[Text], Text, TrimRight),
        ("rtrim", &[Text, Text], Text, TrimRight),
        ("strpos", &[Text, Text], Int4, Position),
        ("position", &[Text, Text], Int4, Position),
        ("split_part", &[Text, Text, Int4], Text, SplitPart),
        ("reverse", &[Text], Text, Reverse),
        ("initcap", &[Text], Text, Capitals),
        ("starts_with", &[Text, Text], Bool, StartsWith),
        ("ascii", &[Text], Int4, Ascii),
        ("chr", &[Int4], Text, Char),
        ("to_hex", &[Int4], Text, ShortHex),
        ("to_hex", &[Int8], Text, Hex),
        ("md5", &[Text], Text, Md5),
        ("md5", &[Bytea], Text, Md5),
        ("to_char", &[Int4, Text], Text, Format),
        ("to_char", &[Int8, Text], Text, FormatLong),
        ("to_char", &[Numeric, Text], Text, Format),
        ("to_char", &[Real, Text], Text, Format),
        ("to_char", &[Double, Text], Text, Format),
        ("to_char", &[Timestamptz, Text], Text, Format),
        ("to_char", &[Timestamp, Text], Text, Format),
        ("to_char", &[Date, Text], Text, Format),
        ("to_char", &[Time, Text], Text, Format),
        ("to_char", &[Interval, Text], Text, Format),
        ("to_number", &[Text, Text], Numeric, ReadNumber),
        ("to_date", &[Text, Text], Date, ReadDate),
        ("to_timestamp", &[Text, Text], Timestamptz, ReadMoment),
        // Texts come before numbers here, because Postgres takes a text such as 'g' for one.
        ("regexp_replace", &[Text, Text, Text], Text, RegexReplace),
        ("regexp_replace", &[Text, Text, Text, Text], Text, RegexReplace),
        ("regexp_replace", &[Text, Text, Text, Int4], Text, RegexReplace),
        ("regexp_replace", &[Text, Text, Text, Int4, Int4], Text, RegexReplace),
        ("regexp_replace", &[Text, Text, Text, Int4, Int4, Text], Text, RegexReplace),
        ("regexp_match", &[Text, Text], TEXTS, RegexMatch),
        ("regexp_match", &[Text, Text, Text], TEXTS, RegexMatch),
        ("regexp_split_to_array", &[Text, Text], TEXTS, RegexSplit),
        ("regexp_split_to_array", &[Text, Text, Text], TEXTS, RegexSplit),
        ("regexp_count", &[Text, Text], Int4, RegexCount),
        ("regexp_count", &[Text, Text, Int4], Int4, RegexCount),
        ("regexp_count", &[Text, Text, Int4, Text], Int4, RegexCount),
        ("regexp_instr", &[Text, Text], Int4, RegexInstr),
        ("regexp_instr", &[Text, Text, Int4], Int4, RegexInstr),
        ("regexp_instr", &[Text, Text, Int4, Int4], Int4, RegexInstr),
        ("regexp_instr", &[Text, Text, Int4, Int4, Int4], Int4, RegexInstr),
        ("regexp_instr", &[Text, Text, Int4, Int4, Int4, Text], Int4, RegexInstr),
        ("regexp_instr", &[Text, Text, Int4, Int4, Int4, Text, Int4], Int4, RegexInstr),
        ("regexp_like", &[Text, Text], Bool, RegexLike),
        ("regexp_like", &[Text, Text, Text], Bool, RegexLike),
        ("regexp_substr", &[Text, Text], Text, RegexSubstring),
        ("regexp_substr", &[Text, Text, Int4], Text, RegexSubstring),
        ("regexp_substr", &[Text, Text, Int4, Int4], Text, RegexSubstring),
        ("regexp_substr", &[Text, Text, Int4, Int4, Text], Text, RegexSubstring),
        ("regexp_substr", &[Text, Text, Int4, Int4, Text, Int4], Text, RegexSubstring),
        ("extract", &[Text, Timestamptz], Numeric, Extract),
        ("extract", &[Text, Timestamp], Numeric, Extract),
        ("extract", &[Text, Date], Numeric, Extract),
        ("extract", &[Text, Time], Numeric, Extract),
        ("extract", &[Text, Interval], Numeric, Extract),
        ("date_part", &[Text, Timestamptz], Double, DatePart),
        ("date_part", &[Text, Timestamp], Double, DatePart),
        ("date_part", &[Text, Date], Double, DatePart),
        ("date_part", &[Text, Time], Double, DatePart),
        ("date_part", &[Text, Interval], Double, DatePart),
        ("date_trunc", &[Text, Timestamptz], Timestamptz, DateTrunc),
        ("date_trunc", &[Text, Timestamp], Timestamp, DateTrunc),
        ("date_trunc", &[Text, Interval], Interval, DateTrunc),
        ("age", &[Timestamptz, Timestamptz], Interval, Age),
        ("age", &[Timestamp, Timestamp], Interval, Age),
        ("justify_days", &[Interval], Interval, JustifyDays),
        ("justify_hours", &[Interval], Interval, JustifyHours),
        ("justify_interval", &[Interval], Interval, JustifyInterval),
        ("date_bin", &[Interval, Timestamptz, Timestamptz], Timestamptz, DateBin),
        ("date_bin", &[Interval, Timestamp, Timestamp], Timestamp, DateBin),
        ("timezone", &[Text, Timestamptz], Timestamp, InZone),
        ("timezone", &[Text, Timestamp], Timestamptz, OfZone),
        ("date_trunc", &[Text, Timestamptz, Text], Timestamptz, DateTrunc),
        ("json_typeof", &[Json], Text, JsonKind),
        ("jsonb_typeof", &[Jsonb], Text, JsonKind),
        ("json_array_length", &[Json], Int4, JsonLength),
        ("jsonb_array_length", &[Jsonb], Int4, JsonLength),
        ("json_strip_nulls", &[Json], Json, JsonStripNulls),
        ("jsonb_strip_nulls", &[Jsonb], Jsonb, JsonStripNulls),
        ("jsonb_pretty", &[Jsonb], Text, JsonPretty),
        ("jsonb_set", &[Jsonb, TEXTS, Jsonb], Jsonb, JsonSet),
        ("jsonb_set", &[Jsonb, TEXTS, Jsonb, Bool], Jsonb, JsonSet),
        ("jsonb_insert", &[Jsonb, TEXTS, Jsonb], Jsonb, JsonInsert),
        ("jsonb_insert", &[Jsonb, TEXTS, Jsonb, Bool], Jsonb, JsonInsert),
        ("jsonb_contains", &[Jsonb, Jsonb], Bool, JsonContains),
        ("isfinite", &[Date], Bool, IsFinite),
        ("isfinite", &[Timestamp], Bool, IsFinite),
        ("isfinite", &[Timestamptz], Bool, IsFinite),
        ("isfinite", &[Interval], Bool, IsFinite),
        ("make_date", &[Int4, Int4, Int4], Date, MakeDate),
        ("to_timestamp", &[Double], Timestamptz, ToTimestamp),
        ("make_time", &[Int4, Int4, Double], Time, MakeTime),
        ("make_timestamp", &[Int4, Int4, Int4, Int4, Int4, Double], Timestamp, MakeMoment(Timestamp)),
        ("make_timestamptz", &[Int4, Int4, Int4, Int4, Int4, Double], Timestamptz, MakeMoment(Timestamptz)),
        ("make_timestamptz", &[Int4, Int4, Int4, Int4, Int4, Double, Text], Timestamptz, MakeMoment(Timestamptz)),
        ("make_interval", &[Int4, Int4, Int4, Int4, Int4, Int4, Double], Interval, MakeInterval),
        ("sin", &[Double], Double, Pure::Float(Sin)),
        ("cos", &[Double], Double, Pure::Float(Cos)),
        ("tan", &[Double], Double, Pure::Float(Tan)),
        ("cot", &[Double], Double, Pure::Float(Cot)),
        ("asin", &[Double], Double, Pure::Float(Asin)),
        ("acos", &[Double], Double, Pure::Float(Acos)),
        ("atan", &[Double], Double, Pure::Float(Atan)),
        ("atan2", &[Double, Double], Double, Pure::Float(AtanOf)),
        ("sinh", &[Double], Double, Pure::Float(Sinh)),
        ("cosh", &[Double], Double, Pure::Float(Cosh)),
        ("tanh", &[Double], Double, Pure::Float(Tanh)),
        ("asinh", &[Double], Double, Pure::Float(Asinh)),
        ("acosh", &[Double], Double, Pure::Float(Acosh)),
        ("atanh", &[Double], Double, Pure::Float(Atanh)),
        ("degrees", &[Double], Double, Pure::Float(Degrees)),
        ("radians", &[Double], Double, Pure::Float(Radians)),
        ("cbrt", &[Double], Double, Pure::Float(CubeRoot)),
        ("div", &[Numeric, Numeric], Numeric, WholeQuotient),
        ("gcd", &[Int4, Int4], Int4, CommonDivisor(Int4)),
        ("gcd", &[Int8, Int8], Int8, CommonDivisor(Int8)),
        ("gcd", &[Numeric, Numeric], Numeric, CommonDivisor(Numeric)),
        ("lcm", &[Int4, Int4], Int4, CommonMultiple(Int4)),
        ("lcm", &[Int8, Int8], Int8, CommonMultiple(Int8)),
        ("lcm", &[Numeric, Numeric], Numeric, CommonMultiple(Numeric)),
        ("factorial", &[Int8], Numeric, Factorial),
        ("scale", &[Numeric], Int4, Scale),
        ("min_scale", &[Numeric], Int4, LeastScale),
        ("trim_scale", &[Numeric], Numeric, TrimScale),
        ("width_bucket", &[Double, Double, Double, Int4], Int4, Bucket),
        ("width_bucket", &[Numeric, Numeric, Numeric, Int4], Int4, Bucket),
        ("overlay", &[Text, Text, Int4], Text, Overlay),
        ("overlay", &[Text, Text, Int4, Int4], Text, Overlay),
        ("similar_to_escape", &[Text], Text, Similar),
        ("similar_to_escape", &[Text, Text], Text, Similar),
        ("sha224", &[Bytea], Bytea, Sha(224)),
        ("sha256", &[Bytea], Bytea, Sha(256)),
        ("sha384", &[Bytea], Bytea, Sha(384)),
        ("sha512", &[Bytea], Bytea, Sha(512)),
        ("hashtext", &[Text], Int4, Hash),
        ("hashtextextended", &[Text, Int8], Int8, Hash),
        ("get_byte", &[Bytea, Int4], Int4, GetByte),
        ("set_byte", &[Bytea, Int4, Int4], Bytea, SetByte),
    ]
};

/// The operators for bits, moments, lengths of time and JSON.
#[rustfmt::skip]
pub(super) const OPERATORS: &[Signature] = {
    use Pure::*;
    const TEXTS: Type = Type::TEXTS;
    use Type::{Bool, Date, Double, Int2, Int4, Int8, Interval, Json, Jsonb, Text, Time, Timestamp, Timestamptz};
    &[
        ("<<", &[Int2, Int4], Int2, ShiftLeft(Int2)),
        ("<<", &[Int4, Int4], Int4, ShiftLeft(Int4)),
        ("<<", &[Int8, Int4], Int8, ShiftLeft(Int8)),
        (">>", &[Int2, Int4], Int2, ShiftRight(Int2)),
        (">>", &[Int4, Int4], Int4, ShiftRight(Int4)),
        (">>", &[Int8, Int4], Int8, ShiftRight(Int8)),
        ("->", &[Json, Text], Json, JsonGet),
        ("->", &[Json, Int4], Json, JsonGet),
        ("->>", &[Json, Text], Text, JsonGetText),
        ("->>", &[Json, Int4], Text, JsonGetText),
        ("#>", &[Json, TEXTS], Json, JsonAt),
        ("#>>", &[Json, TEXTS], Text, JsonTextAt),
        ("->", &[Jsonb, Text], Jsonb, JsonGet),
        ("->", &[Jsonb, Int4], Jsonb, JsonGet),
        ("->>", &[Jsonb, Text], Text, JsonGetText),
        ("->>", &[Jsonb, Int4], Text, JsonGetText),
        ("#>", &[Jsonb, TEXTS], Jsonb, JsonAt),
        ("#>>", &[Jsonb, TEXTS], Text, JsonTextAt),
        ("@>", &[Jsonb, Jsonb], Bool, JsonContains),
        ("<@", &[Jsonb, Jsonb], Bool, JsonIsContained),
        ("?", &[Jsonb, Text], Bool, JsonHasAll),
        ("?|", &[Jsonb, TEXTS], Bool, JsonHasAny),
        ("?&", &[Jsonb, TEXTS], Bool, JsonHasAll),
        ("||", &[Jsonb, Jsonb], Jsonb, JsonConcat),
        ("-", &[Jsonb, Text], Jsonb, JsonRemove),
        ("-", &[Jsonb, Int4], Jsonb, JsonRemove),
        ("-", &[Jsonb, TEXTS], Jsonb, JsonRemove),
        ("#-", &[Jsonb, TEXTS], Jsonb, JsonRemoveAt),
        ("+", &[Timestamptz, Interval], Timestamptz, Add),
        ("+", &[Interval, Timestamptz], Timestamptz, Add),
        ("+", &[Timestamp, Interval], Timestamp, Add),
        ("+", &[Interval, Timestamp], Timestamp, Add),
        ("+", &[Date, Interval], Timestamp, Add),
        ("+", &[Interval, Date], Timestamp, Add),
        ("+", &[Time, Interval], Time, Add),
        ("+", &[Interval, Time], Time, Add),
        ("+", &[Interval, Interval], Interval, Add),
        ("-", &[Timestamptz, Interval], Timestamptz, Subtract),
        ("-", &[Timestamptz, Timestamptz], Interval, Subtract),
        ("-", &[Timestamp, Interval], Timestamp, Subtract),
        ("-", &[Timestamp, Timestamp], Interval, Subtract),
        ("-", &[Date, Interval], Timestamp, Subtract),
        ("-", &[Time, Interval], Time, Subtract),
        ("-", &[Time, Time], Interval, Subtract),
        ("-", &[Interval, Interval], Interval, Subtract),
        ("*", &[Interval, Double], Interval, Multiply),
        ("*", &[Double, Interval], Interval, MultiplyBy),
        ("/", &[Interval, Double], Interval, Divide),
    ]
};

impl Pure {
    /// Whether it finds the places of matches and their parts, which can take long for a short text.
    pub fn divides_matches(self) -> bool {
        matches!(
            self,
            Self::RegexReplace
                | Self::RegexMatch
                | Self::RegexMatches
                | Self::RegexSplit
                | Self::RegexSplitRows
                | Self::RegexCount
                | Self::RegexInstr
                | Self::RegexSubstring
                | Self::RegexSubstringOf
        )
    }

    /// Computes the result. None of the arguments is null.
    pub fn call(self, args: &[Value]) -> Result<Value, SqlError> {
        use Value::{Int, Text};
        let text = |text: String| Ok(Text(text));
        match (self, args) {
            (Self::Pi, _) => Ok(Value::Double(Double(std::f64::consts::PI))),
            // Like in Postgres, only the last bits of the distance count.
            (Self::ShiftLeft(ty), [Int(n), Int(by)]) => Ok(Int(match ty {
                Type::Int8 => n.wrapping_shl(*by as u32),
                Type::Int4 => (*n as i32).wrapping_shl(*by as u32).into(),
                _ => ((*n as i32).wrapping_shl(*by as u32) as i16).into(),
            })),
            (Self::ShiftRight(ty), [Int(n), Int(by)]) => Ok(Int(match ty {
                Type::Int8 => n.wrapping_shr(*by as u32),
                _ => (*n as i32).wrapping_shr(*by as u32).into(),
            })),
            (Self::MakeDate, [Int(year), Int(month), Int(day)]) => {
                let part = |n: &i64| u32::try_from(*n).ok();
                let day = part(month).zip(part(day)).and_then(|(month, day)| {
                    let year = i32::try_from(*year).ok().filter(|year| *year >= 1)?;
                    NaiveDate::from_ymd_opt(year, month, day)
                });
                let day = day.ok_or_else(|| {
                    SqlError::new(code::DATETIME_OUT_OF_RANGE, "date field value out of range")
                })?;
                date(day.to_epoch_days().into())
            }
            (Self::IsFinite, [of]) => Ok(Value::Bool(of.infinite().is_none())),
            // The items can be infinite, and nulls.
            (Self::Ordered(ordered), [Value::Array(list), places @ ..]) => {
                ordered.call(list, places.first())
            }
            (_, args) if args.iter().any(|arg| arg.infinite().is_some()) => self.of_infinite(args),
            (Self::Float(function), [Value::Double(n), rest @ ..]) => match rest {
                [Value::Double(other)] => function.call(n.0, other.0),
                _ => function.call(n.0, 0.0),
            },
            (Self::OfSums(statistic), sums) => statistic.of_sums(sums),
            (Self::OfList(statistic), [Value::Array(list)]) => statistic.of_list(list),
            (Self::Bits(op), [Value::Array(list)]) => Ok(statistics::of_bits(op, list)),
            (Self::Bucket, [n, low, high, Int(count)]) => bucket(n, low, high, *count),
            (Self::Factorial, [Int(n)]) => factorial(*n),
            (Self::CommonDivisor(ty) | Self::CommonMultiple(ty), [Int(a), Int(b)]) => {
                let divisor = common_divisor(a.unsigned_abs(), b.unsigned_abs());
                let result = match self {
                    Self::CommonDivisor(_) => i128::from(divisor),
                    _ if divisor == 0 => 0,
                    _ => i128::from(a.unsigned_abs() / divisor) * i128::from(b.unsigned_abs()),
                };
                let result = i64::try_from(result).map_err(|_| out_of_range(ty))?;
                integer(result, ty)
            }
            (Self::Overlay, [Text(of), Text(new), Int(start), count @ ..]) => {
                let count = match count {
                    [Int(count)] => Some(*count),
                    _ => None,
                };
                texts::overlay(of, new, *start, count)
            }
            (Self::Similar, [Text(pattern), escape @ ..]) => match escape {
                [Text(escape)] => texts::similar(pattern, escape),
                _ => texts::similar(pattern, "\\"),
            },
            (Self::Sha(bits), [Value::Bytea(bytes)]) => Ok(Value::Bytea(match bits {
                224 => Sha224::digest(bytes).to_vec(),
                256 => Sha256::digest(bytes).to_vec(),
                384 => Sha384::digest(bytes).to_vec(),
                _ => Sha512::digest(bytes).to_vec(),
            })),
            (Self::Hash, [Text(text), seed @ ..]) => Ok(Int(match seed {
                [Int(seed)] => hash::hash(text.as_bytes(), *seed as u64) as i64,
                _ => i64::from(hash::hash(text.as_bytes(), 0) as i32),
            })),
            (Self::GetByte | Self::SetByte, [Value::Bytea(bytes), Int(index), new @ ..]) => {
                let place = usize::try_from(*index).ok().filter(|i| *i < bytes.len());
                let Some(place) = place else {
                    let last = bytes.len() as i64 - 1;
                    let message = format!("index {index} out of valid range, 0..{last}");
                    return Err(SqlError::new(code::BAD_SUBSCRIPT, message));
                };
                Ok(match new {
                    [Int(new)] => {
                        let mut bytes = bytes.clone();
                        bytes[place] = *new as u8;
                        Value::Bytea(bytes)
                    }
                    _ => Int(bytes[place].into()),
                })
            }
            (Self::MakeTime, [Int(hour), Int(minute), Value::Double(second)]) => {
                time_of(*hour, *minute, second.0).map(Value::Time)
            }
            (
                Self::MakeMoment(ty),
                [
                    year,
                    month,
                    day,
                    Int(hour),
                    Int(minute),
                    Value::Double(second),
                    zone @ ..,
                ],
            ) => {
                let day = Self::MakeDate.call(&[year.clone(), month.clone(), day.clone()])?;
                let Value::Date(day) = day else {
                    unreachable!("it makes a date");
                };
                let time = time_of(*hour, *minute, second.0)?;
                let micros = i64::from(day) * MICROS_PER_DAY + time;
                match zone {
                    [Text(zone)] => of_zone(micros, &zone_named(zone)?),
                    _ => moment(micros, ty),
                }
            }
            (
                Self::MakeInterval,
                [
                    Int(years),
                    Int(months),
                    Int(weeks),
                    Int(days),
                    Int(hours),
                    Int(minutes),
                    Value::Double(seconds),
                ],
            ) => {
                let whole = |n: i64| i32::try_from(n).map_err(|_| interval::out_of_range());
                let seconds = (seconds.0 * 1e6).round_ties_even();
                // The first number that is too large is a power of two, so this comparison is exact.
                if !(seconds >= i64::MIN as f64 && seconds < -(i64::MIN as f64)) {
                    return Err(interval::out_of_range());
                }
                let micros = (hours * 60 + minutes) * 60_000_000;
                let micros = micros.checked_add(seconds as i64);
                Ok(Value::Interval(Interval {
                    months: whole(years * 12 + months)?,
                    days: whole(weeks * 7 + days)?,
                    micros: micros.ok_or_else(interval::out_of_range)?,
                }))
            }
            (Self::ToTimestamp, [Value::Double(seconds)]) if seconds.0.is_infinite() => {
                Ok(Value::infinity(Type::Timestamptz, seconds.0 > 0.0))
            }
            (Self::ToTimestamp, [Value::Double(seconds)]) => {
                let micros = (seconds.0 * 1e6).round_ties_even();
                let time = (micros.abs() < 9e18).then_some(micros as i64);
                time.map_or_else(
                    || Err(time_out_of_range(Type::Timestamptz)),
                    |t| moment(t, Type::Timestamptz),
                )
            }
            (
                Self::JsonGet
                | Self::JsonGetText
                | Self::JsonAt
                | Self::JsonTextAt
                | Self::JsonContains
                | Self::JsonIsContained
                | Self::JsonHasAll
                | Self::JsonHasAny
                | Self::JsonConcat
                | Self::JsonRemove
                | Self::JsonRemoveAt
                | Self::JsonSet
                | Self::JsonInsert
                | Self::JsonKind
                | Self::JsonLength
                | Self::JsonStripNulls
                | Self::JsonPretty
                | Self::JsonItems
                | Self::JsonItemTexts
                | Self::JsonNames
                | Self::JsonMemberNames
                | Self::JsonMemberValues
                | Self::JsonMemberTexts,
                [of, rest @ ..],
            ) => self.of_json(of, rest),
            (Self::OptionNames | Self::OptionValues, [Value::Array(options)]) => {
                let of_option = |option: &Value| {
                    let Text(option) = option else {
                        return Value::Null;
                    };
                    let (name, value) = match option.split_once('=') {
                        Some((name, value)) => (name, Some(value)),
                        None => (option.as_str(), None),
                    };
                    let wanted = match self {
                        Self::OptionNames => Some(name),
                        _ => value,
                    };
                    wanted.map_or(Value::Null, |text| Text(text.into()))
                };
                Ok(Value::Array(options.iter().map(of_option).collect()))
            }
            (Self::Format, [of, Text(pattern)]) => {
                let number = match of {
                    Int(n) => Number::Int4(*n),
                    Value::Numeric(n) => Number::Numeric(n),
                    Value::Real(n) => Number::Real(n.0.into()),
                    Value::Double(n) => Number::Double(n.0),
                    of => return format_time(of, pattern),
                };
                format_number(number, pattern)
            }
            (Self::FormatLong, [Int(n), Text(pattern)]) => format_number(Number::Int8(*n), pattern),
            (Self::ReadNumber, [Text(text), Text(pattern)]) => match number_from(text, pattern)? {
                // `V` in the pattern
                (Value::Numeric(n), Some(exponent)) => {
                    let factor = power(&10.into(), &exponent.into())?;
                    check_numeric(multiply(n, factor)).map(Value::Numeric)
                }
                (number, _) => Ok(number),
            },
            (Self::ReadDate, [Text(text), Text(pattern)]) => date_from(text, pattern),
            (Self::ReadMoment, [Text(text), Text(pattern)]) => moment_from(text, pattern),
            (
                Self::RegexReplace
                | Self::RegexMatch
                | Self::RegexMatches
                | Self::RegexSplit
                | Self::RegexSplitRows
                | Self::RegexCount
                | Self::RegexInstr
                | Self::RegexLike
                | Self::RegexSubstring
                | Self::RegexSubstringOf,
                args,
            ) => pattern::call(self, args),
            (Self::Add, [Value::Interval(a), Value::Interval(b)]) => {
                a.plus(*b).map(Value::Interval)
            }
            (Self::Add, [Value::Interval(by), of] | [of, Value::Interval(by)]) => shift(of, *by),
            (Self::Subtract, [Value::Interval(a), Value::Interval(b)]) => {
                a.minus(*b).map(Value::Interval)
            }
            (Self::Subtract, [of, Value::Interval(by)]) => {
                let by = by.negated().ok_or_else(interval::out_of_range)?;
                shift(of, by)
            }
            (Self::Subtract, [Value::Time(a), Value::Time(b)]) => {
                Ok(Value::Interval(Interval::of_micros(a - b)))
            }
            (
                Self::Subtract,
                [Value::Timestamp(a), Value::Timestamp(b)]
                | [Value::Timestamptz(a), Value::Timestamptz(b)],
            ) => Ok(Value::Interval(Interval::between(a - b))),
            (Self::Multiply, [Value::Interval(span), Value::Double(n)])
            | (Self::MultiplyBy, [Value::Double(n), Value::Interval(span)]) => {
                span.times(n.0).map(Value::Interval)
            }
            (Self::Divide, [Value::Interval(span), Value::Double(n)]) => {
                span.divided(n.0).map(Value::Interval)
            }
            (Self::JustifyDays, [Value::Interval(span)]) => span.with_months().map(Value::Interval),
            (Self::JustifyHours, [Value::Interval(span)]) => span.with_days().map(Value::Interval),
            (Self::JustifyInterval, [Value::Interval(span)]) => {
                span.justified().map(Value::Interval)
            }
            (
                Self::Age,
                [Value::Timestamp(a), Value::Timestamp(b)]
                | [Value::Timestamptz(a), Value::Timestamptz(b)],
            ) => age(*a, *b).map(Value::Interval),
            (Self::DateBin, [Value::Interval(step), of, start]) => date_bin(*step, of, start),
            (Self::Extract | Self::DatePart, [Text(field), Value::Interval(span)]) => {
                let n = part_of_interval(field, *span)?;
                match self {
                    Self::Extract => Ok(Value::Numeric(n)),
                    _ => Value::Numeric(n).cast(Type::Numeric, Type::Double),
                }
            }
            (Self::DateTrunc, [Text(unit), Value::Interval(span)]) => {
                truncated_interval(unit, *span).map(Value::Interval)
            }
            (Self::Extract | Self::DatePart, [Text(field), of]) => {
                let n = part_of_time(field, of, self == Self::DatePart)?;
                match self {
                    Self::Extract => Ok(Value::Numeric(n)),
                    _ => Value::Numeric(n).cast(Type::Numeric, Type::Double),
                }
            }
            (Self::DateTrunc, [Text(unit), of]) => truncated(unit, of),
            (Self::DateTrunc, [Text(unit), Value::Timestamptz(t), Text(zone)]) => {
                let zone = zone_named(zone)?;
                let local = in_zone(*t, &zone)?;
                match (truncated(unit, &local)?, local) {
                    // When the clocks go back, an hour comes twice, and this stays in the same one.
                    (Value::Timestamp(start), Value::Timestamp(local))
                        if size_of_unit(unit).is_some_and(|size| size < MICROS_PER_DAY) =>
                    {
                        moment(t - (local - start), Type::Timestamptz)
                    }
                    (Value::Timestamp(t), _) => of_zone(t, &zone),
                    (other, _) => Ok(other),
                }
            }
            (Self::InZone, [Text(zone), Value::Timestamptz(t)]) => in_zone(*t, &zone_named(zone)?),
            (Self::OfZone, [Text(zone), Value::Timestamp(t)]) => of_zone(*t, &zone_named(zone)?),
            (_, [Value::Double(n), rest @ ..]) => {
                let other = match rest {
                    [Value::Double(other)] => other.0,
                    _ => 0.0,
                };
                self.of_floats(n.0, other)
            }
            (_, [Value::Numeric(n), rest @ ..]) => self.of_numerics(n, rest),
            (Self::Md5, [Text(text)]) => Ok(md5(text.as_bytes())),
            (Self::Md5, [Value::Bytea(bytes)]) => Ok(md5(bytes)),
            (Self::Char, [Int(n)]) => {
                let refuse = |message| Err(SqlError::new(code::TOO_LARGE, message));
                match u32::try_from(*n).ok() {
                    None => {
                        let message = "character number must be positive";
                        Err(SqlError::new(code::INVALID_PARAMETER, message))
                    }
                    Some(0) => refuse("null character not permitted"),
                    Some(n) => match char::from_u32(n) {
                        Some(c) => text(c.into()),
                        None => refuse("requested character not valid for encoding"),
                    },
                }
            }
            (Self::ShortHex, [Int(n)]) => text(format!("{:x}", *n as i32)),
            (Self::Hex, [Int(n)]) => text(format!("{n:x}")),
            (Self::Ascii, [Text(text)]) => {
                let first = text.chars().next();
                Ok(Int(first.map_or(0, |c| u32::from(c).into())))
            }
            (Self::Substring, [Text(of), Int(start), rest @ ..]) => {
                let end = match rest {
                    [Int(len)] if *len < 0 => {
                        let message = "negative substring length not allowed";
                        return Err(SqlError::new("22011", message));
                    }
                    [Int(len)] => start + len,
                    _ => i64::MAX,
                };
                let from = (*start).max(1);
                let count = (end - from).max(0) as usize;
                text(of.chars().skip(from as usize - 1).take(count).collect())
            }
            (Self::Left | Self::Right, [Text(of), Int(n)]) => {
                let len = of.chars().count() as i64;
                let count = if *n < 0 { len + n } else { *n }.clamp(0, len) as usize;
                let skipped = match self {
                    Self::Left => 0,
                    _ => len as usize - count,
                };
                text(of.chars().skip(skipped).take(count).collect())
            }
            (Self::PadLeft | Self::PadRight, [Text(of), Int(width), rest @ ..]) => {
                let width = usize::try_from(*width).unwrap_or(0);
                let fill = match rest {
                    [Text(fill)] => fill,
                    _ => " ",
                };
                let len = of.chars().count();
                if width <= len || fill.is_empty() {
                    return text(of.chars().take(width).collect());
                }
                check_text_len(width)?;
                let padding = fill.chars().cycle().take(width - len).collect::<String>();
                check_text_len(padding.len() + of.len())?;
                text(match self {
                    Self::PadLeft => padding + of,
                    _ => format!("{of}{padding}"),
                })
            }
            (Self::Repeat, [Text(of), Int(count)]) => {
                let count = usize::try_from(*count).unwrap_or(0);
                check_text_len(of.len().saturating_mul(count))?;
                text(of.repeat(count))
            }
            (Self::Replace, [Text(of), Text(from), Text(to)]) => {
                if from.is_empty() {
                    return text(of.clone());
                }
                let count = of.matches(from.as_str()).count();
                check_text_len(of.len() - count * from.len() + count.saturating_mul(to.len()))?;
                text(of.replace(from.as_str(), to))
            }
            (Self::Translate, [Text(of), Text(from), Text(to)]) => {
                let to: Vec<_> = to.chars().collect();
                let mut new = std::collections::HashMap::new();
                for (index, c) in from.chars().enumerate() {
                    new.entry(c).or_insert_with(|| to.get(index).copied());
                }
                let translated = of.chars();
                let translated: String = translated
                    .filter_map(|c| new.get(&c).copied().unwrap_or(Some(c)))
                    .collect();
                check_text_len(translated.len())?;
                text(translated)
            }
            (Self::Trim | Self::TrimLeft | Self::TrimRight, [Text(of), rest @ ..]) => {
                let characters: Vec<_> = match rest {
                    [Text(characters)] => characters.chars().collect(),
                    _ => vec![' '],
                };
                let mut of = of.as_str();
                if self != Self::TrimRight {
                    of = of.trim_start_matches(&characters[..]);
                }
                if self != Self::TrimLeft {
                    of = of.trim_end_matches(&characters[..]);
                }
                text(of.into())
            }
            (Self::Position, [Text(of), Text(part)]) => {
                let at = of.find(part.as_str());
                Ok(Int(at.map_or(0, |at| of[..at].chars().count() as i64 + 1)))
            }
            (Self::SplitPart, [Text(_), Text(_), Int(0)]) => {
                let message = "field position must not be zero";
                Err(SqlError::new(code::INVALID_PARAMETER, message))
            }
            (Self::SplitPart, [Text(of), Text(by), Int(n)]) => {
                let index = n.unsigned_abs() as usize - 1;
                let part = match (by.is_empty(), *n > 0) {
                    (true, _) => (index == 0).then_some(of.as_str()),
                    (_, true) => of.split(by.as_str()).nth(index),
                    // Postgres splits from the start here too.
                    (_, false) => {
                        let parts: Vec<_> = of.split(by.as_str()).collect();
                        parts.into_iter().rev().nth(index)
                    }
                };
                text(part.unwrap_or_default().into())
            }
            (Self::Reverse, [Text(of)]) => text(of.chars().rev().collect()),
            (Self::Capitals, [Text(of)]) => {
                let mut is_first = true;
                let mut new = String::with_capacity(of.len());
                for c in of.chars() {
                    match is_first {
                        true => new.extend(c.to_uppercase()),
                        false => new.extend(c.to_lowercase()),
                    }
                    is_first = !c.is_alphanumeric();
                }
                text(new)
            }
            (Self::StartsWith, [Text(of), Text(start)]) => {
                Ok(Value::Bool(of.starts_with(start.as_str())))
            }
            _ => unreachable!("{self:?} of {args:?}"),
        }
    }

    fn of_json(self, of: &Value, rest: &[Value]) -> Result<Value, SqlError> {
        use Value::{Int, Text};
        let json = Json::of(of).expect("the first argument is JSON");
        let found = |found: Option<Json>, as_text| match found {
            None => Ok(Value::Null),
            Some(json) if as_text => json.to_text(),
            Some(json) => Ok(json.to_value()),
        };
        let is_text = matches!(self, Self::JsonGetText | Self::JsonTextAt);
        match (self, of, rest) {
            (Self::JsonGet | Self::JsonGetText, _, [Value::Text(name)]) => {
                return found(json.member(name)?, is_text);
            }
            (Self::JsonGet | Self::JsonGetText, _, [Value::Int(index)]) => {
                return found(json.item(*index), is_text);
            }
            (Self::JsonAt | Self::JsonTextAt, _, [Value::Array(path)]) => {
                return found(json.at(path)?, is_text);
            }
            (Self::JsonKind, _, _) => return Ok(json.kind().name().into()),
            (Self::JsonLength, _, _) => return json.len().map(Value::Int),
            (Self::JsonItems, _, _) => return json.items(false),
            (Self::JsonItemTexts, _, _) => return json.items(true),
            (Self::JsonNames, _, _) => return json.names("object_keys"),
            (Self::JsonMemberNames, _, _) => return json.names("each"),
            (Self::JsonMemberValues, _, _) => return json.member_values(false),
            (Self::JsonMemberTexts, _, _) => return json.member_values(true),
            (Self::JsonStripNulls, Value::Text(_), _) => return json.without_nulls(),
            _ => {}
        }
        let Value::Jsonb(json) = of else {
            unreachable!("{self:?} of {of:?}");
        };
        let changed = match (self, rest) {
            (Self::JsonContains, [Value::Jsonb(other)]) => {
                return Ok(Value::Bool(json.contains(other)));
            }
            (Self::JsonIsContained, [Value::Jsonb(other)]) => {
                return Ok(Value::Bool(other.contains(json)));
            }
            (Self::JsonHasAll, [Value::Text(name)]) => {
                return Ok(Value::Bool(json.has_name(name)));
            }
            (Self::JsonHasAll | Self::JsonHasAny, [Value::Array(names)]) => {
                // Those that are null don't count.
                let mut names = names.iter().filter_map(|name| match name {
                    Text(name) => Some(name),
                    _ => None,
                });
                return Ok(Value::Bool(match self {
                    Self::JsonHasAll => names.all(|name| json.has_name(name)),
                    _ => names.any(|name| json.has_name(name)),
                }));
            }
            (Self::JsonPretty, _) => return json.pretty().map(Text),
            (Self::JsonConcat, [Value::Jsonb(other)]) => json.concat(other),
            (Self::JsonRemove, [name @ Text(_)]) => json.without_names(std::slice::from_ref(name)),
            (Self::JsonRemove, [Value::Array(names)]) => json.without_names(names),
            (Self::JsonRemove, [Int(index)]) => json.without_item(*index),
            (Self::JsonRemoveAt, [Value::Array(path)]) => json.without_path(path),
            (Self::JsonStripNulls, _) => json.without_nulls(),
            (Self::JsonSet, [Value::Array(path), Value::Jsonb(new), rest @ ..]) => {
                json.with(path, new, rest != [Value::Bool(false)])
            }
            (Self::JsonInsert, [Value::Array(path), Value::Jsonb(new), rest @ ..]) => {
                json.with_inserted(path, new, rest == [Value::Bool(true)])
            }
            _ => unreachable!("{self:?} of {of:?} and {rest:?}"),
        };
        changed.map(Value::Jsonb)
    }

    fn of_floats(self, a: f64, b: f64) -> Result<Value, SqlError> {
        let refuse = |code, message| Err(SqlError::new(code, message));
        let n = match self {
            Self::Round => a.round_ties_even(),
            Self::Trunc => a.trunc(),
            Self::Ceil => a.ceil(),
            Self::Floor => a.floor(),
            Self::Sign if a > 0.0 => 1.0,
            Self::Sign if a < 0.0 => -1.0,
            Self::Sign => 0.0,
            Self::Sqrt if a < 0.0 => {
                return refuse(BAD_POWER, "cannot take square root of a negative number");
            }
            Self::Sqrt => a.sqrt(),
            Self::Ln | Self::Log if a == 0.0 => {
                return refuse(BAD_LOGARITHM, "cannot take logarithm of zero");
            }
            Self::Ln | Self::Log if a < 0.0 => {
                return refuse(BAD_LOGARITHM, "cannot take logarithm of a negative number");
            }
            Self::Ln => a.ln(),
            Self::Log => a.log10(),
            Self::Exp => Double::checked(a.exp(), a.is_infinite(), a.is_infinite())?.0,
            Self::Power if a == 0.0 && b < 0.0 => {
                return refuse(BAD_POWER, "zero raised to a negative power is undefined");
            }
            Self::Power if a < 0.0 && b.is_finite() && b.fract() != 0.0 => {
                let message =
                    "a negative number raised to a non-integer power yields a complex result";
                return refuse(BAD_POWER, message);
            }
            Self::Power => {
                let is_infinite = a.is_infinite() || b.is_infinite();
                Double::checked(a.powf(b), is_infinite, is_infinite || a == 0.0)?.0
            }
            _ => unreachable!("{self:?} of floating point numbers"),
        };
        Ok(Value::Double(Double(n)))
    }

    fn of_numerics(self, n: &BigDecimal, rest: &[Value]) -> Result<Value, SqlError> {
        let to_whole = |mode| n.with_scale_round(0, mode);
        let result = match (self, rest) {
            (Self::Round | Self::Trunc, rest) => {
                let places = match rest {
                    [Value::Int(places)] => (*places).clamp(-MAX_SCALE * 9, MAX_SCALE),
                    _ => 0,
                };
                let mode = match self {
                    Self::Round => RoundingMode::HalfUp,
                    _ => RoundingMode::Down,
                };
                n.with_scale_round(places, mode).with_scale(places.max(0))
            }
            (Self::Ceil, _) => to_whole(RoundingMode::Ceiling),
            (Self::Floor, _) => to_whole(RoundingMode::Floor),
            (Self::Sign, _) => match n.sign() {
                Sign::Minus => (-1).into(),
                Sign::NoSign => 0.into(),
                Sign::Plus => 1.into(),
            },
            (Self::Sqrt, _) if n.is_negative() => {
                let message = "cannot take square root of a negative number";
                return Err(SqlError::new(BAD_POWER, message));
            }
            (Self::Sqrt, _) => square_root(n),
            (Self::Power, [Value::Numeric(exponent)]) => power(n, exponent)?,
            (Self::Exp, _) => logarithm::exp(n)?,
            (Self::Ln, _) => logarithm::ln(n)?,
            (Self::Log, _) => logarithm::log(&10.into(), n)?,
            (Self::LogOf, [Value::Numeric(of)]) => logarithm::log(n, of)?,
            (Self::Scale, _) => return Ok(Value::Int(n.fractional_digit_count())),
            (Self::LeastScale, _) => return Ok(Value::Int(least_scale(n))),
            (Self::TrimScale, _) => n.with_scale(least_scale(n)),
            (Self::WholeQuotient, [Value::Numeric(by)]) => {
                if by.is_zero() {
                    return Err(SqlError::new(code::DIVISION_BY_ZERO, "division by zero"));
                }
                whole_quotient(n, by)
            }
            (Self::CommonDivisor(_) | Self::CommonMultiple(_), [Value::Numeric(other)]) => {
                let scale = n
                    .fractional_digit_count()
                    .max(other.fractional_digit_count());
                let (mut a, mut b) = (n.abs(), other.abs());
                while !b.is_zero() {
                    let rest = &a - &b * whole_quotient(&a, &b);
                    (a, b) = (b, rest);
                }
                let result = match self {
                    Self::CommonDivisor(_) => a,
                    _ if a.is_zero() => a,
                    _ => (n * whole_quotient(other, &a)).abs(),
                };
                result.with_scale(scale)
            }
            _ => unreachable!("{self:?} of a numeric"),
        };
        Ok(Value::Numeric(check_numeric(result)?))
    }
}

/// `2201F` in Postgres.
const BAD_POWER: &str = "2201F";

fn common_divisor(mut a: u64, mut b: u64) -> u64 {
    while b > 0 {
        (a, b) = (b, a % b);
    }
    a
}

fn whole_quotient(a: &BigDecimal, b: &BigDecimal) -> BigDecimal {
    let scale = a.fractional_digit_count().max(b.fractional_digit_count());
    let digits = |n: &BigDecimal| n.with_scale(scale).into_bigint_and_exponent().0;
    BigDecimal::from(digits(a) / digits(b))
}

/// How many decimal places the number needs.
fn least_scale(n: &BigDecimal) -> i64 {
    n.normalized().fractional_digit_count().max(0)
}

fn factorial(n: i64) -> Result<Value, SqlError> {
    if n < 0 {
        let message = "factorial of a negative number is undefined";
        return Err(SqlError::new(code::OUT_OF_RANGE, message));
    }
    // The first one that has too many digits
    if n > 32_177 {
        return Err(out_of_range(Type::Numeric));
    }
    let product = (2..=n).fold(BigInt::one(), |all, n| all * n);
    check_numeric(BigDecimal::from(product)).map(Value::Numeric)
}

fn bucket(n: &Value, low: &Value, high: &Value, count: i64) -> Result<Value, SqlError> {
    let refuse = |message| Err(SqlError::new(statistics::BAD_BUCKETS, message));
    let (n, low, high) = match (n, low, high) {
        (Value::Numeric(n), Value::Numeric(low), Value::Numeric(high)) => {
            return statistics::bucket(n, [low, high], count);
        }
        (Value::Double(n), Value::Double(low), Value::Double(high)) => (n.0, low.0, high.0),
        other => unreachable!("width_bucket of {other:?}"),
    };
    if n.is_nan() || low.is_nan() || high.is_nan() {
        return refuse("operand, lower bound, and upper bound cannot be NaN");
    }
    if low.is_infinite() || high.is_infinite() {
        return refuse("lower and upper bounds must be finite");
    }
    if n.is_infinite() && count > 0 && low != high {
        let is_above = (n > 0.0) == (low < high);
        return integer(if is_above { count + 1 } else { 0 }, Type::Int4);
    }
    if count <= 0 || low == high {
        let [n, low, high] = [n, low, high].map(statistics::exact);
        return statistics::bucket(&n, [&low, &high], count);
    }
    // Not exact, so that a number at the edge of two buckets is in the same one as in Postgres.
    let (is_before, is_after, from, to) = match low < high {
        true => (n < low, n >= high, low, high),
        false => (n > low, n <= high, low, high),
    };
    let bucket = match (is_before, is_after) {
        (true, _) => 0,
        (_, true) => count + 1,
        _ => {
            let part = match (to - from).is_finite() {
                true => (n - from) / (to - from),
                false => (n / 2.0 - from / 2.0) / (to / 2.0 - from / 2.0),
            };
            ((count as f64 * part) as i64).min(count - 1) + 1
        }
    };
    integer(bucket, Type::Int4)
}

/// The time of a day, in microseconds. As in Postgres, 60 seconds and 24 o'clock are possible.
fn time_of(hour: i64, minute: i64, second: f64) -> Result<i64, SqlError> {
    let is_time =
        (0..24).contains(&hour) && (0..60).contains(&minute) && (0.0..=60.0).contains(&second)
            || hour == 24 && minute == 0 && second == 0.0;
    if !is_time {
        let message = format!("time field value out of range: {hour}:{minute:02}:{second:02}");
        return Err(SqlError::new(code::DATETIME_OUT_OF_RANGE, message));
    }
    Ok((hour * 60 + minute) * 60_000_000 + (second * 1e6).round_ties_even() as i64)
}

fn md5(bytes: &[u8]) -> Value {
    let hash = Md5::digest(bytes);
    Value::Text(hash.iter().map(|b| format!("{b:02x}")).collect())
}

/// The exponent of the first digit, such as 2 for 100.
pub(super) fn magnitude(n: &BigDecimal) -> i64 {
    n.digits() as i64 - n.fractional_digit_count() - 1
}

/// With at least 16 digits that matter, like Postgres.
fn square_root(n: &BigDecimal) -> BigDecimal {
    // The place of the first of the digits in base 10,000.
    let weight = match n.is_zero() {
        true => 0,
        false => magnitude(n).div_euclid(4),
    };
    let weight = (weight + 1) * 2 - 1;
    let scale = (16 - weight)
        .max(n.fractional_digit_count())
        .clamp(0, 1_000);
    root_with_scale(n, scale)
}

/// The square root with this many decimal places.
fn root_with_scale(n: &BigDecimal, scale: i64) -> BigDecimal {
    // The root of four times the square has one more bit, which says how to round.
    let (digits, _) = n
        .with_scale_round(2 * scale + 2, RoundingMode::Down)
        .into_bigint_and_exponent();
    let root = (digits * 100u8).sqrt();
    BigDecimal::new(root, scale + 2).with_scale_round(scale, RoundingMode::HalfUp)
}

fn zero_to_negative() -> Result<BigDecimal, SqlError> {
    let message = "zero raised to a negative power is undefined";
    Err(SqlError::new(BAD_POWER, message))
}

fn power(base: &BigDecimal, exponent: &BigDecimal) -> Result<BigDecimal, SqlError> {
    let Some(times) = Some(exponent).filter(|e| e.is_integer()) else {
        if base.is_negative() {
            let message = "a negative number raised to a non-integer power yields a complex result";
            return Err(SqlError::new(BAD_POWER, message));
        }
        return match base.is_zero() {
            true if exponent.is_negative() => zero_to_negative(),
            true => Ok(BigDecimal::zero().with_scale(16)),
            false => logarithm::power(base, exponent),
        };
    };
    let least = base
        .fractional_digit_count()
        .max(exponent.fractional_digit_count());
    let too_large = || out_of_range(Type::Numeric);
    if base.is_zero() {
        return match times.sign() {
            Sign::Minus => zero_to_negative(),
            Sign::NoSign => Ok(BigDecimal::one().with_scale(least.max(16))),
            Sign::Plus => Ok(BigDecimal::zero().with_scale(least.max(16))),
        };
    }
    if base.abs().is_one() {
        let is_odd = !(times % BigDecimal::from(2)).is_zero();
        let result = BigDecimal::from(if base.is_negative() && is_odd { -1 } else { 1 });
        return Ok(result.with_scale(least.max(16)));
    }
    // How many digits the result has before the decimal point.
    let first = base.abs() * BigDecimal::new(BigInt::one(), magnitude(base));
    let logarithm = magnitude(base) as f64 + first.to_f64().unwrap_or(1.0).log10();
    let digits = logarithm * times.to_f64().unwrap_or(f64::INFINITY);
    if digits > 131_072.0 {
        return Err(too_large());
    }
    if digits < -(MAX_SCALE as f64) {
        return Ok(BigDecimal::zero().with_scale(1_000));
    }
    let times = times.to_i64().ok_or_else(too_large)?;
    let scale = (16 - digits as i64).max(least).clamp(0, 1_000);
    // Every multiplication can lose a little, so there are more digits than the result needs.
    let kept = (scale + digits.max(0.0) as i64 + 1).max(16) as u64 + 24;
    let shortened = |n: BigDecimal| match n.digits() > kept {
        true => n.with_prec(kept),
        false => n,
    };
    let (mut result, mut square) = (BigDecimal::one(), base.clone());
    let mut left = times.unsigned_abs();
    while left > 0 {
        if left & 1 == 1 {
            result = shortened(result * &square);
        }
        left >>= 1;
        if left > 0 {
            square = shortened(&square * &square);
        }
    }
    if times < 0 {
        result = shortened(divide_to(&BigDecimal::one(), &result, kept as i64));
    }
    Ok(result.with_scale_round(scale, RoundingMode::HalfUp))
}

/// Divides with so many digits that matter.
fn divide_to(a: &BigDecimal, b: &BigDecimal, digits: i64) -> BigDecimal {
    let (digits_b, scale_b) = b.as_bigint_and_exponent();
    let shift = digits + b.digits() as i64;
    let (digits_a, scale_a) = a.as_bigint_and_exponent();
    let quotient = digits_a * BigInt::from(10).pow(shift as u32) / digits_b;
    BigDecimal::new(quotient, shift + scale_a - scale_b)
}

/// The parts of a moment that grow with it. `infinity` has these, and no others.
const GROWING: [&str; 7] = [
    "year",
    "decade",
    "century",
    "millennium",
    "julian",
    "isoyear",
    "epoch",
];

impl Pure {
    /// The result if one of the arguments is `infinity` or `-infinity`.
    fn of_infinite(self, args: &[Value]) -> Result<Value, SqlError> {
        let infinite = |value: &Value, ty: Type| {
            let is_later = value.infinite().expect("this was asked before");
            Value::infinity(ty, is_later)
        };
        let is_infinite = |value: &Value| value.infinite().is_some();
        let own_type = |value: &Value| match value {
            Value::Timestamptz(_) => Type::Timestamptz,
            Value::Timestamp(_) => Type::Timestamp,
            _ => Type::Date,
        };
        Ok(match (self, args) {
            (Self::Add, [Value::Interval(_), of] | [of, Value::Interval(_)])
            | (Self::Subtract, [of, Value::Interval(_)]) => {
                let ty = match own_type(of) {
                    Type::Date => Type::Timestamp,
                    ty => ty,
                };
                infinite(of, ty)
            }
            (Self::Subtract | Self::Age, _) => return Err(no_distance("timestamps")),
            (Self::DateBin, [_, of, start]) if is_infinite(start) && !is_infinite(of) => {
                let message = "origin out of range";
                return Err(SqlError::new(code::DATETIME_OUT_OF_RANGE, message));
            }
            (Self::DateBin | Self::DateTrunc, [_, of, ..]) => infinite(of, own_type(of)),
            (Self::InZone, [_, of]) => infinite(of, Type::Timestamp),
            (Self::OfZone, [_, of]) => infinite(of, Type::Timestamptz),
            (Self::Format, _) => Value::Null,
            (Self::Extract | Self::DatePart, [Value::Text(field), of]) => {
                let unit = unit_named(field);
                if !GROWING.contains(&unit.as_str()) {
                    // Postgres doesn't mind that a timestamp has no zone. For `date_part`, a date is one too.
                    let is_zone = ["timezone", "timezone_hour", "timezone_minute"];
                    let is_zone = is_zone.contains(&unit.as_str());
                    let is_date = self == Self::Extract && own_type(of) == Type::Date;
                    if !is_zone || is_date {
                        // Only to see whether there is such a part.
                        let some = match of {
                            Value::Timestamptz(_) => Value::Timestamptz(0),
                            Value::Timestamp(_) => Value::Timestamp(0),
                            _ => Value::Date(0),
                        };
                        part_of_time(field, &some, self == Self::DatePart)?;
                    }
                    return Ok(Value::Null);
                }
                if self == Self::Extract {
                    let error = SqlError::unsupported("infinity as a numeric");
                    return Err(error.hint("date_part returns it as a double precision."));
                }
                let sign = if of.infinite() == Some(true) {
                    1.0
                } else {
                    -1.0
                };
                Value::Double(Double(sign * f64::INFINITY))
            }
            _ => return Err(SqlError::unsupported("infinity in this function")),
        })
    }
}

pub(super) fn time_out_of_range(ty: Type) -> SqlError {
    let name = match ty {
        Type::Date => "date",
        _ => "timestamp",
    };
    SqlError::new(code::DATETIME_OUT_OF_RANGE, format!("{name} out of range"))
}

/// Checks that a time is one that can be shown.
pub(super) fn moment(micros: i64, ty: Type) -> Result<Value, SqlError> {
    let time = DateTime::from_timestamp_micros(micros).filter(|t| t.year() >= 1);
    if time.is_none() {
        return Err(time_out_of_range(ty));
    }
    Ok(match ty {
        Type::Timestamp => Value::Timestamp(micros),
        _ => Value::Timestamptz(micros),
    })
}

/// A moment after some time, in microseconds. Months go first and end at the last day of a shorter one, as in Postgres.
/// `None` if it is out of range.
pub(super) fn shifted(micros: i64, by: Interval) -> Option<i64> {
    let (mut day, time) = (
        micros.div_euclid(MICROS_PER_DAY),
        micros.rem_euclid(MICROS_PER_DAY),
    );
    if by.months != 0 {
        let date = NaiveDate::from_epoch_days(i32::try_from(day).ok()?)?;
        let months = Months::new(by.months.unsigned_abs());
        let date = match by.months > 0 {
            true => date.checked_add_months(months),
            false => date.checked_sub_months(months),
        };
        day = date?.to_epoch_days().into();
    }
    let start = (day + i64::from(by.days)).checked_mul(MICROS_PER_DAY)?;
    start.checked_add(time)?.checked_add(by.micros)
}

fn shift(of: &Value, by: Interval) -> Result<Value, SqlError> {
    let (micros, ty) = match of {
        Value::Time(t) => {
            // Only the time counts, whatever the days are.
            return Ok(Value::Time(
                (t + by.micros % MICROS_PER_DAY).rem_euclid(MICROS_PER_DAY),
            ));
        }
        Value::Timestamp(t) => (*t, Type::Timestamp),
        Value::Timestamptz(t) => (*t, Type::Timestamptz),
        Value::Date(day) => (i64::from(*day) * MICROS_PER_DAY, Type::Timestamp),
        of => unreachable!("{of:?} is not a time"),
    };
    let moved = shifted(micros, by).ok_or_else(|| time_out_of_range(ty))?;
    moment(moved, ty)
}

fn age(a: i64, b: i64) -> Result<Interval, SqlError> {
    let (late, early) = (a.max(b), a.min(b));
    let parts = |micros: i64| {
        let time = DateTime::from_timestamp_micros(micros);
        let date = time
            .ok_or_else(|| time_out_of_range(Type::Timestamp))?
            .date_naive();
        Ok::<_, SqlError>((date, micros.rem_euclid(MICROS_PER_DAY)))
    };
    let ((to, end), (from, start)) = (parts(late)?, parts(early)?);
    let (to_day, from_day) = (i64::from(to.day()), i64::from(from.day()));
    let (mut days, mut micros) = (to_day - from_day, end - start);
    let months = |date: NaiveDate| date.year() * 12 + date.month0() as i32;
    let mut months = months(to) - months(from);
    if micros < 0 {
        micros += MICROS_PER_DAY;
        days -= 1;
    }
    if days < 0 {
        // The month of the earlier one is the one that isn't full.
        days += i64::from(from.num_days_in_month());
        months -= 1;
    }
    let age = Interval {
        months,
        days: days as i32,
        micros,
    };
    match a < b {
        true => age.negated().ok_or_else(interval::out_of_range),
        false => Ok(age),
    }
}

fn date_bin(step: Interval, of: &Value, start: &Value) -> Result<Value, SqlError> {
    let (micros, start, ty) = match (of, start) {
        (Value::Timestamp(a), Value::Timestamp(b)) => (*a, *b, Type::Timestamp),
        (Value::Timestamptz(a), Value::Timestamptz(b)) => (*a, *b, Type::Timestamptz),
        of => unreachable!("{of:?} are not moments"),
    };
    if step.months != 0 {
        let message = "timestamps cannot be binned into intervals containing months or years";
        return Err(SqlError::new(code::UNSUPPORTED, message));
    }
    let step = shifted(0, step).ok_or_else(interval::out_of_range)?;
    if step <= 0 {
        let message = "stride must be greater than zero";
        return Err(SqlError::new(code::DATETIME_OUT_OF_RANGE, message));
    }
    let bin = micros.checked_sub((micros - start).rem_euclid(step));
    moment(bin.ok_or_else(|| time_out_of_range(ty))?, ty)
}

fn part_of_interval(field: &str, of: Interval) -> Result<BigDecimal, SqlError> {
    let unit = unit_named(field);
    let decimal = |n: i64, scale| BigDecimal::new(n.into(), scale);
    let (months, micros) = (i64::from(of.months), of.micros);
    Ok(match unit.as_str() {
        "microseconds" => (micros % 60_000_000).into(),
        "milliseconds" => decimal(micros % 60_000_000, 3),
        "second" => decimal(micros % 60_000_000, 6),
        "minute" => (micros / 60_000_000 % 60).into(),
        "hour" => (micros / 3_600_000_000).into(),
        "day" => of.days.into(),
        "month" => (months % 12).into(),
        "quarter" => (months % 12 / 3 + 1).into(),
        "year" => (months / 12).into(),
        "decade" => (months / 120).into(),
        "century" => (months / 1_200).into(),
        "millennium" => (months / 12_000).into(),
        "epoch" => {
            // A year has a quarter of a day more than 365.
            let days = months / 12 * 1_461 + (months % 12 * 30 + i64::from(of.days)) * 4;
            BigDecimal::new(BigInt::from(days) * (MICROS_PER_DAY / 4) + micros, 6)
        }
        "week" | "dow" | "isodow" | "doy" | "isoyear" | "julian" | "timezone" | "timezone_hour"
        | "timezone_minute" => return Err(no_unit(field, Type::Interval, true)),
        _ => return Err(no_unit(field, Type::Interval, false)),
    })
}

fn truncated_interval(name: &str, of: Interval) -> Result<Interval, SqlError> {
    let unit = unit_named(name);
    let months_of = match unit.as_str() {
        "millennium" => Some(12_000),
        "century" => Some(1_200),
        "decade" => Some(120),
        "year" => Some(12),
        "quarter" => Some(3),
        "month" => Some(1),
        _ => None,
    };
    if let Some(size) = months_of {
        let months = of.months / size * size;
        return Ok(Interval {
            months,
            ..Interval::default()
        });
    }
    let size = match unit.as_str() {
        "day" => MICROS_PER_DAY,
        "hour" => 3_600_000_000,
        "minute" => 60_000_000,
        "second" => 1_000_000,
        "milliseconds" => 1_000,
        "microseconds" => 1,
        "week" => return Err(no_unit(name, Type::Interval, true)),
        _ => return Err(no_unit(name, Type::Interval, false)),
    };
    let micros = match size {
        MICROS_PER_DAY => 0,
        size => of.micros / size * size,
    };
    Ok(Interval { micros, ..of })
}

/// All nodes have to know the same rules, so they are those of the program and not of the machine.
fn zone_named(name: &str) -> Result<TimeZone, SqlError> {
    static ZONES: LazyLock<TimeZoneDatabase> = LazyLock::new(TimeZoneDatabase::bundled);
    // Postgres takes these for abbreviations, which have no summer time.
    let hours = match name.to_ascii_uppercase().as_str() {
        "WET" => Some(0),
        "CET" | "MET" => Some(1),
        "EET" => Some(2),
        _ => None,
    };
    if let Some(hours) = hours {
        return Ok(TimeZone::fixed(tz::offset(hours)));
    }
    ZONES.get(name).map_err(|_| {
        let message = format!("time zone \"{name}\" not recognized");
        SqlError::new(code::INVALID_PARAMETER, message)
            .hint("Use a name such as 'Europe/Berlin' or 'UTC'.")
    })
}

/// The time for the library, which only knows years up to 9999. The calendar begins again every 400 years.
fn civil_time(time: NaiveDateTime) -> civil::DateTime {
    let year = match time.year() {
        year @ ..9_000 => year,
        year => 8_000 + year % 400,
    };
    let time_of_day = civil::time(
        time.hour() as i8,
        time.minute() as i8,
        time.second() as i8,
        time.and_utc().timestamp_subsec_nanos() as i32,
    );
    civil::date(year as i16, time.month() as i8, time.day() as i8).to_datetime(time_of_day)
}

fn in_zone(micros: i64, zone: &TimeZone) -> Result<Value, SqlError> {
    let out_of_range = || time_out_of_range(Type::Timestamp);
    let time = DateTime::from_timestamp_micros(micros).ok_or_else(out_of_range)?;
    let time = Offset::UTC.to_timestamp(civil_time(time.naive_utc()));
    let offset = zone.to_offset(time.map_err(|_| out_of_range())?);
    let shift = i64::from(offset.seconds()) * 1_000_000;
    moment(micros + shift, Type::Timestamp)
}

fn of_zone(micros: i64, zone: &TimeZone) -> Result<Value, SqlError> {
    let out_of_range = || time_out_of_range(Type::Timestamptz);
    let time = DateTime::from_timestamp_micros(micros).ok_or_else(out_of_range)?;
    let local = civil_time(time.naive_utc());
    let offset = match zone.to_ambiguous_timestamp(local).offset() {
        AmbiguousOffset::Unambiguous { offset } => offset,
        // When the clocks go back, Postgres takes the second time, and when they go forward, it goes on as before.
        AmbiguousOffset::Fold { after, .. } => after,
        AmbiguousOffset::Gap { before, .. } => before,
    };
    let shift = i64::from(offset.seconds()) * 1_000_000;
    moment(micros - shift, Type::Timestamptz)
}

/// What a unit such as `Years` is called here. Postgres also knows short forms.
pub(super) fn unit_named(name: &str) -> String {
    let name = name.to_lowercase();
    let known = match name.as_str() {
        "years" | "y" | "yr" | "yrs" => "year",
        "months" | "mon" | "mons" => "month",
        "weeks" | "w" => "week",
        "days" | "d" => "day",
        "hours" | "h" | "hr" | "hrs" => "hour",
        "minutes" | "m" | "min" | "mins" => "minute",
        "seconds" | "s" | "sec" | "secs" => "second",
        "millisecond" | "ms" | "msec" | "msecs" | "msecond" | "mseconds" => "milliseconds",
        "microsecond" | "us" | "usec" | "usecs" | "usecond" | "useconds" => "microseconds",
        "decades" | "dec" | "decs" => "decade",
        "centuries" | "c" | "cent" => "century",
        "millennia" | "mil" | "mils" => "millennium",
        "qtr" => "quarter",
        _ => return name,
    };
    known.into()
}

/// The century of a year, or the thousand years that it is in. Both begin with a year that ends with 1.
fn period(year: i64, years: i64) -> i64 {
    (year + years - 1).div_euclid(years)
}

fn part_of_time(field: &str, of: &Value, of_start: bool) -> Result<BigDecimal, SqlError> {
    let unit = unit_named(field);
    let ty = match of {
        Value::Timestamptz(_) => Type::Timestamptz,
        Value::Timestamp(_) => Type::Timestamp,
        Value::Time(_) => Type::Time,
        // `date_part` takes a day for the time when it starts.
        Value::Date(_) if of_start => Type::Timestamp,
        _ => Type::Date,
    };
    let (day, micros) = match of {
        Value::Timestamptz(t) | Value::Timestamp(t) => {
            (t.div_euclid(MICROS_PER_DAY), t.rem_euclid(MICROS_PER_DAY))
        }
        Value::Date(day) => (i64::from(*day), 0),
        Value::Time(t) => (0, *t),
        of => unreachable!("{of:?} is not a time"),
    };
    let decimal = |n: i64, scale| BigDecimal::new(n.into(), scale);
    let of_time = match unit.as_str() {
        _ if ty == Type::Date => None,
        "hour" => Some((micros / 3_600_000_000).into()),
        "minute" => Some((micros / 60_000_000 % 60).into()),
        "second" => Some(decimal(micros % 60_000_000, 6)),
        "milliseconds" => Some(decimal(micros % 60_000_000, 3)),
        "microseconds" => Some((micros % 60_000_000).into()),
        "timezone" | "timezone_hour" | "timezone_minute" if ty == Type::Timestamptz => {
            Some(0.into())
        }
        _ => None,
    };
    if let Some(n) = of_time {
        return Ok(n);
    }
    let date = NaiveDate::from_epoch_days(day as i32).expect("every value has a day");
    let year = i64::from(date.year());
    let of_day: Option<i64> = match unit.as_str() {
        "epoch" => {
            return Ok(match ty {
                Type::Date => (day * 86_400).into(),
                _ => BigDecimal::new(BigInt::from(day) * MICROS_PER_DAY + micros, 6),
            });
        }
        _ if ty == Type::Time => None,
        "year" => Some(year),
        "month" => Some(date.month().into()),
        "day" => Some(date.day().into()),
        "quarter" => Some(i64::from(date.month0()) / 3 + 1),
        "week" => Some(date.iso_week().week().into()),
        "isoyear" => Some(date.iso_week().year().into()),
        "dow" => Some(date.weekday().num_days_from_sunday().into()),
        "isodow" => Some(date.weekday().number_from_monday().into()),
        "doy" => Some(date.ordinal().into()),
        "decade" => Some(year.div_euclid(10)),
        "century" => Some(period(year, 100)),
        "millennium" => Some(period(year, 1_000)),
        // Counted from a day before all others. That of the Unix epoch has this number.
        "julian" => {
            let days = BigDecimal::from(day + 2_440_588);
            return Ok(match ty {
                Type::Date => days,
                _ => days + divide(&micros.into(), &MICROS_PER_DAY.into()),
            });
        }
        _ => None,
    };
    of_day.map(BigDecimal::from).ok_or_else(|| {
        let known = [
            "hour",
            "minute",
            "second",
            "milliseconds",
            "microseconds",
            "timezone",
            "timezone_hour",
            "timezone_minute",
            "year",
            "month",
            "day",
            "quarter",
            "week",
            "isoyear",
            "dow",
            "isodow",
            "doy",
            "decade",
            "century",
            "millennium",
            "julian",
        ];
        no_unit(field, ty, known.contains(&unit.as_str()))
    })
}

fn no_unit(unit: &str, ty: Type, is_known: bool) -> SqlError {
    let unit = unit.to_lowercase();
    match is_known {
        true => {
            let message = format!("unit \"{unit}\" not supported for type {ty}");
            SqlError::new(code::UNSUPPORTED, message)
        }
        false => {
            let message = format!("unit \"{unit}\" not recognized for type {ty}");
            SqlError::new(code::INVALID_PARAMETER, message)
        }
    }
}

/// The microseconds in a unit, if it always has as many.
fn size_of_unit(name: &str) -> Option<i64> {
    match unit_named(name).as_str() {
        "microseconds" => Some(1),
        "milliseconds" => Some(1_000),
        "second" => Some(1_000_000),
        "minute" => Some(60_000_000),
        "hour" => Some(3_600_000_000),
        "day" => Some(MICROS_PER_DAY),
        _ => None,
    }
}

/// `date_trunc`: the start of the year, month, hour and so on.
fn truncated(name: &str, of: &Value) -> Result<Value, SqlError> {
    let (micros, ty) = match of {
        Value::Timestamptz(t) => (*t, Type::Timestamptz),
        Value::Timestamp(t) => (*t, Type::Timestamp),
        of => unreachable!("{of:?} is not a time"),
    };
    let unit = unit_named(name);
    if let Some(size) = size_of_unit(name) {
        return moment(micros - micros.rem_euclid(size), ty);
    }
    let time = DateTime::from_timestamp_micros(micros).ok_or_else(|| time_out_of_range(ty))?;
    let day = time.date_naive();
    let year = i64::from(day.year());
    let of_year = |year: i64| NaiveDate::from_ymd_opt(year as i32, 1, 1);
    let start = match unit.as_str() {
        "week" => day.checked_sub_days(Days::new(day.weekday().num_days_from_monday().into())),
        "month" => day.with_day(1),
        "quarter" => {
            let start = day.with_day(1);
            start.and_then(|day| day.checked_sub_months(Months::new(day.month0() % 3)))
        }
        "year" => of_year(year),
        "decade" => of_year(year.div_euclid(10) * 10),
        "century" => of_year(period(year, 100) * 100 - 99),
        "millennium" => of_year(period(year, 1_000) * 1_000 - 999),
        _ => {
            return Err(no_unit(name, ty, false));
        }
    };
    let start = start.ok_or_else(|| time_out_of_range(ty))?;
    moment(i64::from(start.to_epoch_days()) * MICROS_PER_DAY, ty)
}
