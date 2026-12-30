//! Floating point numbers, which compare as in Postgres: all NaNs are equal and above every other number, and 0 is -0.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use super::error::{SqlError, code};

macro_rules! float {
    ($(#[$doc:meta])* $name:ident, $float:ty, $bits:ty, $ty:literal, $digits:literal) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug)]
        pub struct $name(pub $float);

        impl $name {
            /// The same number for all that are equal.
            fn canonical(self) -> $float {
                match self.0 {
                    n if n.is_nan() => <$float>::NAN,
                    n => n + 0.0, // Makes 0 of -0.
                }
            }

            /// Bytes that have the order of the numbers.
            pub(crate) fn sorted_bytes(self) -> [u8; size_of::<$float>()] {
                let bits = self.canonical().to_bits();
                let sign = 1 << (<$bits>::BITS - 1);
                let bits = if bits & sign == 0 { bits | sign } else { !bits };
                bits.to_be_bytes()
            }

            /// `None` if the text isn't a number at all.
            pub(crate) fn parse(text: &str) -> Option<Result<Self, SqlError>> {
                let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
                let is_known = match digits.to_ascii_lowercase().as_str() {
                    "nan" | "inf" | "infinity" => true,
                    _ => false,
                };
                let is_number = digits.starts_with(|c: char| c.is_ascii_digit() || c == '.');
                if !is_known && !is_number {
                    return None;
                }
                let n: $float = text.parse().ok()?;
                let mantissa = digits.split(['e', 'E']).next().unwrap_or_default();
                let is_lost = n == 0.0 && mantissa.contains(|c: char| ('1'..='9').contains(&c));
                Some(if is_number && (n.is_infinite() || is_lost) {
                    let message = format!("\"{text}\" is out of range for type {}", $ty);
                    Err(SqlError::new(code::OUT_OF_RANGE, message))
                } else {
                    Ok(Self(n))
                })
            }

            /// Checks the result of a computation, which must not leave the range of the type.
            pub(crate) fn checked(
                n: $float,
                may_be_infinite: bool,
                may_be_zero: bool,
            ) -> Result<Self, SqlError> {
                let problem = match n {
                    n if n.is_infinite() && !may_be_infinite => "overflow",
                    0.0 if !may_be_zero => "underflow",
                    _ => return Ok(Self(n)),
                };
                let message = format!("value out of range: {problem}");
                Err(SqlError::new(code::OUT_OF_RANGE, message))
            }
        }

        impl PartialEq for $name {
            fn eq(&self, other: &Self) -> bool {
                self.cmp(other).is_eq()
            }
        }

        impl Eq for $name {}

        impl PartialOrd for $name {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        impl Ord for $name {
            fn cmp(&self, other: &Self) -> Ordering {
                let by_nan = self.0.is_nan().cmp(&other.0.is_nan());
                self.0.partial_cmp(&other.0).unwrap_or(by_nan)
            }
        }

        impl Hash for $name {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.canonical().to_bits().hash(state);
            }
        }

        /// The shortest text that gives the same number again, in the form of Postgres.
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let n = self.0;
                if n.is_nan() {
                    return f.write_str("NaN");
                }
                if n.is_infinite() {
                    return f.write_str(if n > 0.0 { "Infinity" } else { "-Infinity" });
                }
                let mut text = format!("{n:e}");
                // If two texts of that length are equally near, Postgres takes the one with an even digit at the end.
                let places = text.split('e').next().unwrap_or_default();
                let places = places.split_once('.').map_or(0, |(_, places)| places.len());
                let even = format!("{n:.places$e}");
                if even.parse() == Ok(n) {
                    text = even;
                }
                // Like Postgres, not one that is as near to the next number. Only large ones have such a text.
                let gaps = [n.next_up(), n.next_down()].map(|next| whole(next.into()));
                if let (Some(own), Some(short), [Some(up), Some(down)]) =
                    (whole(n.into()), whole_text(&text), gaps)
                {
                    let next = if short > own { up } else { down };
                    if short != own && short.abs_diff(own) * 2 == next.abs_diff(own) {
                        let mut longer = (1..=17).map(|places| format!("{n:.places$e}"));
                        let is_same = |t: &String| {
                            t.parse() == Ok(n) && whole_text(t) != Some(short)
                        };
                        text = longer.find(is_same).unwrap_or(text);
                    }
                }
                let (digits, exponent) = text.split_once('e').expect("it has an exponent");
                match exponent.parse::<i32>().expect("a small number") {
                    exponent @ -4..$digits => {
                        let places = digits.split_once('.').map_or(0, |(_, places)| places.len());
                        let places = (places as i32 - exponent).max(0) as usize;
                        write!(f, "{n:.places$}")
                    }
                    exponent => {
                        let sign = if exponent < 0 { '-' } else { '+' };
                        write!(f, "{digits}e{sign}{:02}", exponent.abs())
                    }
                }
            }
        }
    };
}

float!(
    /// `real`, with about 6 digits.
    Real,
    f32,
    u32,
    "real",
    6
);
float!(
    /// `double precision`, with about 15 digits.
    Double,
    f64,
    u64,
    "double precision",
    15
);

/// The number, if it is a whole one that isn't too large.
fn whole(n: f64) -> Option<i128> {
    let n_is_whole = n.fract() == 0.0 && n.abs() < 1e38;
    n_is_whole.then_some(n as i128)
}

/// The same for a text such as `1.5e22`.
fn whole_text(text: &str) -> Option<i128> {
    let (digits, exponent) = text.split_once('e')?;
    let (first, places) = digits.split_once('.').unwrap_or((digits, ""));
    let zeros = exponent.parse::<usize>().ok()?.checked_sub(places.len())?;
    let digits = format!("{first}{places}").parse::<i128>().ok()?;
    digits.checked_mul(10_i128.checked_pow(zeros as u32)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bytes_have_the_order_of_the_numbers() {
        let numbers = [
            f64::NEG_INFINITY,
            f64::MIN,
            -1.5,
            -1.0,
            -5e-324,
            -0.0,
            0.0,
            5e-324,
            0.1,
            1.0,
            f64::MAX,
            f64::INFINITY,
            f64::NAN,
            -f64::NAN,
        ];
        for a in numbers {
            for b in numbers {
                let doubles = (Double(a), Double(b));
                let bytes = (doubles.0.sorted_bytes(), doubles.1.sorted_bytes());
                assert_eq!(bytes.0.cmp(&bytes.1), doubles.0.cmp(&doubles.1), "{a} {b}");
                let reals = (Real(a as f32), Real(b as f32));
                let bytes = (reals.0.sorted_bytes(), reals.1.sorted_bytes());
                assert_eq!(bytes.0.cmp(&bytes.1), reals.0.cmp(&reals.1), "{a} {b}");
            }
        }
    }
}
