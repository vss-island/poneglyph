//! The functions of angles and the like, for floating point numbers.

use serde::{Deserialize, Serialize};

use crate::sql::error::{SqlError, code};
use crate::sql::float::Double;
use crate::sql::value::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Float {
    Sin,
    Cos,
    Tan,
    Cot,
    Asin,
    Acos,
    Atan,
    /// With both sides of the triangle.
    AtanOf,
    Sinh,
    Cosh,
    Tanh,
    Asinh,
    Acosh,
    Atanh,
    Degrees,
    Radians,
    CubeRoot,
    /// All digits of the number, as a `numeric`.
    Exact,
    /// Whether it is infinite or not a number.
    IsSpecial,
    /// The number itself if it is, and otherwise 0.
    Special,
}

impl Float {
    pub fn call(self, a: f64, b: f64) -> Result<Value, SqlError> {
        let refuse = || Err(SqlError::new(code::OUT_OF_RANGE, "input is out of range"));
        let n = match self {
            Self::Exact => return Ok(Value::Numeric(super::statistics::exact(a))),
            Self::IsSpecial => return Ok(Value::Bool(!a.is_finite())),
            Self::Special if a.is_finite() => 0.0,
            Self::Special => a,
            Self::Sin | Self::Cos | Self::Tan | Self::Cot if a.is_infinite() => return refuse(),
            Self::Asin | Self::Acos | Self::Atanh if a.abs() > 1.0 => return refuse(),
            Self::Acosh if a < 1.0 => return refuse(),
            Self::Sin => a.sin(),
            Self::Cos => a.cos(),
            Self::Tan => a.tan(),
            Self::Cot => 1.0 / a.tan(),
            Self::Asin => a.asin(),
            Self::Acos => a.acos(),
            Self::Atan => a.atan(),
            Self::AtanOf => a.atan2(b),
            // These two are infinite for large numbers.
            Self::Sinh => a.sinh(),
            Self::Cosh => a.cosh(),
            Self::Tanh => a.tanh(),
            Self::Asinh => a.asinh(),
            Self::Acosh => a.acosh(),
            Self::Atanh => a.atanh(),
            Self::Degrees => Double::checked(a / RADIANS_PER_DEGREE, a.is_infinite(), a == 0.0)?.0,
            Self::Radians => Double::checked(a * RADIANS_PER_DEGREE, a.is_infinite(), a == 0.0)?.0,
            Self::CubeRoot => a.cbrt(),
        };
        Ok(Value::Double(Double(n)))
    }
}

const RADIANS_PER_DEGREE: f64 = std::f64::consts::PI / 180.0;
