//! Bytes as text, for `encode` and `decode`.

use super::error::{SqlError, code};
use super::expr::check_text_len;
use super::value::{bytes_of_escapes, bytes_of_hex};

const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
/// Postgres ends a line after so many bytes in base64.
const LINE: usize = 57;

pub(super) fn encode(bytes: &[u8], format: &str) -> Result<String, SqlError> {
    let format = format.to_ascii_lowercase();
    // Before it is made, because it can be four times as long.
    check_text_len(match format.as_str() {
        "hex" => bytes.len() * 2,
        "base64" => bytes.len().div_ceil(3) * 4 + bytes.len() / LINE,
        _ => {
            let lengths = bytes.iter().map(|b| match b {
                0 | 128.. => 4,
                b'\\' => 2,
                _ => 1,
            });
            lengths.sum()
        }
    })?;
    Ok(match format.as_str() {
        "hex" => bytes.iter().map(|b| format!("{b:02x}")).collect(),
        "base64" => {
            let mut text = String::with_capacity(bytes.len() / 3 * 4 + 4);
            for (index, chunk) in bytes.chunks(3).enumerate() {
                let byte = |i: usize| u32::from(chunk.get(i).copied().unwrap_or(0));
                let bits = byte(0) << 16 | byte(1) << 8 | byte(2);
                for digit in 0..4 {
                    text.push(match digit <= chunk.len() {
                        true => DIGITS[(bits >> (18 - 6 * digit) & 63) as usize].into(),
                        false => '=',
                    });
                }
                if chunk.len() == 3 && index % (LINE / 3) == LINE / 3 - 1 {
                    text.push('\n');
                }
            }
            text
        }
        "escape" => {
            let bytes = bytes.iter().map(|b| match b {
                0 | 128.. => format!("\\{b:03o}"),
                b'\\' => "\\\\".into(),
                b => char::from(*b).to_string(),
            });
            bytes.collect()
        }
        _ => return Err(no_format(&format)),
    })
}

pub(super) fn decode(text: &str, format: &str) -> Result<Vec<u8>, SqlError> {
    match format.to_ascii_lowercase().as_str() {
        "hex" => bytes_of_hex(text),
        "base64" => bytes_of_base64(text),
        "escape" => bytes_of_escapes(text),
        _ => Err(no_format(format)),
    }
}

fn no_format(format: &str) -> SqlError {
    let message = format!("unrecognized encoding: \"{format}\"");
    SqlError::new(code::INVALID_PARAMETER, message)
}

fn bytes_of_base64(text: &str) -> Result<Vec<u8>, SqlError> {
    let invalid = |message: String| SqlError::new(code::INVALID_PARAMETER, message);
    let mut bytes = Vec::with_capacity(text.len() / 4 * 3);
    let (mut bits, mut count, mut padding) = (0_u32, 0, 0);
    for c in text
        .chars()
        .filter(|c| !matches!(c, ' ' | '\t' | '\n' | '\r'))
    {
        let digit = match DIGITS.iter().position(|d| char::from(*d) == c) {
            Some(digit) if padding == 0 => digit as u32,
            None if c == '=' && count >= 2 => {
                padding += 1;
                0
            }
            Some(_) | None if c == '=' || padding > 0 => {
                return Err(invalid(
                    "unexpected \"=\" while decoding base64 sequence".into(),
                ));
            }
            _ => {
                let message =
                    format!("invalid symbol \"{c}\" found while decoding base64 sequence");
                return Err(invalid(message));
            }
        };
        bits = bits << 6 | digit;
        count += 1;
        if count == 4 {
            let all = [bits >> 16, bits >> 8, bits].map(|b| b as u8);
            bytes.extend(&all[..3 - padding]);
            (bits, count, padding) = (0, 0, 0);
        }
    }
    match count {
        0 => Ok(bytes),
        _ => Err(invalid("invalid base64 end sequence".into())),
    }
}
