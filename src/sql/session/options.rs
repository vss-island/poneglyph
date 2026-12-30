//! What a client sets when it connects, with `options` in its connection string or with the variable `PGOPTIONS`.

use super::Session;
use crate::sql::error::{SqlError, code};

impl Session {
    /// Takes options such as `-c statement_timeout=0`. Each is a `SET`.
    pub async fn set_options(&mut self, options: &str) -> Result<(), SqlError> {
        for (name, value) in parse(options)? {
            let sql = format!("SET {name} = '{}'", value.replace('\'', "''"));
            if let (_, Some(error)) = self.run_script(&sql).await {
                return Err(error);
            }
        }
        Ok(())
    }
}

/// The names and values of `-c a=b`, `-ca=b` and `--a=b`.
fn parse(options: &str) -> Result<Vec<(String, String)>, SqlError> {
    let mut words = split(options).into_iter();
    let mut found = Vec::new();
    while let Some(word) = words.next() {
        let invalid = |word: &str| {
            let message = format!("invalid command-line argument for server process: {word}");
            SqlError::new(code::SYNTAX, message)
        };
        let setting = if word == "-c" {
            words.next().ok_or_else(|| invalid(&word))?
        } else {
            let setting = word.strip_prefix("--").or(word.strip_prefix("-c"));
            setting.ok_or_else(|| invalid(&word))?.to_string()
        };
        let (name, value) = setting.split_once('=').ok_or_else(|| invalid(&setting))?;
        let name = name.replace('-', "_");
        // It becomes a part of a statement.
        let is_name = |part: &str| {
            let first = part.chars().next();
            first.is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        };
        if !name.split('.').all(is_name) {
            return Err(invalid(&setting));
        }
        found.push((name, value.into()));
    }
    Ok(found)
}

/// Splits it at spaces. With a backslash before it, one is a part of the word.
fn split(options: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word: Option<String> = None;
    let mut chars = options.chars();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            words.extend(word.take());
            continue;
        }
        let c = if c == '\\' { chars.next() } else { Some(c) };
        word.get_or_insert_default().extend(c);
    }
    words.extend(word);
    words
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_are_names_and_values() {
        let one = |name: &str, value: &str| (name.to_string(), value.to_string());
        for (options, expected) in [
            ("", vec![]),
            ("  ", vec![]),
            ("-c a=b", vec![one("a", "b")]),
            ("-ca=b  --c-d=e=f", vec![one("a", "b"), one("c_d", "e=f")]),
            (r"-c x.y=1\ 2\\", vec![one("x.y", r"1 2\")]),
            ("-c a=", vec![one("a", "")]),
        ] {
            assert_eq!(parse(options).unwrap(), expected, "{options}");
        }
        for options in [
            "-c", "a=b", "-c a", "-c =b", "-c a;b=c", "-c a.=c", "-d a=b",
        ] {
            assert!(parse(options).is_err(), "{options}");
        }
    }
}
