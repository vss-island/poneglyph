//! `SET`, `SHOW` and the modes of a transaction.

use sqlparser::ast::{
    self, Expr as Ast, TransactionAccessMode, TransactionIsolationLevel, TransactionMode,
};

use super::Plan;
use super::parse::CONSTRAINTS;
use crate::sql::bind::{name_of, split_name};
use crate::sql::error::{SqlError, code};

/// Settings with their only value, except for those that just describe the client.
const SETTINGS: [(&str, &str); 29] = [
    ("client_encoding", "UTF8"),
    ("server_encoding", "UTF8"),
    ("datestyle", "ISO, MDY"),
    ("intervalstyle", "postgres"),
    ("timezone", "UTC"),
    ("standard_conforming_strings", "on"),
    ("integer_datetimes", "on"),
    ("transaction_isolation", "read committed"),
    ("default_transaction_isolation", "read committed"),
    ("default_table_access_method", "heap"),
    ("max_identifier_length", "63"),
    // No statement is ended because it takes long.
    ("statement_timeout", "0"),
    ("lock_timeout", "0"),
    ("idle_in_transaction_session_timeout", "0"),
    ("idle_session_timeout", "0"),
    ("transaction_timeout", "0"),
    ("default_transaction_read_only", "off"),
    ("default_transaction_deferrable", "off"),
    ("synchronous_commit", "on"),
    ("bytea_output", "hex"),
    ("default_tablespace", ""),
    ("default_with_oids", "off"),
    // These are about what there isn't here, see `check_setting`.
    ("check_function_bodies", "on"),
    ("row_security", "on"),
    ("xmloption", "content"),
    ("client_min_messages", "notice"),
    // psql asks before it makes a text of a new password.
    ("password_encryption", "scram-sha-256"),
    ("server_version_num", "160000"),
    ("server_version", crate::sql::SERVER_VERSION),
];

/// Whether a `COPY` commits what it has read from time to time, if it isn't in a transaction. This is the only setting
/// that can change.
pub(crate) const COPY_IN_PARTS: &str = "poneglyph.copy_in_parts";

pub(crate) fn setting(name: &str) -> Option<&'static str> {
    match name {
        "transaction_isolation_level" => setting("transaction_isolation"),
        "search_path" => Some("public"),
        "application_name" => Some(""),
        "extra_float_digits" => Some("1"),
        _ => SETTINGS.iter().find(|(n, _)| *n == name).map(|(_, v)| *v),
    }
}

pub(crate) fn no_setting(name: &str) -> SqlError {
    let message = format!("unrecognized configuration parameter \"{name}\"");
    SqlError::new(code::NO_SETTING, message)
}

pub(super) fn plan_set(set: &ast::Set) -> Result<Plan, SqlError> {
    let (name, values) = match set {
        ast::Set::SingleAssignment {
            scope,
            hivevar: false,
            variable,
            values,
        } => match split_name(variable)? {
            (None, name) => (name, values.as_slice()),
            (Some(schema), name) if format!("{schema}.{name}") == COPY_IN_PARTS => {
                let is_local = *scope == Some(ast::ContextModifier::Local);
                return plan_copy_in_parts(values, is_local);
            }
            (Some(_), _) => return Err(no_setting(&variable.to_string())),
        },
        ast::Set::SetTimeZone { value, .. } => ("timezone".into(), std::slice::from_ref(value)),
        ast::Set::SetNames {
            charset_name,
            collation_name: None,
        } => {
            let known = ["utf8", "utf-8"].contains(&charset_name.value.to_lowercase().as_str());
            return if known {
                Ok(Plan::Accepted("SET"))
            } else {
                Err(SqlError::unsupported(set))
            };
        }
        ast::Set::SetTransaction {
            modes,
            snapshot: None,
            session,
        } => {
            let read_only = transaction_modes(modes)?;
            return match (session, read_only) {
                (false, read_only) => Ok(Plan::SetTransaction { read_only }),
                (true, None | Some(false)) => Ok(Plan::Accepted("SET")),
                (true, Some(true)) => Err(SqlError::unsupported(set)),
            };
        }
        _ => return Err(SqlError::unsupported(set)),
    };
    if name == CONSTRAINTS {
        return plan_constraints(values);
    }
    let values: Vec<String> = values
        .iter()
        .map(|v| match v {
            Ast::Value(v) => v.value.clone().into_string().unwrap_or(v.to_string()),
            v => v.to_string(),
        })
        .collect();
    check_setting(&name, &values.join(", "))?;
    Ok(Plan::Accepted("SET"))
}

fn plan_copy_in_parts(values: &[Ast], is_local: bool) -> Result<Plan, SqlError> {
    if values.len() > 1 {
        let message = format!("SET {COPY_IN_PARTS} takes only one argument");
        return Err(SqlError::new(code::INVALID_PARAMETER, message));
    }
    let value = match values {
        [Ast::Value(value)] => value.value.clone().into_string(),
        _ => None,
    };
    let value = value.unwrap_or_else(|| values.first().map(Ast::to_string).unwrap_or_default());
    let is_on = match value.to_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => true,
        "off" | "false" | "no" | "0" | "default" => false,
        _ => {
            let message = format!("parameter \"{COPY_IN_PARTS}\" requires a Boolean value");
            return Err(SqlError::new(code::INVALID_PARAMETER, message));
        }
    };
    Ok(copy_in_parts("SET", is_on, is_local))
}

fn copy_in_parts(tag: &'static str, is_on: bool, is_local: bool) -> Plan {
    Plan::SetCopyInParts {
        tag,
        is_on,
        is_local,
    }
}

pub(super) fn plan_reset(reset: &ast::Reset) -> Result<Plan, SqlError> {
    Ok(match reset {
        ast::Reset::ALL => copy_in_parts("RESET", false, false),
        ast::Reset::ConfigurationParameter(name)
            if name.to_string().eq_ignore_ascii_case(COPY_IN_PARTS) =>
        {
            copy_in_parts("RESET", false, false)
        }
        // The others never change.
        _ => Plan::Accepted("RESET"),
    })
}

/// Whether a setting can have a value, which is one that changes nothing.
pub(crate) fn check_setting(name: &str, value: &str) -> Result<(), SqlError> {
    let value = value.to_lowercase();
    let known = setting(name)
        .ok_or_else(|| no_setting(name))?
        .to_lowercase();
    let switch = |value: &str| match value {
        "on" | "true" | "yes" | "1" => Some(true),
        "off" | "false" | "no" | "0" => Some(false),
        _ => None,
    };
    let accepted = match name {
        // These say something about the client, or can't change any result.
        "application_name" | "extra_float_digits" => true,
        // Names without a schema are only looked for in `public`.
        "search_path" => {
            let mut schemas = value.split(',').map(|s| s.trim().trim_matches('"'));
            value == "default"
                || schemas.all(|s| ["public", "$user", "pg_catalog", ""].contains(&s))
        }
        "client_encoding" => ["utf8", "utf-8", "unicode"].contains(&value.as_str()),
        "timezone" => ["utc", "etc/utc", "gmt", "0", "+00:00"].contains(&value.as_str()),
        "datestyle" => value.starts_with("iso"),
        "check_function_bodies" | "row_security" => switch(&value).is_some() || value == "default",
        "xmloption" => ["content", "document", "default"].contains(&value.as_str()),
        "client_min_messages" => [
            "debug5", "debug4", "debug3", "debug2", "debug1", "log", "notice", "warning", "error",
            "default",
        ]
        .contains(&value.as_str()),
        // It can have a unit.
        _ if name.ends_with("_timeout") => {
            let number = value.trim_end_matches(|c: char| c.is_ascii_alphabetic());
            number.trim() == "0" || value == "default"
        }
        _ if switch(&known).is_some() && switch(&value).is_some() => {
            switch(&known) == switch(&value)
        }
        _ => value == known || value == "default",
    };
    if !accepted {
        let only = setting(name).unwrap_or_default();
        let message = format!(
            "{name} can only be {}",
            if only.is_empty() { "''" } else { only }
        );
        return Err(SqlError::new(code::UNSUPPORTED, message));
    }
    Ok(())
}

/// `SET CONSTRAINTS`, see [`CONSTRAINTS`].
fn plan_constraints(values: &[Ast]) -> Result<Plan, SqlError> {
    let wrong = || {
        SqlError::new(
            code::SYNTAX,
            "SET CONSTRAINTS needs ALL or names of constraints",
        )
    };
    let [Ast::Value(mode), names @ ..] = values else {
        return Err(wrong());
    };
    let names = names.iter().map(|name| match name {
        Ast::Identifier(name) => Ok(name_of(name)),
        Ast::CompoundIdentifier(parts) => match &parts[..] {
            [schema, name] if name_of(schema) == "public" => Ok(name_of(name)),
            _ => Err(SqlError::unsupported("a schema other than public")),
        },
        _ => Err(wrong()),
    });
    Ok(Plan::SetConstraints {
        names: names.collect::<Result<_, _>>()?,
        is_deferred: mode.value == ast::Value::Boolean(true),
    })
}

/// Checks the modes of a transaction. Returns whether it is read-only, if they say so.
pub(super) fn transaction_modes(modes: &[TransactionMode]) -> Result<Option<bool>, SqlError> {
    let mut read_only = None;
    for mode in modes {
        match mode {
            TransactionMode::AccessMode(mode) => {
                read_only = Some(*mode == TransactionAccessMode::ReadOnly);
            }
            TransactionMode::IsolationLevel(
                TransactionIsolationLevel::ReadUncommitted
                | TransactionIsolationLevel::ReadCommitted,
            ) => {}
            TransactionMode::IsolationLevel(level) => {
                let level = format!("the isolation level {level}");
                return Err(
                    SqlError::unsupported(level).hint("Only READ COMMITTED is available so far.")
                );
            }
        }
    }
    Ok(read_only)
}
