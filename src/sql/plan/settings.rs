//! `SET`, `SHOW` and the modes of a transaction.

use sqlparser::ast::{
    self, Expr as Ast, TransactionAccessMode, TransactionIsolationLevel, TransactionMode,
};

use super::Plan;
use super::parse::CONSTRAINTS;
use crate::sql::bind::{name_of, split_name};
use crate::sql::error::{SqlError, code};
use crate::sql::settings::checked;

/// What a `SET` or `RESET` changes.
#[derive(Clone, Debug)]
pub(crate) enum SetChange {
    /// The setting, and its value as it is shown. Without one, it is as without any `SET`.
    One(String, Option<String>),
    /// As it was when the client had connected.
    Back(String),
    All,
}

pub(super) fn plan_set(set: &ast::Set) -> Result<Plan, SqlError> {
    let mut is_local = false;
    let (name, values) = match set {
        ast::Set::SingleAssignment {
            scope,
            hivevar: false,
            variable,
            values,
        } => {
            is_local = *scope == Some(ast::ContextModifier::Local);
            match split_name(variable)? {
                (None, name) => (name, values.as_slice()),
                (Some(schema), name) => (format!("{schema}.{name}"), values.as_slice()),
            }
        }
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
    // With quotes, it is a text like any other.
    let is_default = matches!(values, [Ast::Identifier(word)] if word.quote_style.is_none() && word.value.eq_ignore_ascii_case("default"));
    let values: Vec<String> = values
        .iter()
        .map(|v| match v {
            Ast::Value(v) => v.value.clone().into_string().unwrap_or(v.to_string()),
            v => v.to_string(),
        })
        .collect();
    if values.len() > 1 && !["search_path", "datestyle"].contains(&name.as_str()) {
        let message = format!("SET {name} takes only one argument");
        return Err(SqlError::new(code::INVALID_PARAMETER, message));
    }
    let value = values.join(", ");
    let value = checked(&name, (!is_default).then_some(&*value))?;
    Ok(Plan::Set {
        tag: "SET",
        change: match value {
            // DEFAULT does the same as RESET.
            None => SetChange::Back(name),
            value => SetChange::One(name, value),
        },
        is_local,
    })
}

pub(super) fn plan_reset(reset: &ast::Reset) -> Result<Plan, SqlError> {
    let change = match reset {
        ast::Reset::ALL => SetChange::All,
        // Nobody can take another name.
        ast::Reset::SessionAuthorization => return Ok(Plan::Accepted("RESET")),
        ast::Reset::ConfigurationParameter(name) => {
            let name = match split_name(name)? {
                (None, name) => name,
                (Some(schema), name) => format!("{schema}.{name}"),
            };
            checked(&name, None)?;
            SetChange::Back(name)
        }
    };
    Ok(Plan::Set {
        tag: "RESET",
        change,
        is_local: false,
    })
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
