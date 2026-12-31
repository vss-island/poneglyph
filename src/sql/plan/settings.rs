//! `SET`, `SHOW` and the modes of a transaction.

use sqlparser::ast::{self, Expr as Ast, TransactionAccessMode, TransactionMode};

use super::Plan;
use super::parse::CONSTRAINTS;
use crate::numbers::Time;
use crate::sql::bind::{name_of, split_name};
use crate::sql::error::{SqlError, code};
use crate::sql::settings::{ROLE, SESSION_USER, checked};
use crate::sql::system::quoted;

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
        ast::Set::SetRole {
            context_modifier,
            role_name,
        } => {
            return Ok(Plan::SetRole {
                is_session: false,
                name: role_name
                    .as_ref()
                    .map(name_of)
                    .filter(|name| name != "none"),
                is_local: *context_modifier == Some(ast::ContextModifier::Local),
                tag: "SET",
            });
        }
        ast::Set::SetSessionAuthorization(to) => {
            use ast::SetSessionAuthorizationParamKind as To;
            return Ok(Plan::SetRole {
                is_session: true,
                name: match &to.kind {
                    To::Default => None,
                    To::User(name) => Some(name_of(name)),
                },
                is_local: to.scope == ast::ContextModifier::Local,
                tag: "SET",
            });
        }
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
            snapshot: Some(name),
            session: false,
            ..
        } => {
            let name = name.value.clone().into_string().unwrap_or_default();
            let time = name.strip_suffix("-1").filter(|hex| hex.len() == 16);
            let time = time.and_then(|hex| u64::from_str_radix(hex, 16).ok());
            let time = time.ok_or_else(|| {
                let message = format!("invalid snapshot identifier: \"{name}\"");
                SqlError::new(code::INVALID_PARAMETER, message)
            })?;
            return Ok(Plan::SetSnapshot(Time::new(time)));
        }
        ast::Set::SetTransaction {
            modes,
            snapshot: None,
            session,
        } => {
            let modes = transaction_modes(modes)?;
            return match (session, modes) {
                (false, modes) => Ok(Plan::SetTransaction(modes)),
                (
                    true,
                    Modes {
                        read_only: Some(true),
                        ..
                    },
                ) => Err(SqlError::unsupported(set)),
                (
                    true,
                    Modes {
                        isolation: Some(level),
                        ..
                    },
                ) => Ok(Plan::Set {
                    tag: "SET",
                    change: SetChange::One(FIRST_ISOLATION.into(), Some(level)),
                    is_local: false,
                }),
                (true, _) => Ok(Plan::Accepted("SET")),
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
            Ast::Identifier(schema) if name == "search_path" => quoted(&name_of(schema)),
            Ast::Value(v) if name == "search_path" => {
                quoted(&v.value.clone().into_string().unwrap_or(v.to_string()))
            }
            Ast::Value(v) => v.value.clone().into_string().unwrap_or(v.to_string()),
            v => v.to_string(),
        })
        .collect();
    if [ROLE, SESSION_USER].contains(&name.as_str()) && values.len() == 1 {
        let is_none = is_default || (name == ROLE && values[0] == "none");
        return Ok(Plan::SetRole {
            is_session: name == SESSION_USER,
            name: (!is_none).then(|| values[0].trim_matches('"').into()),
            is_local,
            tag: "SET",
        });
    }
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
        ast::Reset::SessionAuthorization => return Ok(reset_role(true)),
        ast::Reset::ConfigurationParameter(name) => {
            let name = match split_name(name)? {
                (None, name) => name,
                (Some(schema), name) => format!("{schema}.{name}"),
            };
            if [ROLE, SESSION_USER].contains(&name.as_str()) {
                return Ok(reset_role(name == SESSION_USER));
            }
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

fn reset_role(is_session: bool) -> Plan {
    Plan::SetRole {
        is_session,
        name: None,
        is_local: false,
        tag: "RESET",
    }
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
        Ast::Identifier(name) => Ok((None, name_of(name))),
        Ast::CompoundIdentifier(parts) => match &parts[..] {
            [schema, name] => Ok((Some(name_of(schema)), name_of(name))),
            _ => Err(wrong()),
        },
        _ => Err(wrong()),
    });
    Ok(Plan::SetConstraints {
        names: names.collect::<Result<_, _>>()?,
        is_deferred: mode.value == ast::Value::Boolean(true),
    })
}

/// The setting with the isolation level of the transaction, and the one with that of transactions that say nothing.
pub(crate) const ISOLATION: &str = "transaction_isolation";
pub(crate) const FIRST_ISOLATION: &str = "default_transaction_isolation";

/// What `BEGIN` or `SET TRANSACTION` says about a transaction.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Modes {
    pub read_only: Option<bool>,
    /// As the setting shows it.
    pub isolation: Option<String>,
}

/// Checks the modes of a transaction.
pub(super) fn transaction_modes(modes: &[TransactionMode]) -> Result<Modes, SqlError> {
    let mut found = Modes::default();
    for mode in modes {
        match mode {
            TransactionMode::AccessMode(mode) => {
                found.read_only = Some(*mode == TransactionAccessMode::ReadOnly);
            }
            TransactionMode::IsolationLevel(level) => {
                found.isolation = checked(ISOLATION, Some(&level.to_string()))?;
            }
        }
    }
    Ok(found)
}
