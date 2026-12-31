//! `EXPLAIN` and `EXPLAIN ANALYZE`.

use std::sync::Arc;

use sqlparser::ast::{Expr as Ast, Statement as Sql};

use super::Plan;
use crate::sql::bind::name_of;
use crate::sql::error::{SqlError, code};

#[derive(Debug)]
pub(crate) struct ExplainPlan {
    pub plan: Plan,
    /// Whether to run it too.
    pub analyze: bool,
}

/// `plan` is for the statement in it.
pub(crate) fn plan_explain(
    sql: &Sql,
    plan: impl FnOnce(&Sql) -> Result<Plan, SqlError>,
) -> Result<Plan, SqlError> {
    let Sql::Explain {
        analyze,
        query_plan: false,
        estimate: false,
        statement,
        format: None,
        options,
        ..
    } = sql
    else {
        return Err(SqlError::unsupported("this EXPLAIN"));
    };
    let mut analyze = *analyze;
    for option in options.iter().flatten() {
        let name = name_of(&option.name).to_lowercase();
        let value = option.arg.as_ref().map(|value| match value {
            Ast::Value(value) => {
                let text = value.value.clone().into_string();
                text.unwrap_or_else(|| value.to_string())
            }
            value => value.to_string(),
        });
        let value = value.unwrap_or_else(|| "on".into()).to_lowercase();
        if name == "format" {
            if value != "text" {
                let message = format!("EXPLAIN with the format {value}");
                return Err(SqlError::unsupported(message));
            }
            continue;
        }
        let known = [
            "analyze", "verbose", "costs", "settings", "buffers", "wal", "timing", "summary",
        ];
        if !known.contains(&name.as_str()) {
            let message = format!("unrecognized EXPLAIN option \"{name}\"");
            return Err(SqlError::new(code::SYNTAX, message));
        }
        let is_on = match value.as_str() {
            "on" | "true" | "1" => true,
            "off" | "false" | "0" => false,
            _ => {
                let message = format!("{name} requires a Boolean value");
                return Err(SqlError::new(code::SYNTAX, message));
            }
        };
        // The others would add what isn't known here, or leave out what is never there.
        if name == "analyze" {
            analyze = is_on;
        }
    }
    let is_known = matches!(
        **statement,
        Sql::Query(_)
            | Sql::Insert(_)
            | Sql::Update(_)
            | Sql::Delete(_)
            | Sql::Merge(_)
            | Sql::Execute { .. }
    );
    if !is_known {
        let text = statement.to_string();
        let word = text.split_whitespace().next().unwrap_or_default();
        let message = format!("EXPLAIN of {word}");
        return Err(SqlError::unsupported(message));
    }
    let plan = plan(statement)?;
    Ok(Plan::Explain(Arc::new(ExplainPlan { plan, analyze })))
}
