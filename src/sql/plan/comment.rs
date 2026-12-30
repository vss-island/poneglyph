//! `COMMENT ON`

use sqlparser::ast::{CommentObject, Ident, ObjectName};

use super::Plan;
use super::parse::OF_CONSTRAINT;
use crate::sql::bind::{name_of, split_name};
use crate::sql::error::{SqlError, code};

/// What to say about something. It is only looked up when the statement runs.
#[derive(Clone, Debug)]
pub(crate) struct CommentPlan {
    pub on: Commented,
    /// `None` takes an older one away.
    pub text: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) enum Commented {
    Table(String),
    View(String),
    Sequence(String),
    Index(String),
    Type(String),
    /// Of a table or a view.
    Column {
        table: String,
        name: String,
    },
    Constraint {
        table: String,
        name: String,
    },
}

pub(super) fn plan_comment(
    what: CommentObject,
    name: &ObjectName,
    text: Option<&String>,
) -> Result<Plan, SqlError> {
    let part = |i: usize| name.0.get(i).and_then(|part| part.as_ident());
    let on = match what {
        CommentObject::Table => Commented::Table(public_name(name)?),
        CommentObject::View => Commented::View(public_name(name)?),
        CommentObject::Sequence => Commented::Sequence(public_name(name)?),
        CommentObject::Index => Commented::Index(public_name(name)?),
        CommentObject::Type => Commented::Type(public_name(name)?),
        CommentObject::Column if part(0).is_some_and(|first| first.value == OF_CONSTRAINT) => {
            Commented::Constraint {
                name: part(1).map(name_of).unwrap_or_default(),
                table: public_name(&ObjectName(name.0[2..].to_vec()))?,
            }
        }
        CommentObject::Column => {
            let mut table = name.0.clone();
            let column: Option<Ident> = table.pop().and_then(|part| part.as_ident().cloned());
            let (Some(column), false) = (column, table.is_empty()) else {
                let message = "column name must be qualified";
                return Err(SqlError::new(code::SYNTAX, message));
            };
            Commented::Column {
                table: public_name(&ObjectName(table))?,
                name: name_of(&column),
            }
        }
        _ => return Err(SqlError::unsupported(format!("COMMENT ON {what}"))),
    };
    Ok(Plan::Comment(CommentPlan {
        on,
        // As in Postgres, an empty one is none.
        text: text.filter(|text| !text.is_empty()).cloned(),
    }))
}

fn public_name(name: &ObjectName) -> Result<String, SqlError> {
    match split_name(name)? {
        (Some(schema), _) if schema != "public" => {
            Err(SqlError::unsupported("a schema other than public"))
        }
        (_, name) => Ok(name),
    }
}
