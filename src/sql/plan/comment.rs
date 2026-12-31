//! `COMMENT ON`

use sqlparser::ast::{CommentObject, Ident, ObjectName};

use super::parse::OF_CONSTRAINT;
use super::schema::schema_named;
use super::{Plan, relation_named, type_named};
use crate::sql::bind::name_of;
use crate::sql::catalog::Catalog;
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;

/// What to say about something. It is only looked up when the statement runs.
#[derive(Clone, Debug)]
pub(crate) struct CommentPlan {
    pub on: Commented,
    /// `None` takes an older one away.
    pub text: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) enum Commented {
    Table(Name),
    View(Name),
    Sequence(Name),
    Index(Name),
    Type(Name),
    Schema(String),
    /// Of a table or a view.
    Column {
        table: Name,
        name: String,
    },
    Constraint {
        table: Name,
        name: String,
    },
}

pub(super) fn plan_comment(
    what: CommentObject,
    name: &ObjectName,
    text: Option<&String>,
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    let part = |i: usize| name.0.get(i).and_then(|part| part.as_ident());
    let on = match what {
        CommentObject::Table => Commented::Table(relation_named(name, catalog)?),
        CommentObject::View => Commented::View(relation_named(name, catalog)?),
        CommentObject::Sequence => Commented::Sequence(relation_named(name, catalog)?),
        CommentObject::Index => Commented::Index(relation_named(name, catalog)?),
        CommentObject::Schema => Commented::Schema(schema_named(name)?),
        CommentObject::Type => Commented::Type(type_named(name, catalog)?),
        CommentObject::Column if part(0).is_some_and(|first| first.value == OF_CONSTRAINT) => {
            Commented::Constraint {
                name: part(1).map(name_of).unwrap_or_default(),
                table: relation_named(&ObjectName(name.0[2..].to_vec()), catalog)?,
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
                table: relation_named(&ObjectName(table), catalog)?,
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
