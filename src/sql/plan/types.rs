//! `CREATE TYPE … AS ENUM`, `ALTER TYPE` and `DROP TYPE`.

use sqlparser::ast::{
    self, AlterTypeAddValuePosition, AlterTypeOperation, Ident, ObjectName, Statement as Sql,
    UserDefinedTypeRepresentation,
};

use super::create_table::check_name;
use super::{Plan, new_name, type_named};
use crate::sql::bind::name_of;
use crate::sql::catalog::Catalog;
use crate::sql::enums::Place;
use crate::sql::error::SqlError;
use crate::sql::name::Name;

#[derive(Clone, Debug)]
pub(crate) enum TypePlan {
    Create {
        name: Name,
        labels: Vec<String>,
    },
    Alter {
        name: Name,
        change: TypeChange,
    },
    Drop {
        names: Vec<Name>,
        if_exists: bool,
        cascade: bool,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum TypeChange {
    Name(String),
    AddLabel {
        label: String,
        /// `BEFORE` another one if it is true, and otherwise `AFTER` it.
        beside: Option<(bool, String)>,
        if_not_exists: bool,
    },
    RenameLabel {
        from: String,
        to: String,
    },
}

impl TypePlan {
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Create { .. } => "CREATE TYPE",
            Self::Alter { .. } => "ALTER TYPE",
            Self::Drop { .. } => "DROP TYPE",
        }
    }
}

impl TypeChange {
    pub fn place(beside: Option<&(bool, String)>) -> Place<'_> {
        match beside {
            None => Place::Last,
            Some((true, other)) => Place::Before(other),
            Some((false, other)) => Place::After(other),
        }
    }
}

pub(super) fn plan_create_type(
    sql: &Sql,
    name: &ObjectName,
    representation: Option<&UserDefinedTypeRepresentation>,
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    let Some(UserDefinedTypeRepresentation::Enum { labels }) = representation else {
        let what = sql.to_string();
        let what = what
            .split(['(', '\''])
            .next()
            .unwrap_or_default()
            .trim_end();
        return Err(SqlError::unsupported(what).hint("CREATE TYPE makes only enums."));
    };
    let name = new_name(name, catalog)?;
    Ok(Plan::Type(TypePlan::Create {
        name,
        labels: labels.iter().map(text_of).collect(),
    }))
}

pub(super) fn plan_alter_type(alter: &ast::AlterType, catalog: &Catalog) -> Result<Plan, SqlError> {
    let change = match &alter.operation {
        AlterTypeOperation::Rename(rename) => {
            let name = name_of(&rename.new_name);
            check_name(&name)?;
            TypeChange::Name(name)
        }
        AlterTypeOperation::AddValue(add) => TypeChange::AddLabel {
            label: text_of(&add.value),
            beside: add.position.as_ref().map(|position| match position {
                AlterTypeAddValuePosition::Before(other) => (true, text_of(other)),
                AlterTypeAddValuePosition::After(other) => (false, text_of(other)),
            }),
            if_not_exists: add.if_not_exists,
        },
        AlterTypeOperation::RenameValue(rename) => TypeChange::RenameLabel {
            from: text_of(&rename.from),
            to: text_of(&rename.to),
        },
    };
    Ok(Plan::Type(TypePlan::Alter {
        name: type_named(&alter.name, catalog)?,
        change,
    }))
}

pub(super) fn plan_drop_types(
    names: &[ObjectName],
    if_exists: bool,
    cascade: bool,
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    let names = names.iter().map(|name| type_named(name, catalog));
    Ok(Plan::Type(TypePlan::Drop {
        names: names.collect::<Result<_, _>>()?,
        if_exists,
        cascade,
    }))
}

/// What is in the quotes, as it is.
fn text_of(label: &Ident) -> String {
    label.value.clone()
}
