//! `CREATE SCHEMA`, `ALTER SCHEMA` and `DROP SCHEMA`, and the names of types in stored SQL.

use std::ops::ControlFlow;

use sqlparser::ast::{
    self, AlterSchemaOperation, ArrayElemTypeDef, DataType, Expr, ObjectName, SchemaName,
    Statement as Sql, VisitMut, VisitorMut,
};

use super::create_table::check_name;
use super::user::RoleName;
use super::{Plan, unsupported_clause};
use crate::sql::bind::{name_of, split_name};
use crate::sql::enums::Types;
use crate::sql::error::{SqlError, code};
use crate::sql::name::{Name, PUBLIC};

#[derive(Clone, Debug)]
pub(crate) enum SchemaPlan {
    Create {
        /// Without one, it is called like its owner.
        name: Option<String>,
        /// Without one, it belongs to whoever makes it.
        owner: Option<RoleName>,
        if_not_exists: bool,
    },
    Rename {
        name: String,
        to: String,
    },
    SetOwner {
        name: String,
        to: RoleName,
    },
    Drop {
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
}

impl SchemaPlan {
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Create { .. } => "CREATE SCHEMA",
            Self::Rename { .. } | Self::SetOwner { .. } => "ALTER SCHEMA",
            Self::Drop { .. } => "DROP SCHEMA",
        }
    }
}

/// The name of a schema by itself.
pub(super) fn schema_named(name: &ObjectName) -> Result<String, SqlError> {
    match split_name(name)? {
        (None, name) => Ok(name),
        (Some(database), _) => {
            let message = format!("cross-database references are not implemented: {database}");
            Err(SqlError::unsupported(message))
        }
    }
}

/// Fails if nobody may give a schema this name.
fn check_new_schema(name: &str) -> Result<(), SqlError> {
    check_name(name)?;
    if name.starts_with("pg_") {
        let message = format!("unacceptable schema name \"{name}\"");
        let hint = "The prefix \"pg_\" is reserved for system schemas.";
        return Err(SqlError::new(code::RESERVED_NAME, message).hint(hint));
    }
    Ok(())
}

pub(super) fn plan_create_schema(sql: &Sql) -> Result<Plan, SqlError> {
    let Sql::CreateSchema {
        schema_name,
        if_not_exists,
        or_replace: false,
        with: None,
        options: None,
        default_collate_spec: None,
        clone: None,
    } = sql
    else {
        return Err(unsupported_clause(sql));
    };
    let role = |name: &ast::Ident| match name.value.to_ascii_lowercase().as_str() {
        "current_user" | "current_role" if name.quote_style.is_none() => RoleName::Current,
        "session_user" if name.quote_style.is_none() => RoleName::Session,
        _ => RoleName::Named(name_of(name)),
    };
    let (name, owner) = match schema_name {
        SchemaName::Simple(name) => (Some(schema_named(name)?), None),
        SchemaName::UnnamedAuthorization(owner) => (None, Some(role(owner))),
        SchemaName::NamedAuthorization(name, owner) => {
            (Some(schema_named(name)?), Some(role(owner)))
        }
    };
    if let Some(name) = &name {
        check_new_schema(name)?;
    }
    Ok(Plan::Schema(SchemaPlan::Create {
        name,
        owner,
        if_not_exists: *if_not_exists,
    }))
}

pub(super) fn plan_alter_schema(sql: &Sql, alter: &ast::AlterSchema) -> Result<Plan, SqlError> {
    let name = schema_named(&alter.name)?;
    Ok(Plan::Schema(match &alter.operations[..] {
        [AlterSchemaOperation::Rename { name: to }] if !alter.if_exists => {
            let to = schema_named(to)?;
            check_new_schema(&to)?;
            SchemaPlan::Rename { name, to }
        }
        [AlterSchemaOperation::OwnerTo { owner }] if !alter.if_exists => SchemaPlan::SetOwner {
            name,
            to: match owner {
                ast::Owner::Ident(name) => RoleName::Named(name_of(name)),
                ast::Owner::CurrentRole | ast::Owner::CurrentUser => RoleName::Current,
                ast::Owner::SessionUser => RoleName::Session,
            },
        },
        _ => return Err(unsupported_clause(sql)),
    }))
}

pub(super) fn plan_drop_schemas(
    names: &[ObjectName],
    if_exists: bool,
    cascade: bool,
) -> Result<Plan, SqlError> {
    let names = names.iter().map(schema_named);
    Ok(Plan::Schema(SchemaPlan::Drop {
        names: names.collect::<Result<_, _>>()?,
        if_exists,
        cascade,
    }))
}

/// Asked for each type that a user can have made, by the schema and the name in the SQL. Returns what it is to be called there.
struct TypeNames<F>(F);

impl<F: FnMut(Option<&str>, &str) -> Option<Name>> TypeNames<F> {
    fn change(&mut self, ty: &mut DataType) {
        match ty {
            DataType::Array(
                ArrayElemTypeDef::SquareBracket(element, _)
                | ArrayElemTypeDef::Qualified(element, _)
                | ArrayElemTypeDef::AngleBracket(element),
            ) => self.change(element),
            DataType::Custom(name, _) => {
                if let Ok((schema, own)) = split_name(name)
                    && let Some(new) = (self.0)(schema.as_deref(), &own)
                {
                    *name = new.written();
                }
            }
            _ => {}
        }
    }
}

impl<F: FnMut(Option<&str>, &str) -> Option<Name>> VisitorMut for TypeNames<F> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Cast { data_type, .. } => self.change(data_type),
            Expr::TypedString(typed) => self.change(&mut typed.data_type),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Gives types other names in SQL. `new` gets the schema and the name that are there now.
pub(in crate::sql) fn rename_types(
    sql: &mut impl VisitMut,
    new: impl FnMut(Option<&str>, &str) -> Option<Name>,
) {
    let _ = sql.visit(&mut TypeNames(new));
}

/// SQL that is stored is read without a search path, so types that aren't in `public` get their schema.
pub(super) fn with_schemas_of_types<T: VisitMut + Clone>(sql: &T, types: &Types) -> T {
    let mut sql = sql.clone();
    rename_types(&mut sql, |schema, name| {
        let found = match schema {
            Some(_) => return None,
            None => types.find(None, name)?,
        };
        let name = &found.ty.definition().name;
        (name.schema() != PUBLIC).then(|| name.clone())
    });
    sql
}
