//! `GRANT`, `REVOKE` and `ALTER DEFAULT PRIVILEGES`.

use sqlparser::ast::{self, Action, DefaultPrivilegesObjectType, GrantObjects, Privileges};

use super::user::{RoleName, grantee_name, role_name};
use super::{Plan, relations_named};
use crate::sql::bind::{name_of, split_name};
use crate::sql::catalog::{Catalog, DATABASE_NAME};
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;
use crate::sql::needs::{self, Need};
use crate::sql::rights::{Kind, Rights};

/// Whether the things are there is only looked up when the statement runs.
#[derive(Clone, Debug)]
pub(crate) struct GrantPlan {
    pub on: GrantOn,
    pub change: RightsChange,
}

#[derive(Clone, Debug)]
pub(crate) enum GrantOn {
    /// Without a kind, it says `TABLE` or nothing, which can also be a view or a sequence.
    Named(Option<Kind>, Vec<Name>),
    /// All tables and views, or all sequences.
    All(Kind, Vec<String>),
    Schemas(Vec<String>),
    Database,
    /// What these roles make from now on. Without any, it is the current one.
    New {
        kind: Kind,
        by: Vec<RoleName>,
        /// Without any, it is for all.
        schemas: Vec<String>,
    },
    /// Something that there is nothing of, such as all functions.
    Nothing(Vec<String>),
}

#[derive(Clone, Debug)]
pub(crate) struct RightsChange {
    pub is_grant: bool,
    /// Those on the whole thing. `None` for `ALL`.
    pub rights: Option<Rights>,
    /// Those on single columns.
    pub columns: Vec<(String, Rights)>,
    /// `None` is `PUBLIC`.
    pub to: Vec<Option<RoleName>>,
    /// `WITH GRANT OPTION`, or `GRANT OPTION FOR`.
    pub option: bool,
    pub cascade: bool,
    pub by: Option<RoleName>,
}

impl GrantPlan {
    pub fn tag(&self) -> &'static str {
        match (&self.on, self.change.is_grant) {
            (GrantOn::New { .. }, _) => "ALTER DEFAULT PRIVILEGES",
            (_, true) => "GRANT",
            (_, false) => "REVOKE",
        }
    }
}

pub(super) fn plan_grant(grant: &ast::Grant, catalog: &Catalog) -> Result<Plan, SqlError> {
    if grant.as_grantor.is_some() || grant.current_grants.is_some() {
        return Err(super::unsupported_clause(grant));
    }
    let mut change = change(true, &grant.privileges, &grant.grantees)?;
    change.option = grant.with_grant_option;
    change.by = grant.granted_by.as_ref().map(role_name).transpose()?;
    make(objects(grant.objects.as_ref(), catalog)?, change)
}

pub(super) fn plan_revoke(revoke: &ast::Revoke, catalog: &Catalog) -> Result<Plan, SqlError> {
    let mut change = change(false, &revoke.privileges, &revoke.grantees)?;
    change.option = revoke.grant_option_for;
    change.cascade = revoke.cascade == Some(ast::CascadeOption::Cascade);
    change.by = revoke.granted_by.as_ref().map(role_name).transpose()?;
    make(objects(revoke.objects.as_ref(), catalog)?, change)
}

pub(super) fn plan_default_rights(alter: &ast::AlterDefaultPrivileges) -> Result<Plan, SqlError> {
    let (mut by, mut schemas) = (Vec::new(), Vec::new());
    for option in &alter.options {
        match option {
            ast::DefaultPrivilegesOption::ForRole(roles) => {
                by = roles.iter().map(role_name).collect::<Result<_, _>>()?;
            }
            ast::DefaultPrivilegesOption::InSchema(names) => {
                schemas = self::schemas(names)?;
            }
        }
    }
    let (object_type, change) = match &alter.operation {
        ast::AlterDefaultPrivilegesOperation::Grant {
            privileges,
            object_type,
            grantees,
            with_grant_option,
        } => {
            let mut change = change(true, privileges, grantees)?;
            change.option = *with_grant_option;
            (object_type, change)
        }
        ast::AlterDefaultPrivilegesOperation::Revoke {
            grant_option_for,
            privileges,
            object_type,
            grantees,
            cascade,
        } => {
            let mut change = change(false, privileges, grantees)?;
            change.option = *grant_option_for;
            change.cascade = *cascade == Some(ast::CascadeOption::Cascade);
            (object_type, change)
        }
    };
    if !change.columns.is_empty() {
        let message = "default privileges cannot be set for columns";
        return Err(SqlError::new(code::BAD_GRANT, message));
    }
    let kind = match object_type {
        DefaultPrivilegesObjectType::Tables => Kind::Table,
        DefaultPrivilegesObjectType::Sequences => Kind::Sequence,
        DefaultPrivilegesObjectType::Types => Kind::Type,
        DefaultPrivilegesObjectType::Schemas if !schemas.is_empty() => {
            let message = "cannot use IN SCHEMA clause when using GRANT/REVOKE ON SCHEMAS";
            return Err(SqlError::new(code::BAD_GRANT, message));
        }
        DefaultPrivilegesObjectType::Schemas => Kind::Schema,
        // Nobody can make any of these here.
        _ => return Ok(Plan::Accepted("ALTER DEFAULT PRIVILEGES")),
    };
    make(GrantOn::New { kind, by, schemas }, change)
}

fn make(on: GrantOn, change: RightsChange) -> Result<Plan, SqlError> {
    let kind = match &on {
        GrantOn::Named(kind, _) => *kind,
        GrantOn::All(kind, _) | GrantOn::New { kind, .. } => Some(*kind),
        GrantOn::Schemas(_) => Some(Kind::Schema),
        GrantOn::Database => Some(Kind::Database),
        GrantOn::Nothing(_) => return Ok(Plan::Grant(GrantPlan { on, change })),
    };
    if let (Some(kind), Some(rights)) = (kind, change.rights) {
        check_kind(rights, kind)?;
    }
    if !change.columns.is_empty() && !matches!(kind, None | Some(Kind::Table)) {
        let message = "column privileges are only valid for relations";
        return Err(SqlError::new(code::BAD_GRANT, message));
    }
    if change.is_grant && change.option && change.to.contains(&None) {
        let message = "grant options can only be granted to roles";
        return Err(SqlError::new(code::BAD_GRANT, message));
    }
    Ok(Plan::Grant(GrantPlan { on, change }))
}

/// Fails if there is a right that something of this kind never has.
pub(crate) fn check_kind(rights: Rights, kind: Kind) -> Result<(), SqlError> {
    let Some(name) = rights.without(kind.all()).names().next() else {
        return Ok(());
    };
    let is_of_sequences = Rights::named(name).is_some_and(|right| Kind::Sequence.all().has(right));
    let title = match kind {
        // A sequence can also be called a table.
        Kind::Table if !is_of_sequences => "relation",
        kind => kind.title(),
    };
    let message = format!("invalid privilege type {name} for {title}");
    Err(SqlError::new(code::BAD_GRANT, message))
}

fn change(
    is_grant: bool,
    privileges: &Privileges,
    grantees: &[ast::Grantee],
) -> Result<RightsChange, SqlError> {
    let mut rights = Some(Rights::NONE);
    let mut columns: Vec<(String, Rights)> = Vec::new();
    match privileges {
        Privileges::All { .. } => rights = None,
        Privileges::Actions(actions) => {
            for action in actions {
                let (right, names) = right(action)?;
                match names {
                    None => rights = rights.map(|all| all.and(right)),
                    Some(names) => {
                        columns.extend(names.iter().map(|name| (name_of(name), right)));
                    }
                }
            }
        }
    }
    if columns.iter().any(|(_, right)| *right == Rights::SELECT) {
        return Err(SqlError::unsupported("SELECT for single columns")
            .hint("Grant SELECT on a view that has only these columns."));
    }
    let to = grantees.iter().map(grantee_name);
    Ok(RightsChange {
        is_grant,
        rights,
        columns,
        to: to.collect::<Result<_, _>>()?,
        option: false,
        cascade: false,
        by: None,
    })
}

fn right(action: &Action) -> Result<(Rights, Option<&[ast::Ident]>), SqlError> {
    Ok(match action {
        Action::Select { columns } => (Rights::SELECT, columns.as_deref()),
        Action::Insert { columns } => (Rights::INSERT, columns.as_deref()),
        Action::Update { columns } => (Rights::UPDATE, columns.as_deref()),
        Action::References { columns } => (Rights::REFERENCES, columns.as_deref()),
        Action::Delete => (Rights::DELETE, None),
        Action::Truncate => (Rights::TRUNCATE, None),
        Action::Trigger => (Rights::TRIGGER, None),
        Action::Usage => (Rights::USAGE, None),
        Action::Connect => (Rights::CONNECT, None),
        Action::Temporary => (Rights::TEMPORARY, None),
        Action::Create { obj_type: None } => (Rights::CREATE, None),
        Action::Execute { obj_type: None } => (Rights::EXECUTE, None),
        other => {
            let message = format!("unrecognized privilege type \"{other}\"");
            return Err(SqlError::new(code::SYNTAX, message));
        }
    })
}

/// The schemas whose contents a statement is about.
fn looked_into(names: &[ast::ObjectName]) -> Result<Vec<String>, SqlError> {
    let names = schemas(names)?;
    for name in &names {
        needs::note(Need::of(&Name::new(name, ""), Rights::NONE));
    }
    Ok(names)
}

fn objects(objects: Option<&GrantObjects>, catalog: &Catalog) -> Result<GrantOn, SqlError> {
    let Some(objects) = objects else {
        return Err(SqlError::new(code::SYNTAX, "it must say on what"));
    };
    Ok(match objects {
        GrantObjects::Tables(names) => GrantOn::Named(None, relations_named(names, catalog)?),
        GrantObjects::Sequences(names) => {
            GrantOn::Named(Some(Kind::Sequence), relations_named(names, catalog)?)
        }
        GrantObjects::AllTablesInSchema { schemas } => {
            GrantOn::All(Kind::Table, looked_into(schemas)?)
        }
        GrantObjects::AllSequencesInSchema { schemas } => {
            GrantOn::All(Kind::Sequence, looked_into(schemas)?)
        }
        GrantObjects::AllFunctionsInSchema { schemas }
        | GrantObjects::AllProceduresInSchema { schemas }
        | GrantObjects::AllRoutinesInSchema { schemas } => {
            GrantOn::Nothing(self::schemas(schemas)?)
        }
        GrantObjects::Schemas(names) => GrantOn::Schemas(schemas(names)?),
        GrantObjects::Databases(names) => {
            for name in names {
                let (_, name) = split_name(name)?;
                if name != DATABASE_NAME {
                    let message = format!("database \"{name}\" does not exist");
                    return Err(SqlError::new("3D000", message));
                }
            }
            GrantOn::Database
        }
        other => return Err(SqlError::unsupported(format!("rights on {other}"))),
    })
}

fn schemas(names: &[ast::ObjectName]) -> Result<Vec<String>, SqlError> {
    let names = names.iter().map(|name| Ok(split_name(name)?.1));
    names.collect()
}
