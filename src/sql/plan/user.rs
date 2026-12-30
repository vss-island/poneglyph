//! `CREATE USER`, `ALTER USER` and `DROP USER`. `ROLE` means the same, because there are no groups of users.

use std::fmt;

use sqlparser::ast::{self, AlterRoleOperation, Expr as Ast, Ident, Password, RoleOption};

use super::Plan;
use crate::sql::bind::{name_of, split_name};
use crate::sql::error::{SqlError, code};

#[derive(Clone, Debug)]
pub(crate) enum UserPlan {
    Create {
        name: String,
        password: Option<NewPassword>,
    },
    Alter {
        name: String,
        change: UserChange,
    },
    Drop {
        names: Vec<String>,
        if_exists: bool,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum UserChange {
    /// Of what every user may do, so nothing changes.
    Nothing,
    Password(Option<NewPassword>),
    Name(String),
}

/// What a client has sent as a password.
#[derive(Clone)]
pub(crate) struct NewPassword(pub String);

impl fmt::Debug for NewPassword {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NewPassword")
    }
}

impl UserPlan {
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Create { .. } => "CREATE ROLE",
            Self::Alter { .. } => "ALTER ROLE",
            Self::Drop { .. } => "DROP ROLE",
        }
    }
}

pub(super) fn plan_create_user(create: &ast::CreateRole) -> Result<Plan, SqlError> {
    let ast::CreateRole {
        keyword: _,
        names,
        if_not_exists: false,
        login,
        inherit,
        bypassrls,
        password,
        superuser,
        create_db,
        create_role,
        replication,
        connection_limit,
        valid_until,
        in_role,
        in_group,
        role,
        user,
        admin,
        authorization_owner: None,
    } = create
    else {
        return Err(SqlError::unsupported("CREATE ROLE IF NOT EXISTS"));
    };
    let [name] = &names[..] else {
        let message = "CREATE ROLE makes one user at a time";
        return Err(SqlError::new(code::SYNTAX, message));
    };
    if [in_role, in_group, role, user, admin]
        .iter()
        .any(|list| !list.is_empty())
    {
        return Err(SqlError::unsupported("a role with members"));
    }
    if !login.unwrap_or(false) {
        return Err(SqlError::unsupported("a role that can't log in")
            .hint("Use CREATE USER, or add LOGIN."));
    }
    let flags = [
        (inherit, "NOINHERIT"),
        (bypassrls, "NOBYPASSRLS"),
        (superuser, "NOSUPERUSER"),
        (create_db, "NOCREATEDB"),
        (create_role, "NOCREATEROLE"),
        (replication, "NOREPLICATION"),
    ];
    for (flag, name) in flags {
        check_flag(flag.unwrap_or(true), name)?;
    }
    check_limits(connection_limit.as_ref(), valid_until.as_ref())?;
    let name = match split_name(name)? {
        (None, name) => new_name(name)?,
        _ => return Err(SqlError::new(code::SYNTAX, "a role has no schema")),
    };
    let password = password.as_ref().map(new_password).transpose()?;
    Ok(Plan::User(UserPlan::Create {
        name,
        password: password.flatten(),
    }))
}

pub(super) fn plan_alter_user(
    name: &Ident,
    operation: &AlterRoleOperation,
) -> Result<Plan, SqlError> {
    let change = match operation {
        AlterRoleOperation::RenameRole { role_name } => {
            UserChange::Name(new_name(name_of(role_name))?)
        }
        AlterRoleOperation::WithOptions { options } => {
            let mut change = UserChange::Nothing;
            for option in options {
                match option {
                    RoleOption::Password(password) => {
                        if matches!(change, UserChange::Password(_)) {
                            let message = "conflicting or redundant options";
                            return Err(SqlError::new(code::SYNTAX, message));
                        }
                        change = UserChange::Password(new_password(password)?);
                    }
                    RoleOption::Login(true) => {}
                    RoleOption::Login(false) => {
                        return Err(SqlError::unsupported("a role that can't log in")
                            .hint("PASSWORD NULL keeps a user from connecting."));
                    }
                    RoleOption::BypassRLS(flag) => check_flag(*flag, "NOBYPASSRLS")?,
                    RoleOption::CreateDB(flag) => check_flag(*flag, "NOCREATEDB")?,
                    RoleOption::CreateRole(flag) => check_flag(*flag, "NOCREATEROLE")?,
                    RoleOption::Inherit(flag) => check_flag(*flag, "NOINHERIT")?,
                    RoleOption::Replication(flag) => check_flag(*flag, "NOREPLICATION")?,
                    RoleOption::SuperUser(flag) => check_flag(*flag, "NOSUPERUSER")?,
                    RoleOption::ConnectionLimit(limit) => check_limits(Some(limit), None)?,
                    RoleOption::ValidUntil(time) => check_limits(None, Some(time))?,
                }
            }
            change
        }
        _ => return Err(SqlError::unsupported("settings of a role")),
    };
    Ok(Plan::User(UserPlan::Alter {
        name: name_of(name),
        change,
    }))
}

pub(super) fn plan_drop_users(
    names: &[ast::ObjectName],
    if_exists: bool,
) -> Result<Plan, SqlError> {
    let names = names.iter().map(|name| match split_name(name)? {
        (None, name) => Ok(name),
        _ => Err(SqlError::new(code::SYNTAX, "a role has no schema")),
    });
    Ok(Plan::User(UserPlan::Drop {
        names: names.collect::<Result<_, _>>()?,
        if_exists,
    }))
}

/// Refuses what would leave a user with fewer rights, because the user would have them all the same.
fn check_flag(flag: bool, name: &str) -> Result<(), SqlError> {
    if flag {
        return Ok(());
    }
    Err(SqlError::unsupported(name).hint("Every user may do everything."))
}

fn check_limits(connections: Option<&Ast>, until: Option<&Ast>) -> Result<(), SqlError> {
    if connections.is_some_and(|limit| limit.to_string() != "-1") {
        return Err(SqlError::unsupported("CONNECTION LIMIT"));
    }
    match until {
        Some(_) => Err(SqlError::unsupported("VALID UNTIL")),
        None => Ok(()),
    }
}

fn new_name(name: String) -> Result<String, SqlError> {
    if name.is_empty() {
        // Nobody could connect as this user.
        return Err(SqlError::new(code::SYNTAX, "a user needs a name"));
    }
    if name.starts_with("pg_") || ["public", "none"].contains(&&*name) {
        let message = format!("role name \"{name}\" is reserved");
        return Err(SqlError::new(code::RESERVED_NAME, message));
    }
    Ok(name)
}

/// `None` for `PASSWORD NULL`.
fn new_password(password: &Password) -> Result<Option<NewPassword>, SqlError> {
    let value = match password {
        Password::NullPassword => return Ok(None),
        Password::Password(Ast::Value(value)) => &value.value,
        Password::Password(_) => unreachable!("the parser takes a value"),
    };
    match value.clone().into_string() {
        Some(text) => Ok(Some(NewPassword(text))),
        None => Err(SqlError::new(
            code::SYNTAX,
            "a password must be a text in single quotes",
        )),
    }
}
