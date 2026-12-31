//! `CREATE USER`, `ALTER USER` and `DROP USER`, and who is a member of which group. A group is a role like a user, and
//! `CREATE USER` only means that it can log in.

use std::fmt;

use sqlparser::ast::{self, AlterRoleOperation, Expr as Ast, Ident, Password, RoleOption};

use super::Plan;
use crate::sql::bind::{name_of, split_name};
use crate::sql::error::{SqlError, code};
use crate::sql::user::{Flags, no_user};

#[derive(Clone, Debug)]
pub(crate) enum UserPlan {
    Create {
        name: String,
        password: Option<NewPassword>,
        flags: Flags,
        /// Those that it becomes a member of.
        groups: Vec<String>,
        /// Those that become members of it, and whether they may add others.
        members: Vec<(RoleName, bool)>,
    },
    Alter {
        name: RoleName,
        change: UserChange,
    },
    Drop {
        names: Vec<RoleName>,
        if_exists: bool,
    },
    /// Adds members to groups.
    Join {
        groups: Vec<String>,
        members: Vec<RoleName>,
        options: Vec<(JoinOption, bool)>,
        by: Option<RoleName>,
    },
    Leave {
        groups: Vec<String>,
        members: Vec<RoleName>,
        /// Takes only this away.
        option: Option<JoinOption>,
        by: Option<RoleName>,
        cascade: bool,
    },
}

/// How a statement names a role.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum RoleName {
    Named(String),
    /// `CURRENT_USER` or `CURRENT_ROLE`
    Current,
    /// `SESSION_USER`
    Session,
}

/// What a membership allows, as in `GRANT … WITH ADMIN OPTION`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JoinOption {
    Admin,
    Inherit,
    Set,
}

#[derive(Clone, Debug)]
pub(crate) enum UserChange {
    Options {
        /// The password is `None` for `PASSWORD NULL`.
        password: Option<Option<NewPassword>>,
        flags: Vec<(Flags, bool)>,
    },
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
            Self::Join { .. } => "GRANT ROLE",
            Self::Leave { .. } => "REVOKE ROLE",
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
    let mut flags = Flags::FIRST;
    for (flag, given) in [
        (Flags::LOGIN, login),
        (Flags::INHERIT, inherit),
        (Flags::BYPASS_RLS, bypassrls),
        (Flags::SUPERUSER, superuser),
        (Flags::CREATE_DATABASE, create_db),
        (Flags::CREATE_ROLE, create_role),
        (Flags::REPLICATION, replication),
    ] {
        if let Some(on) = given {
            flags.set(flag, *on);
        }
    }
    check_limits(connection_limit.as_ref(), valid_until.as_ref())?;
    let name = match split_name(name)? {
        (None, name) => new_name(name)?,
        _ => return Err(SqlError::new(code::SYNTAX, "a role has no schema")),
    };
    let password = password.as_ref().map(new_password).transpose()?;
    let others = role.iter().chain(user).map(|name| (name, false));
    let members = others.chain(admin.iter().map(|name| (name, true)));
    let members = members.map(|(name, is_admin)| Ok::<_, SqlError>((role_name(name)?, is_admin)));
    Ok(Plan::User(UserPlan::Create {
        name,
        password: password.flatten(),
        flags,
        groups: in_role.iter().chain(in_group).map(name_of).collect(),
        members: members.collect::<Result<_, _>>()?,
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
            let (mut password, mut flags) = (None, Vec::new());
            for option in options {
                let (flag, on) = match option {
                    RoleOption::Password(new) => {
                        if password.is_some() {
                            return Err(redundant());
                        }
                        password = Some(new_password(new)?);
                        continue;
                    }
                    RoleOption::ConnectionLimit(limit) => {
                        check_limits(Some(limit), None)?;
                        continue;
                    }
                    RoleOption::ValidUntil(time) => {
                        check_limits(None, Some(time))?;
                        continue;
                    }
                    RoleOption::Login(on) => (Flags::LOGIN, on),
                    RoleOption::BypassRLS(on) => (Flags::BYPASS_RLS, on),
                    RoleOption::CreateDB(on) => (Flags::CREATE_DATABASE, on),
                    RoleOption::CreateRole(on) => (Flags::CREATE_ROLE, on),
                    RoleOption::Inherit(on) => (Flags::INHERIT, on),
                    RoleOption::Replication(on) => (Flags::REPLICATION, on),
                    RoleOption::SuperUser(on) => (Flags::SUPERUSER, on),
                };
                if flags.iter().any(|(known, _)| *known == flag) {
                    return Err(redundant());
                }
                flags.push((flag, *on));
            }
            UserChange::Options { password, flags }
        }
        _ => return Err(SqlError::unsupported("settings of a role")),
    };
    Ok(Plan::User(UserPlan::Alter {
        name: role_name(name)?,
        change,
    }))
}

pub(super) fn plan_drop_users(
    names: &[ast::ObjectName],
    if_exists: bool,
) -> Result<Plan, SqlError> {
    let names = names.iter().map(|name| match split_name(name)? {
        (None, name) => Ok(RoleName::Named(name)),
        _ => Err(SqlError::new(code::SYNTAX, "a role has no schema")),
    });
    Ok(Plan::User(UserPlan::Drop {
        names: names.collect::<Result<_, _>>()?,
        if_exists,
    }))
}

pub(super) fn plan_join(grant: &ast::GrantRole) -> Result<Plan, SqlError> {
    let options = grant.options.iter().map(|option| {
        let on = option.value != ast::RoleGrantOptionValue::False;
        Ok::<_, SqlError>((join_option(&option.name)?, on))
    });
    Ok(Plan::User(UserPlan::Join {
        groups: grant.roles.iter().map(name_of).collect(),
        members: role_names(&grant.grantees)?,
        options: options.collect::<Result<_, _>>()?,
        by: grant.granted_by.as_ref().map(role_name).transpose()?,
    }))
}

pub(super) fn plan_leave(revoke: &ast::RevokeRole) -> Result<Plan, SqlError> {
    Ok(Plan::User(UserPlan::Leave {
        groups: revoke.roles.iter().map(name_of).collect(),
        members: role_names(&revoke.grantees)?,
        option: revoke.option_for.as_ref().map(join_option).transpose()?,
        by: revoke.granted_by.as_ref().map(role_name).transpose()?,
        cascade: revoke.cascade == Some(ast::CascadeOption::Cascade),
    }))
}

fn join_option(name: &Ident) -> Result<JoinOption, SqlError> {
    match name.value.to_lowercase().as_str() {
        "admin" => Ok(JoinOption::Admin),
        "inherit" => Ok(JoinOption::Inherit),
        "set" => Ok(JoinOption::Set),
        name => {
            let message = format!("unrecognized role option \"{name}\"");
            Err(SqlError::new(code::SYNTAX, message))
        }
    }
}

fn role_names(grantees: &[ast::Grantee]) -> Result<Vec<RoleName>, SqlError> {
    let names = grantees.iter().map(|grantee| match grantee_name(grantee)? {
        Some(name) => Ok(name),
        None => {
            let message = "role specification \"public\" can't be a member";
            Err(SqlError::new(code::SYNTAX, message))
        }
    });
    names.collect()
}

/// Whom a `GRANT` or `REVOKE` is about, or `None` for `PUBLIC`.
pub(super) fn grantee_name(grantee: &ast::Grantee) -> Result<Option<RoleName>, SqlError> {
    use ast::GranteesType as Type;
    if grantee.grantee_type == Type::Public {
        return Ok(None);
    }
    let is_known = matches!(grantee.grantee_type, Type::None | Type::Group);
    let Some(ast::GranteeName::ObjectName(name)) = grantee.name.as_ref().filter(|_| is_known)
    else {
        return Err(SqlError::unsupported(format!("a right for {grantee}")));
    };
    let [ast::ObjectNamePart::Identifier(name)] = &name.0[..] else {
        return Err(SqlError::new(code::SYNTAX, "a role has no schema"));
    };
    if name.value.eq_ignore_ascii_case("public") {
        return Ok(None);
    }
    role_name(name).map(Some)
}

/// What a name in the place of a role stands for.
pub(super) fn role_name(name: &Ident) -> Result<RoleName, SqlError> {
    let reserved = |name: &str| {
        let message = format!("role name \"{name}\" is reserved");
        Err(SqlError::new(code::RESERVED_NAME, message))
    };
    match (name.quote_style, name_of(name).as_str()) {
        (None, "current_user" | "current_role") => Ok(RoleName::Current),
        (None, "session_user") => Ok(RoleName::Session),
        (_, name @ "none") => reserved(name),
        (_, "public") => Err(no_user("public")),
        (_, name) => Ok(RoleName::Named(name.into())),
    }
}

fn redundant() -> SqlError {
    SqlError::new(code::SYNTAX, "conflicting or redundant options")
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
    if ["current_user", "current_role", "session_user"].contains(&&*name) {
        let message = format!("{} cannot be used as a role name here", name.to_uppercase());
        return Err(SqlError::new(code::RESERVED_NAME, message));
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
