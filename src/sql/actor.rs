//! Whom a statement runs for, and whether that role may do something.

use std::collections::BTreeSet;
use std::fmt;

use super::USER;
use super::error::{SqlError, code};
use super::rights::{Access, Kind, Rights, Role, denied, not_owner};
use super::user::{Flags, Users, Via};

/// A role with all that it has the rights of.
#[derive(Clone, Debug)]
pub(crate) struct Actor {
    pub name: String,
    pub role: Role,
    pub flags: Flags,
    /// The role itself and the groups whose rights it has. Empty for a superuser, who needs none.
    pub roles: BTreeSet<Role>,
}

impl Actor {
    /// The one that is built in. It may do everything.
    pub fn first() -> Self {
        Self::new(&Users::default(), USER)
    }

    /// Has only what `PUBLIC` has.
    pub fn everybody() -> Self {
        Self {
            name: "public".into(),
            role: Role::EVERYBODY,
            flags: Flags::default(),
            roles: BTreeSet::new(),
        }
    }

    pub fn new(users: &Users, name: &str) -> Self {
        // Whoever was dropped meanwhile has no rights left.
        let role = users.role(name).unwrap_or(Role::NOBODY);
        Self::of(users, role, name.into())
    }

    /// For what somebody else has made, such as a view.
    pub fn owner(users: &Users, access: &Access) -> Self {
        Self::of(users, access.owner, users.name_of(access.owner))
    }

    /// `name` is only for messages.
    pub fn of(users: &Users, role: Role, name: String) -> Self {
        let flags = users.flags(role);
        let roles = match flags.has(Flags::SUPERUSER) {
            true => BTreeSet::new(),
            false => users.roles_of(role, Via::Inherited),
        };
        Self {
            name,
            role,
            flags,
            roles,
        }
    }

    pub fn is_superuser(&self) -> bool {
        self.flags.has(Flags::SUPERUSER)
    }

    pub fn owns(&self, access: &Access) -> bool {
        self.is_superuser() || self.roles.contains(&access.owner)
    }

    /// Fails unless it is the owner. `what` is how messages call something with this name.
    pub fn check_owner(
        &self,
        access: &Access,
        what: &str,
        name: impl fmt::Display,
    ) -> Result<(), SqlError> {
        match self.owns(access) {
            true => Ok(()),
            false => Err(not_owner(what, name)),
        }
    }

    /// Fails unless it has one of these rights. `title` is how messages call something with this name.
    pub fn check(
        &self,
        access: &Access,
        kind: Kind,
        any: Rights,
        title: &str,
        name: impl fmt::Display,
    ) -> Result<(), SqlError> {
        let has = self.is_superuser() || !access.rights_of(kind, &self.roles).common(any).is_none();
        match has {
            true => Ok(()),
            false => Err(denied(title, name)),
        }
    }

    pub fn check_superuser(&self, message: &str) -> Result<(), SqlError> {
        match self.is_superuser() {
            true => Ok(()),
            false => Err(SqlError::new(code::DENIED, message)),
        }
    }
}
