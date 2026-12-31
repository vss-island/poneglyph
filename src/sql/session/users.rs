//! Running `CREATE USER`, `ALTER USER` and `DROP USER`, and changing who is a member of which group.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{Open, Session, Source};
use crate::sql::actor::Actor;
use crate::sql::catalog::{Catalog, Pending};
use crate::sql::error::{SqlError, code};
use crate::sql::plan::{JoinOption, RoleName, UserChange, UserPlan};
use crate::sql::rights::Role;
use crate::sql::user::{self, Flags, Membership, User, Users, Verifier, Via, no_user, user_exists};
use crate::sql::{Database, USER};

/// Those options that only somebody can give who has them.
const LIMITED: [(Flags, &str); 4] = [
    (Flags::SUPERUSER, "SUPERUSER"),
    (Flags::CREATE_DATABASE, "CREATEDB"),
    (Flags::REPLICATION, "REPLICATION"),
    (Flags::BYPASS_RLS, "BYPASSRLS"),
];

fn denied_to(what: &str, hint: String) -> SqlError {
    SqlError::new(code::DENIED, format!("permission denied to {what}")).hint(hint)
}

/// The users that a statement changes.
struct Draft<'a> {
    users: &'a Users,
    changed: BTreeMap<String, User>,
}

impl<'a> Draft<'a> {
    fn new(users: &'a Users) -> Self {
        Self {
            users,
            changed: BTreeMap::new(),
        }
    }

    fn change(&mut self, name: &str) -> Result<&mut User, SqlError> {
        if !self.changed.contains_key(name) {
            let user = match self.users.get(name) {
                Some(user) => user.clone(),
                // It isn't in the list yet.
                None if name == USER => User::first(None),
                None => return Err(no_user(name)),
            };
            self.changed.insert(name.into(), user);
        }
        Ok(self.changed.get_mut(name).expect("it is there"))
    }

    /// Everybody as they will be.
    fn after(&self) -> Users {
        let mut users = self.users.clone();
        for (name, user) in &self.changed {
            users.insert(name.clone(), user.clone());
        }
        users
    }

    /// The roles through which somebody may add members to a group, or change it, with the one itself first.
    fn admins(&self, actor: &Actor, group: Role, via: Via) -> Vec<Role> {
        let users = self.after();
        let is_admin = |role: &Role| {
            let groups = users.by_role(*role).map(|user| &user.groups[..]);
            let mut groups = groups.unwrap_or_default().iter();
            groups.any(|g| g.of == group && g.is_admin)
        };
        let all = users.roles_of(actor.role, via);
        let mut all: Vec<_> = all.into_iter().filter(is_admin).collect();
        all.sort_by_key(|role| *role != actor.role);
        all
    }

    /// Whether `by` may add others only because `member` may. Then neither could lose that any more, because each would still
    /// have it from the other one.
    fn is_circle(&self, group: Role, member: Role, by: Role) -> Result<bool, SqlError> {
        if by == Role::FIRST {
            return Ok(false);
        }
        let users = self.after();
        let mut rest = Draft::new(&users);
        let name = users.name_of(member);
        let groups = users.get(&name).map(|user| user.groups.clone());
        for known in groups.unwrap_or_default() {
            if known.of == group && known.is_admin {
                rest.leave(group, &name, Some(JoinOption::Admin), known.by, true)?;
            }
        }
        let rest = rest.after();
        let mut left = rest.by_role(by).into_iter().flat_map(|user| &user.groups);
        Ok(!left.any(|g| g.of == group && g.is_admin))
    }

    /// Adds a member, or changes what its membership allows.
    fn join(
        &mut self,
        (group, group_name): (Role, &str),
        member: &str,
        options: &[(JoinOption, bool)],
        by: Role,
    ) -> Result<(), SqlError> {
        let users = self.after();
        let role = users.role(member).ok_or_else(|| no_user(member))?;
        if users.roles_of(group, Via::Any).contains(&role) {
            let message = format!("role \"{group_name}\" is a member of role \"{member}\"");
            return Err(SqlError::new(code::BAD_GRANT, message));
        }
        if options.contains(&(JoinOption::Admin, true)) && self.is_circle(group, role, by)? {
            let message = "ADMIN option cannot be granted back to your own grantor";
            return Err(SqlError::new(code::BAD_GRANT, message));
        }
        let inherits = users.flags(role).has(Flags::INHERIT);
        let user = self.change(member)?;
        let mut known = user.groups.iter_mut();
        let known = match known.find(|g| (g.of, g.by) == (group, by)) {
            Some(known) => known,
            None => {
                user.groups.push(Membership {
                    of: group,
                    by,
                    is_admin: false,
                    inherits,
                    can_set: true,
                });
                user.groups.last_mut().expect("it was just added")
            }
        };
        for (option, on) in options {
            match option {
                JoinOption::Admin => known.is_admin = *on,
                JoinOption::Inherit => known.inherits = *on,
                JoinOption::Set => known.can_set = *on,
            }
        }
        Ok(())
    }

    /// Ends a membership, or takes away one of the things that it allows. Those that the member has added go too with
    /// `cascade`.
    fn leave(
        &mut self,
        group: Role,
        member: &str,
        option: Option<JoinOption>,
        by: Role,
        cascade: bool,
    ) -> Result<(), SqlError> {
        let user = self.change(member)?;
        let Some(place) = user.groups.iter().position(|g| (g.of, g.by) == (group, by)) else {
            return Ok(());
        };
        let was_admin = user.groups[place].is_admin;
        match option {
            Some(JoinOption::Admin) => user.groups[place].is_admin = false,
            Some(JoinOption::Inherit) => user.groups[place].inherits = false,
            Some(JoinOption::Set) => user.groups[place].can_set = false,
            None => {
                user.groups.remove(place);
            }
        }
        if !was_admin || user.groups.iter().any(|g| g.of == group && g.is_admin) {
            return Ok(());
        }
        let users = self.after();
        let role = users.role(member).ok_or_else(|| no_user(member))?;
        for (_, name) in users.roles() {
            let groups = users.get(name).map(|user| &user.groups[..]);
            let mut groups = groups.unwrap_or_default().iter();
            if groups.any(|g| (g.of, g.by) == (group, role)) {
                if !cascade {
                    let message = "dependent privileges exist";
                    return Err(SqlError::new(code::NEEDED, message)
                        .hint("Use CASCADE to revoke them too."));
                }
                self.leave(group, name, None, role, true)?;
            }
        }
        Ok(())
    }
}

impl Session {
    pub(super) async fn change_users(&mut self, plan: &UserPlan) -> Result<(), SqlError> {
        // Making this takes a few milliseconds of work, so it is made once.
        let password = match plan {
            UserPlan::Create { password, .. } => password.as_ref(),
            UserPlan::Alter {
                change:
                    UserChange::Options {
                        password: Some(password),
                        ..
                    },
                ..
            } => password.as_ref(),
            _ => None,
        };
        let password = password.map(|p| Verifier::new(&p.0)).transpose()?;
        self.change_tables(plan.tag(), |open, db| match plan {
            UserPlan::Create {
                name,
                flags,
                groups,
                members,
                password: _,
            } => {
                let user = User {
                    flags: *flags,
                    ..User::first(password.clone())
                };
                open.create_user(db, name, user, groups, members)?;
                Ok(true)
            }
            UserPlan::Alter { name, change } => {
                let name = open.name_of_role(name);
                open.alter_user(db, &name, change, password.as_ref())
            }
            UserPlan::Drop { names, if_exists } => {
                let names: Vec<_> = names.iter().map(|name| open.name_of_role(name)).collect();
                open.drop_users(db, &names, *if_exists)
            }
            UserPlan::Join {
                groups,
                members,
                options,
                by,
            } => open.change_members(
                db,
                groups,
                members,
                by.as_ref(),
                true,
                |draft, group, m, by| draft.join(group, m, options, by),
            ),
            UserPlan::Leave {
                groups,
                members,
                option,
                by,
                cascade,
            } => open.change_members(
                db,
                groups,
                members,
                by.as_ref(),
                false,
                |draft, group, m, by| draft.leave(group.0, m, *option, by, *cascade),
            ),
        })
        .await
    }
}

impl Open {
    /// Whom the statement runs for.
    pub(super) fn actor(&self) -> Arc<Actor> {
        let numbers = self.own.numbers.as_ref();
        numbers.map_or_else(|| Actor::first().into(), |numbers| numbers.actor())
    }

    pub(super) fn name_of_role(&self, name: &RoleName) -> String {
        match name {
            RoleName::Named(name) => name.clone(),
            RoleName::Current => self.actor().name.clone(),
            RoleName::Session => match &self.own.numbers {
                Some(numbers) => numbers.session_user().to_string(),
                None => USER.into(),
            },
        }
    }

    fn create_user(
        &mut self,
        db: &Database,
        name: &str,
        user: User,
        groups: &[String],
        members: &[(RoleName, bool)],
    ) -> Result<(), SqlError> {
        let actor = self.actor();
        let catalog = self.own.catalog(db);
        if !actor.is_superuser() {
            if !actor.flags.has(Flags::CREATE_ROLE) {
                let hint = "Only roles with the CREATEROLE attribute may create roles.";
                return Err(denied_to("create role", hint.into()));
            }
            check_limited(&actor, user.flags, "create role")?;
        }
        if catalog.users.has(name) {
            return Err(user_exists(name));
        }
        self.make_user(db, name, &user)?;
        let catalog = self.own.catalog(db);
        let mut draft = Draft::new(&catalog.users);
        let role = |name: &str| catalog.users.role(name).ok_or_else(|| no_user(name));
        let own = role(name)?;
        for group in groups {
            let by = self.grantor(&catalog, &draft, &actor, group, None, true)?;
            draft.join((role(group)?, group), name, &[], by)?;
        }
        if !actor.is_superuser() {
            // Whoever makes a role can add members to it.
            let options = [
                (JoinOption::Admin, true),
                (JoinOption::Inherit, false),
                (JoinOption::Set, false),
            ];
            draft.join((own, name), &actor.name, &options, Role::FIRST)?;
        }
        let by = match actor.is_superuser() {
            true => Role::FIRST,
            false => actor.role,
        };
        for (member, is_admin) in members {
            let member = self.name_of_role(member);
            let options = [(JoinOption::Admin, *is_admin)];
            draft.join((own, name), &member, &options, by)?;
        }
        self.keep_users(db, &catalog, draft.changed)?;
        Ok(())
    }

    fn make_user(&mut self, db: &Database, name: &str, user: &User) -> Result<(), SqlError> {
        self.writes.must_be_new.insert(self.writes.len());
        let source = Source::User(name.into());
        self.make(db, source, user.encode(), Vec::new())
    }

    /// Writes how some users are now. Returns `false` if nothing changes.
    ///
    /// `before` must be the catalog that it was worked out with, as for [`Self::change_tables`].
    fn keep_users(
        &mut self,
        db: &Database,
        before: &Arc<Catalog>,
        mut changed: BTreeMap<String, User>,
    ) -> Result<bool, SqlError> {
        changed.retain(|name, user| before.users.get(name) != Some(&*user));
        if changed.is_empty() {
            return Ok(false);
        }
        // What follows must not see what somebody else has changed since.
        self.own.change_tables(self.own.pending(), before.clone());
        let mut pending = Pending::default();
        for (name, user) in &changed {
            match before.users.get(name) {
                Some(old) => {
                    let new = (user::entry_name(name), user.encode());
                    pending.redefined.insert(old.number, new);
                }
                None => self.make_user(db, name, user)?,
            }
        }
        let catalog = self.own.catalog(db);
        self.change_tables(db, &catalog, pending)?;
        Ok(true)
    }

    /// Fails unless the one who runs the statement may change this user.
    fn check_may_change(&self, catalog: &Catalog, name: &str, verb: &str) -> Result<(), SqlError> {
        let actor = self.actor();
        if actor.is_superuser() {
            return Ok(());
        }
        let role = catalog.users.role(name).ok_or_else(|| no_user(name))?;
        let what = format!("{verb} role");
        if catalog.users.is_superuser(role) {
            let hint = format!(
                "Only roles with the SUPERUSER attribute may {verb} roles with the SUPERUSER attribute."
            );
            return Err(denied_to(&what, hint));
        }
        let draft = Draft::new(&catalog.users);
        if !actor.flags.has(Flags::CREATE_ROLE) || draft.admins(&actor, role, Via::Any).is_empty() {
            let hint = format!(
                "Only roles with the CREATEROLE attribute and the ADMIN option on role \"{name}\" may {verb} \
                 this role."
            );
            return Err(denied_to(&what, hint));
        }
        Ok(())
    }

    /// Returns `false` if nothing changes.
    fn alter_user(
        &mut self,
        db: &Database,
        name: &str,
        change: &UserChange,
        password: Option<&Verifier>,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let users = &catalog.users;
        if !users.has(name) {
            return Err(no_user(name));
        }
        let actor = self.actor();
        match change {
            UserChange::Options {
                password: new,
                flags,
            } => {
                let is_own = flags.is_empty() && name == actor.name;
                if !is_own {
                    self.check_may_change(&catalog, name, "alter")?;
                }
                let mut draft = Draft::new(users);
                let user = draft.change(name)?;
                for (flag, on) in flags {
                    if !actor.is_superuser() {
                        check_limited(&actor, *flag, "alter role")?;
                    }
                    if name == USER && !on && *flag == Flags::SUPERUSER {
                        let message = "permission denied to alter role";
                        return Err(SqlError::new(code::DENIED, message)
                            .hint(format!("{USER} is built in, and stays a superuser.")));
                    }
                    if name == USER && !on && *flag == Flags::LOGIN {
                        let what = format!("{USER} without LOGIN");
                        return Err(SqlError::unsupported(what)
                            .hint("PASSWORD NULL keeps a user from connecting."));
                    }
                    user.flags.set(*flag, *on);
                }
                if new.is_some() {
                    user.password = password.cloned();
                }
                let changed = std::mem::take(&mut draft.changed);
                let mut after = users.clone();
                for (name, user) in &changed {
                    after.insert(name.clone(), user.clone());
                }
                after.check_left(users)?;
                if users.get(name).is_none() && changed[name] == User::first(None) {
                    return Ok(false);
                }
                self.keep_users(db, &catalog, changed)
            }
            UserChange::Name(new) => {
                self.check_may_change(&catalog, name, "rename")?;
                if name == USER {
                    let message = format!("cannot rename role {USER} because it is built in");
                    return Err(SqlError::new(code::NEEDED, message));
                }
                let sessions = [RoleName::Current, RoleName::Session];
                if sessions.iter().any(|role| self.name_of_role(role) == name) {
                    return Err(SqlError::unsupported("renaming the current user"));
                }
                if users.has(new) {
                    return Err(user_exists(new));
                }
                let user = users.get(name).ok_or_else(|| no_user(name))?;
                let pending = Pending {
                    redefined: [(user.number, (user::entry_name(new), user.encode()))].into(),
                    ..Pending::default()
                };
                self.change_tables(db, &catalog, pending)
            }
        }
    }

    /// Returns `false` if there is nothing to drop.
    fn drop_users(
        &mut self,
        db: &Database,
        names: &[String],
        if_exists: bool,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let users = &catalog.users;
        let mut gone = Vec::new();
        let mut pending = Pending::default();
        for name in names {
            if name == USER {
                let message = format!("cannot drop role {USER} because it is built in");
                return Err(SqlError::new(code::NEEDED, message)
                    .hint("PASSWORD NULL keeps a user from connecting."));
            }
            let sessions = [
                (RoleName::Current, "current"),
                (RoleName::Session, "session"),
            ];
            for (role, title) in sessions {
                if self.name_of_role(&role) == *name {
                    let message = format!("{title} user cannot be dropped");
                    return Err(SqlError::new(code::IN_USE, message));
                }
            }
            match users.get(name) {
                Some(user) => {
                    self.check_may_change(&catalog, name, "drop")?;
                    gone.push(Role::of(user.number));
                    pending.dropped.insert(user.number);
                }
                None if if_exists => {}
                None => return Err(no_user(name)),
            }
        }
        let mut after = users.clone();
        names.iter().for_each(|name| after.remove(name));
        after.check_left(users)?;
        for role in &gone {
            let name = users.name_of(*role);
            let mut uses = catalog.uses_of(*role);
            for (_, other) in after.roles() {
                let groups = after.get(other).map(|user| &user.groups[..]);
                let mut groups = groups.unwrap_or_default().iter();
                if let Some(group) = groups.find(|g| g.by == *role && !gone.contains(&g.of)) {
                    let of = users.name_of(group.of);
                    uses.push(format!(
                        "privileges for membership of role {other} in role {of}"
                    ));
                }
            }
            if !uses.is_empty() {
                let message =
                    format!("role \"{name}\" cannot be dropped because some objects depend on it");
                return Err(SqlError::new(code::NEEDED, message).hint(uses.join("\n")));
            }
        }
        // Nobody is a member of them any more.
        for (_, name) in after.roles() {
            let Some(user) = after.get(name) else {
                continue;
            };
            if user.groups.iter().any(|g| gone.contains(&g.of)) {
                let mut user = user.clone();
                user.groups.retain(|g| !gone.contains(&g.of));
                let new = (user::entry_name(name), user.encode());
                pending.redefined.insert(user.number, new);
            }
        }
        self.change_tables(db, &catalog, pending)
    }

    /// The role that adds or removes members of a group for the one who runs the statement.
    fn grantor(
        &self,
        catalog: &Catalog,
        draft: &Draft,
        actor: &Actor,
        group: &str,
        by: Option<&RoleName>,
        is_grant: bool,
    ) -> Result<Role, SqlError> {
        let users = &catalog.users;
        let role = users.role(group).ok_or_else(|| no_user(group))?;
        if role == Role::OWNER_OF_DATABASE {
            let message = format!("role \"{group}\" cannot have explicit members");
            return Err(SqlError::new(code::BAD_GRANT, message));
        }
        let admins = draft.admins(actor, role, Via::Inherited);
        if !actor.is_superuser() {
            let verb = if is_grant { "grant" } else { "revoke" };
            let what = format!("{verb} role \"{group}\"");
            if users.is_superuser(role) {
                let hint = format!(
                    "Only roles with the SUPERUSER attribute may {verb} roles with the SUPERUSER attribute."
                );
                return Err(denied_to(&what, hint));
            }
            if admins.is_empty() {
                let hint = format!(
                    "Only roles with the ADMIN option on role \"{group}\" may {verb} this role."
                );
                return Err(denied_to(&what, hint));
            }
        }
        let Some(by) = by else {
            return Ok(match actor.is_superuser() {
                true => Role::FIRST,
                false => admins[0],
            });
        };
        let by = self.name_of_role(by);
        let chosen = users.role(&by).ok_or_else(|| no_user(&by))?;
        let may = actor.is_superuser() || actor.roles.contains(&chosen);
        let other = Actor::new(users, &by);
        let is_admin =
            chosen == Role::FIRST || draft.admins(&other, role, Via::Inherited).contains(&chosen);
        if !may || !is_admin {
            let what = format!("grant privileges as role \"{by}\"");
            let hint = format!("The grantor must have the ADMIN option on role \"{group}\".");
            return Err(denied_to(&what, hint));
        }
        Ok(chosen)
    }

    fn change_members(
        &mut self,
        db: &Database,
        groups: &[String],
        members: &[RoleName],
        by: Option<&RoleName>,
        is_grant: bool,
        change: impl Fn(&mut Draft, (Role, &str), &str, Role) -> Result<(), SqlError>,
    ) -> Result<bool, SqlError> {
        let actor = self.actor();
        let catalog = self.own.catalog(db);
        let mut draft = Draft::new(&catalog.users);
        for group in groups {
            let by = self.grantor(&catalog, &draft, &actor, group, by, is_grant)?;
            let role = catalog.users.role(group).ok_or_else(|| no_user(group))?;
            for member in members {
                let member = self.name_of_role(member);
                if !catalog.users.has(&member) {
                    return Err(no_user(&member));
                }
                change(&mut draft, (role, group), &member, by)?;
            }
        }
        // The built-in one gets an entry only if there is something to say about it.
        let mut changed = draft.changed;
        if catalog.users.get(USER).is_none() && changed.get(USER) == Some(&User::first(None)) {
            changed.remove(USER);
        }
        self.keep_users(db, &catalog, changed)
    }
}

/// Fails if these are options that the actor doesn't have.
fn check_limited(actor: &Actor, flags: Flags, what: &str) -> Result<(), SqlError> {
    for (flag, title) in LIMITED {
        if flags.has(flag) && !actor.flags.has(flag) {
            let hint = format!("Only roles with the {title} attribute may give it to others.");
            return Err(denied_to(what, hint));
        }
    }
    Ok(())
}
