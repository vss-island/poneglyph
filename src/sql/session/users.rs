//! Running `CREATE USER`, `ALTER USER` and `DROP USER`.

use super::{Open, Session, Source};
use crate::sql::catalog::Pending;
use crate::sql::error::{SqlError, code};
use crate::sql::plan::{UserChange, UserPlan};
use crate::sql::user::{self, Verifier, no_user, user_exists};
use crate::sql::{Database, USER};

impl Session {
    pub(super) async fn change_users(&mut self, plan: &UserPlan) -> Result<(), SqlError> {
        // Making this takes a few milliseconds of work, so it is made once.
        let password = match plan {
            UserPlan::Create { password, .. } => password.as_ref(),
            UserPlan::Alter {
                change: UserChange::Password(password),
                ..
            } => password.as_ref(),
            _ => None,
        };
        let password = password.map(|p| Verifier::new(&p.0)).transpose()?;
        let current = self.numbers.user();
        self.change_tables(plan.tag(), |open, db| match plan {
            UserPlan::Create { name, .. } => {
                if open.own.catalog(db).users.has(name) {
                    return Err(user_exists(name));
                }
                open.make_user(db, name, password.as_ref())?;
                Ok(true)
            }
            UserPlan::Alter { name, change } => {
                open.alter_user(db, name, change, password.as_ref(), &current)
            }
            UserPlan::Drop { names, if_exists } => open.drop_users(db, names, *if_exists, &current),
        })
        .await
    }
}

impl Open {
    fn make_user(
        &mut self,
        db: &Database,
        name: &str,
        password: Option<&Verifier>,
    ) -> Result<(), SqlError> {
        self.writes.must_be_new.insert(self.writes.len());
        let source = Source::User(name.into());
        self.make(db, source, user::encode(password), Vec::new())
    }

    /// Returns `false` if nothing changes.
    fn alter_user(
        &mut self,
        db: &Database,
        name: &str,
        change: &UserChange,
        password: Option<&Verifier>,
        current: &str,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let users = &catalog.users;
        if !users.has(name) {
            return Err(no_user(name));
        }
        let user = users.get(name);
        let new = match change {
            UserChange::Nothing => return Ok(false),
            UserChange::Password(_) => {
                if password.is_none() {
                    users.check_left(&[name])?;
                }
                if user.is_none() {
                    // The built-in one isn't in the list yet.
                    if password.is_some() {
                        self.make_user(db, name, password)?;
                    }
                    return Ok(password.is_some());
                }
                (user::entry_name(name), user::encode(password))
            }
            UserChange::Name(new) => {
                if name == USER {
                    let message = format!("cannot rename role {USER} because it is built in");
                    return Err(SqlError::new(code::NEEDED, message));
                }
                if name == current {
                    return Err(SqlError::unsupported("renaming the current user"));
                }
                if users.has(new) {
                    return Err(user_exists(new));
                }
                let password = user.and_then(|user| user.password.as_ref());
                (user::entry_name(new), user::encode(password))
            }
        };
        let number = user.expect("only the built-in one can be missing").number;
        let pending = Pending {
            redefined: [(number, new)].into(),
            ..Pending::default()
        };
        self.change_tables(db, &catalog, pending)
    }

    /// Returns `false` if there is nothing to drop.
    fn drop_users(
        &mut self,
        db: &Database,
        names: &[String],
        if_exists: bool,
        current: &str,
    ) -> Result<bool, SqlError> {
        let catalog = self.own.catalog(db);
        let mut pending = Pending::default();
        for name in names {
            if name == USER {
                let message = format!("cannot drop role {USER} because it is built in");
                return Err(SqlError::new(code::NEEDED, message)
                    .hint("PASSWORD NULL keeps a user from connecting."));
            }
            if name == current {
                let message = "current user cannot be dropped";
                return Err(SqlError::new(code::IN_USE, message));
            }
            match catalog.users.get(name) {
                Some(user) => {
                    pending.dropped.insert(user.number);
                }
                None if if_exists => {}
                None => return Err(no_user(name)),
            }
        }
        let gone: Vec<_> = names.iter().map(String::as_str).collect();
        catalog.users.check_left(&gone)?;
        self.change_tables(db, &catalog, pending)
    }
}
