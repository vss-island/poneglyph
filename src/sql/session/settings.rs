//! `SET`, `SET LOCAL` and `RESET`. Like in Postgres, a rollback undoes them.

use std::time::Instant;

use tokio::task::block_in_place;

use super::{Open, Outcome, Session, can_try_again};
use crate::numbers::Time;
use crate::old_rows::Pin;
use crate::sql::actor::Actor;
use crate::sql::catalog::Catalog;
use crate::sql::error::{SqlError, code};
use crate::sql::plan::{FIRST_ISOLATION, ISOLATION, Modes, Plan, SetChange};
use crate::sql::read_error;
use crate::sql::rights::Role;
use crate::sql::settings::{ROLE, SESSION_USER, Settings, checked, late_isolation};
use crate::sql::user::Via;
use crate::sql::value::Value;

/// The settings of a transaction that has changed some.
#[derive(Clone, Debug)]
pub(super) struct SetHere {
    now: Settings,
    /// After the commit. `SET LOCAL` doesn't change these.
    pub afterwards: Settings,
}

impl Session {
    pub fn settings(&self) -> &Settings {
        let here = self.transaction.as_ref().and_then(|t| t.settings.as_ref());
        here.map_or(&self.settings, |here| &here.now)
    }

    /// Those after the transaction, if it is successful.
    pub(super) fn settings_afterwards(&self) -> &Settings {
        let here = self.transaction.as_ref().and_then(|t| t.settings.as_ref());
        here.map_or(&self.settings, |here| &here.afterwards)
    }

    /// The next transaction of a script whose first one has failed, with what the script has set before.
    pub(super) fn open_with(&self, settings: Option<SetHere>) -> Open {
        Open {
            settings,
            ..Open::new(true, &self.numbers)
        }
    }

    /// Runs a change of the settings, and makes it last as long as it should.
    fn change_settings(
        &mut self,
        change: impl Fn(&mut Settings) -> Result<(), SqlError>,
        is_local: bool,
    ) -> Result<(), SqlError> {
        let before = &mut self.settings;
        let Some(open) = &mut self.transaction else {
            // Without BEGIN, the transaction ends with the statement.
            return if is_local { Ok(()) } else { change(before) };
        };
        let here = open.settings.get_or_insert_with(|| SetHere {
            now: before.clone(),
            afterwards: before.clone(),
        });
        change(&mut here.now)?;
        match is_local {
            true => Ok(()),
            false => change(&mut here.afterwards),
        }
    }

    pub(super) fn set(&mut self, set: &SetChange, is_local: bool) -> Result<(), SqlError> {
        if matches!(set, SetChange::Back(name) if name == ISOLATION) {
            let message = format!("parameter \"{ISOLATION}\" cannot be reset");
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        let is_isolation = matches!(set, SetChange::One(name, _) if name == ISOLATION);
        if let SetChange::One(_, value) = set
            && is_isolation
            && let Some(open) = &self.transaction
            && self.settings().get(ISOLATION) != value.as_deref()
        {
            if open.has_begun {
                return Err(late_isolation());
            }
            if open.has_savepoints() {
                let message =
                    "SET TRANSACTION ISOLATION LEVEL must not be called in a subtransaction";
                return Err(SqlError::new(code::ACTIVE_TRANSACTION, message));
            }
        }
        // The first level of all transactions says nothing about one that is there already.
        let is_about_others = match set {
            SetChange::One(name, _) | SetChange::Back(name) => name == FIRST_ISOLATION,
            SetChange::All => true,
        };
        if is_about_others && self.transaction.is_some() {
            let level = self.settings().get(ISOLATION).map(str::to_string);
            self.change_settings(|now| now.set(ISOLATION, level.as_deref()), true)?;
        }
        // It is only that of this transaction, whatever the statement is called.
        let is_local = is_local || is_isolation;
        let first = self.first_settings.clone();
        let change = |settings: &mut Settings| match set {
            SetChange::One(name, value) => settings.set(name, value.as_deref()),
            SetChange::Back(name) => settings.set(name, first.get_set(name)),
            SetChange::All => {
                // Nor do these go back.
                let kept = [ISOLATION, ROLE, SESSION_USER].map(|name| {
                    let value = settings.get_set(name).map(str::to_string);
                    (name, value)
                });
                *settings = first.clone();
                let mut kept = kept.iter();
                kept.try_for_each(|(name, value)| settings.set(name, value.as_deref()))
            }
        };
        self.change_settings(change, is_local)
    }

    /// Works out whom the statements run for now.
    pub(super) fn find_actor(&mut self, catalog: &Catalog) {
        let users = &catalog.users;
        if self.acting.as_ref().is_none_or(|a| a.0 != catalog.edition) {
            self.numbers.renew_user(users);
        }
        let settings = self.settings();
        let chosen = settings.get_set(ROLE).or(settings.get_set(SESSION_USER));
        let user = self.numbers.user();
        let name = chosen.unwrap_or(&user);
        let known = self.acting.as_ref().filter(|(_, known, _)| known == name);
        if let Some((edition, _, role)) = known
            // The built-in one can do everything, whatever else changes.
            && (*edition == catalog.edition || *role == Role::FIRST)
        {
            return;
        }
        // A role stays the same one if it gets another name, and somebody else can have its old name then.
        let role = match (known, chosen) {
            (Some((.., role)), _) => *role,
            (None, Some(name)) => users.role(name).unwrap_or(Role::NOBODY),
            (None, None) => self.numbers.user_role(users),
        };
        let actor = Actor::of(users, role, users.known_name(role).unwrap_or(name).into());
        // Another one could be made any time.
        let is_there = role != Role::NOBODY;
        self.acting = is_there.then(|| (catalog.edition, name.into(), role));
        self.numbers.set_actor(actor.into());
    }

    /// Runs `SET ROLE`, or `SET SESSION AUTHORIZATION` if `is_session`.
    pub(super) fn set_role(
        &mut self,
        is_session: bool,
        name: Option<&str>,
        is_local: bool,
    ) -> Result<(), SqlError> {
        if let Some(name) = name {
            let catalog = self.catalog();
            let users = &catalog.users;
            let role = users.role(name).ok_or_else(|| {
                let message = format!("role \"{name}\" does not exist");
                SqlError::new(code::INVALID_PARAMETER, message)
            })?;
            let own = match self.settings().get_set(SESSION_USER) {
                Some(user) if !is_session => users.role(user).unwrap_or(Role::NOBODY),
                _ => self.numbers.user_role(users),
            };
            let may = own == role
                || users.is_superuser(own)
                || !is_session && users.roles_of(own, Via::Set).contains(&role);
            if !may {
                let what = if is_session {
                    "session authorization"
                } else {
                    "role"
                };
                let message = format!("permission denied to set {what} \"{name}\"");
                return Err(SqlError::new(code::DENIED, message));
            }
        }
        self.acting = None;
        let change = |settings: &mut Settings| {
            if is_session {
                settings.set(ROLE, None)?;
            }
            let of = if is_session { SESSION_USER } else { ROLE };
            settings.set(of, name)
        };
        self.change_settings(change, is_local)
    }

    pub(super) fn set_isolation(&mut self, modes: &Modes) -> Result<(), SqlError> {
        match &modes.isolation {
            Some(level) => self.set(&SetChange::One(ISOLATION.into(), Some(level.clone())), true),
            None => Ok(()),
        }
    }

    /// Runs a statement without `BEGIN` that changes rows, with `REPEATABLE READ`. So what it reads is all of one time, and
    /// nobody else has changed a row of its own since then. If somebody has, it runs again.
    pub(super) async fn change_as_of_one_time(
        &mut self,
        plan: &Plan,
        params: &[Value],
    ) -> Result<Outcome, SqlError> {
        let started = Instant::now();
        let settings = self.numbers.shown_settings();
        let last_numbers = self.numbers.last();
        loop {
            // Without what an earlier try has set with `set_config`, and without its numbers.
            self.numbers.show_again(settings.clone());
            self.numbers.set_last(last_numbers.clone());
            self.transaction = Some(Open::new(true, &self.numbers));
            let result = match self.begin_to_read(plan) {
                Ok(()) => Box::pin(self.run_plan(plan, params)).await,
                Err(e) => Err(e),
            };
            let result = match result {
                Ok(outcome) => self.commit().await.map(|_| outcome),
                Err(e) => Err(e),
            };
            match result {
                Err(e) if can_try_again(&e, started) => {}
                result => {
                    self.transaction = None;
                    return result;
                }
            }
        }
    }

    /// With `REPEATABLE READ`, the first statement decides what the whole transaction sees.
    pub(super) fn begin_to_read(&mut self, plan: &Plan) -> Result<(), SqlError> {
        let is_repeatable = self.settings().is_repeatable();
        let Some(open) = &mut self.transaction else {
            return Ok(());
        };
        if open.has_begun || !plan.uses_rows() {
            return Ok(());
        }
        if is_repeatable {
            let db = &self.db;
            let now = block_in_place(|| db.ledger.lasting_snapshot(db.has_other_nodes));
            let now = now.map_err(read_error)?;
            open.own.as_of = Some(Pin::new(now).into());
        }
        open.has_begun = true;
        Ok(())
    }

    /// Lets the transaction see what another one sees, which has this time.
    pub(super) fn read_as_of(&mut self, time: Time) -> Result<(), SqlError> {
        let is_repeatable = self.settings().is_repeatable();
        let not_now = |message| Err(SqlError::new(code::ACTIVE_TRANSACTION, message));
        let Some(open) = &mut self.transaction else {
            return Err(SqlError::new(
                "25P01",
                "SET TRANSACTION SNAPSHOT can only be used in transaction blocks",
            ));
        };
        if open.has_begun {
            return not_now("SET TRANSACTION SNAPSHOT must be called before any query");
        }
        if !is_repeatable {
            let message =
                "a snapshot-importing transaction must have isolation level REPEATABLE READ";
            return Err(SqlError::unsupported(message));
        }
        let now = block_in_place(|| self.db.ledger.snapshot()).map_err(read_error)?;
        if time > now {
            let message = "invalid snapshot identifier: it is from the future";
            return Err(SqlError::new(code::INVALID_PARAMETER, message));
        }
        open.own.as_of = Some(Pin::new(time).into());
        open.has_begun = true;
        Ok(())
    }

    /// Keeps what a statement has set with `set_config`. This can't fail, because the statement may have committed.
    pub(super) fn keep_changed_settings(&mut self) {
        for (name, value, is_local) in self.numbers.take_changed_settings() {
            let change = |settings: &mut Settings| {
                settings.keep(&name, value.as_deref());
                Ok(())
            };
            let _ = self.change_settings(change, is_local);
        }
    }

    /// Sets something that the client has said when it connected.
    pub fn set_first(&mut self, name: &str, value: &str) -> Result<(), SqlError> {
        self.settings
            .set(name, checked(name, Some(value))?.as_deref())
    }

    /// `RESET` goes back to what the settings are now.
    pub fn keep_first_settings(&mut self) {
        self.first_settings = self.settings.clone();
        self.numbers.set_first_settings(self.settings.clone());
    }
}
