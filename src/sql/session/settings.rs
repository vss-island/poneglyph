//! `SET`, `SET LOCAL` and `RESET`. Like in Postgres, a rollback undoes them.

use super::{Open, Session};
use crate::sql::error::SqlError;
use crate::sql::plan::SetChange;
use crate::sql::settings::{Settings, checked};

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
        let first = self.first_settings.clone();
        let change = |settings: &mut Settings| match set {
            SetChange::One(name, value) => settings.set(name, value.as_deref()),
            SetChange::Back(name) => settings.set(name, first.get_set(name)),
            SetChange::All => {
                *settings = first.clone();
                Ok(())
            }
        };
        self.change_settings(change, is_local)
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
