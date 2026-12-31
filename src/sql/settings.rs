//! The settings of a connection, as `SET` and `SHOW` know them.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use super::error::{SqlError, code};
use super::rights::Role;

/// Settings with the value that they have at first. For most, this is the only one.
const SETTINGS: [(&str, &str); 35] = [
    ("client_encoding", "UTF8"),
    ("server_encoding", "UTF8"),
    ("datestyle", "ISO, MDY"),
    ("intervalstyle", "postgres"),
    ("timezone", "UTC"),
    ("standard_conforming_strings", "on"),
    ("integer_datetimes", "on"),
    ("transaction_isolation", "read committed"),
    ("default_transaction_isolation", "read committed"),
    ("default_table_access_method", "heap"),
    ("max_identifier_length", "63"),
    // These are obeyed. Nothing waits for a lock, so that one never ends.
    ("statement_timeout", "0"),
    ("lock_timeout", "0"),
    ("idle_in_transaction_session_timeout", "0"),
    ("idle_session_timeout", "0"),
    ("transaction_timeout", "0"),
    (FIRST_READ_ONLY, "off"),
    ("default_transaction_deferrable", "off"),
    // See `Session::is_read_only`.
    (IS_READ_ONLY, "off"),
    ("transaction_deferrable", "off"),
    ("synchronous_commit", "on"),
    ("bytea_output", "hex"),
    ("default_tablespace", ""),
    ("default_with_oids", "off"),
    // These are about what there isn't here, see `check_setting`.
    ("check_function_bodies", "on"),
    ("row_security", "on"),
    ("synchronize_seqscans", "on"),
    ("xmloption", "content"),
    ("client_min_messages", "notice"),
    // psql asks before it makes a text of a new password.
    ("password_encryption", "scram-sha-256"),
    ("server_version_num", "160000"),
    // These are about who the client is, see `is_role`.
    (ROLE, "none"),
    (SESSION_USER, ""),
    (IS_SUPERUSER, "on"),
    ("server_version", crate::sql::SERVER_VERSION),
];

/// Whom the statements run for, if that isn't the one who has connected.
pub(crate) const ROLE: &str = "role";
/// Who has connected, or what `SET SESSION AUTHORIZATION` says.
pub(crate) const SESSION_USER: &str = "session_authorization";
pub(crate) const IS_SUPERUSER: &str = "is_superuser";
pub(crate) const IS_READ_ONLY: &str = "transaction_read_only";

/// Whether transactions can only read if they don't say it themselves.
pub(crate) const FIRST_READ_ONLY: &str = "default_transaction_read_only";

/// Whether only `SET ROLE` and `SET SESSION AUTHORIZATION` can change it, which look whether that is allowed.
pub(crate) fn is_role(name: &str) -> bool {
    [ROLE, SESSION_USER, IS_SUPERUSER].contains(&name)
}

/// Whether a `COPY` commits what it has read from time to time, if it isn't in a transaction.
pub(crate) const COPY_IN_PARTS: &str = "poneglyph.copy_in_parts";

/// Those that can have many values.
const OPEN_SETTINGS: [(&str, &str); 4] = [
    ("search_path", "\"$user\", public"),
    ("application_name", ""),
    ("extra_float_digits", "1"),
    (COPY_IN_PARTS, "off"),
];

pub(crate) fn setting(name: &str) -> Option<&'static str> {
    match name {
        _ if let Some((_, value)) = OPEN_SETTINGS.iter().find(|(n, _)| *n == name) => Some(value),
        _ => SETTINGS.iter().find(|(n, _)| *n == name).map(|(_, v)| *v),
    }
}

/// All of them by their names, with the value that they have at first.
pub(crate) fn all() -> impl Iterator<Item = (&'static str, &'static str)> {
    let mut all = [&SETTINGS[..], &OPEN_SETTINGS[..]].concat();
    all.sort_unstable();
    all.into_iter()
}

/// Whether no connection can change this one.
pub(crate) fn is_fixed(name: &str) -> bool {
    let is_kept = |name| matches!(checked(name, Some("1")), Ok(Some(_)));
    let has_words = [
        "search_path",
        "xmloption",
        "client_min_messages",
        "transaction_isolation",
        "default_transaction_isolation",
        IS_READ_ONLY,
    ];
    setting(name).is_some() && !is_role(name) && !has_words.contains(&name) && !is_kept(name)
}

pub(crate) fn late_isolation() -> SqlError {
    let message = "SET TRANSACTION ISOLATION LEVEL must be called before any query";
    SqlError::new(code::ACTIVE_TRANSACTION, message)
}

pub(crate) fn no_setting(name: &str) -> SqlError {
    let message = format!("unrecognized configuration parameter \"{name}\"");
    SqlError::new(code::NO_SETTING, message)
}

/// What a connection has set. Clones share it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Settings {
    set: Option<Arc<BTreeMap<String, String>>>,
    /// The roles that [`ROLE`] and [`SESSION_USER`] name. Somebody else can get such a name later.
    role: Option<Role>,
    session_role: Option<Role>,
}

/// The most bytes of all names and values, because a client can make up names such as `shop.user`.
const MAX_SIZE: usize = 64 << 10;

impl Settings {
    /// The value of a setting, or `None` if there is no such setting.
    pub fn get(&self, name: &str) -> Option<&str> {
        let set = self.get_set(name).or_else(|| match name {
            "transaction_isolation" => self.get_set("default_transaction_isolation"),
            _ => None,
        });
        set.or_else(|| setting(name))
    }

    /// Whether a transaction that begins to read now sees everything as of one time.
    pub fn is_repeatable(&self) -> bool {
        let isolation = || self.get("transaction_isolation");
        self.set.is_some() && matches!(isolation(), Some("repeatable read" | "serializable"))
    }

    /// Whether a transaction that begins now can only read, unless it says something else.
    pub fn is_read_only(&self) -> bool {
        self.get_set(FIRST_READ_ONLY) == Some("on")
    }

    /// Whether its commit also checks that all that it has read is still the same.
    pub fn is_serializable(&self) -> bool {
        self.set.is_some() && self.get("transaction_isolation") == Some("serializable")
    }

    /// The same, but only if the connection has set it.
    pub fn get_set(&self, name: &str) -> Option<&str> {
        self.set.as_ref()?.get(name).map(String::as_str)
    }

    /// Takes a value that comes from [`checked`].
    pub fn set(&mut self, name: &str, value: Option<&str>) -> Result<(), SqlError> {
        // Without what this replaces.
        let others = self.set.iter().flat_map(|all| all.iter());
        let others = others.filter(|(other, _)| *other != name);
        let size: usize = others.map(|(name, value)| name.len() + value.len()).sum();
        if value.is_some_and(|value| size + name.len() + value.len() > MAX_SIZE) {
            let message = "the settings of the connection are too long";
            return Err(SqlError::new(code::TOO_LARGE, message));
        }
        self.keep(name, value);
        Ok(())
    }

    /// The same for what [`Self::set`] has accepted before.
    pub fn keep(&mut self, name: &str, value: Option<&str>) {
        let mut all = self
            .set
            .take()
            .map(Arc::unwrap_or_clone)
            .unwrap_or_default();
        match value {
            Some(value) => all.insert(name.into(), value.into()),
            None => all.remove(name),
        };
        self.set = (!all.is_empty()).then(|| Arc::new(all));
    }

    /// Whom `SET ROLE` has chosen, or `SET SESSION AUTHORIZATION`.
    pub fn chosen_role(&self) -> Option<(&str, Role)> {
        let role = self.get_set(ROLE).zip(self.role);
        role.or_else(|| self.chosen_session_role())
    }

    /// Whom `SET SESSION AUTHORIZATION` has chosen.
    pub fn chosen_session_role(&self) -> Option<(&str, Role)> {
        self.get_set(SESSION_USER).zip(self.session_role)
    }

    /// Takes the name and the number of a role that the client may be.
    pub fn choose_role(
        &mut self,
        is_session: bool,
        chosen: Option<(&str, Role)>,
    ) -> Result<(), SqlError> {
        let (name, role) = chosen.unzip();
        if is_session {
            self.set(SESSION_USER, name)?;
            self.session_role = role;
            // It ends what `SET ROLE` has said.
            self.set(ROLE, None)?;
            self.role = None;
        } else {
            self.set(ROLE, name)?;
            self.role = role;
        }
        Ok(())
    }

    /// Takes the roles from others.
    pub fn keep_roles_of(&mut self, other: &Self) -> Result<(), SqlError> {
        self.choose_role(true, other.chosen_session_role())?;
        self.choose_role(false, other.get_set(ROLE).zip(other.role))
    }

    /// How long something may take, if that is limited.
    pub fn timeout(&self, name: &str) -> Option<Duration> {
        self.set.as_ref()?;
        let value = milliseconds(name, self.get(name)?).ok()?;
        (value > 0).then(|| Duration::from_millis(value))
    }

    pub fn copies_in_parts(&self) -> bool {
        self.get(COPY_IN_PARTS) == Some("on")
    }
}

/// Units of time, with their milliseconds.
const UNITS: [(&str, u64); 5] = [
    ("d", 86_400_000),
    ("h", 3_600_000),
    ("min", 60_000),
    ("s", 1_000),
    ("ms", 1),
];

fn invalid(name: &str, value: &str) -> SqlError {
    let message = format!("invalid value for parameter \"{name}\": \"{value}\"");
    SqlError::new(code::INVALID_PARAMETER, message)
}

/// Reads a time such as `1500`, `1.5s` or `2 min`.
fn milliseconds(name: &str, value: &str) -> Result<u64, SqlError> {
    let text = value.trim();
    let unit = text.trim_start_matches(|c: char| c.is_ascii_digit() || "+-.".contains(c));
    let number: f64 = text[..text.len() - unit.len()]
        .parse()
        .map_err(|_| invalid(name, value))?;
    let each = match unit.trim() {
        "" => 1.0,
        "us" => 0.001,
        unit => {
            let known = UNITS.iter().find(|(known, _)| *known == unit);
            let known = known.ok_or_else(|| {
                invalid(name, value).hint(
                    "Valid units for this parameter are \"us\", \"ms\", \"s\", \"min\", \"h\", and \"d\".",
                )
            });
            known?.1 as f64
        }
    };
    let number = (number * each).round_ties_even();
    let most = i32::MAX;
    if !(0.0..=f64::from(most)).contains(&number) {
        let message = format!(
            "{number} ms is outside the valid range for parameter \"{name}\" (0 .. {most})"
        );
        return Err(SqlError::new(code::INVALID_PARAMETER, message));
    }
    Ok(number as u64)
}

/// The same with the largest unit that makes it a whole number.
fn show_time(milliseconds: u64) -> String {
    let unit = UNITS
        .iter()
        .find(|(_, each)| milliseconds.is_multiple_of(*each));
    match unit {
        Some((unit, each)) if milliseconds > 0 => format!("{}{unit}", milliseconds / each),
        _ => "0".into(),
    }
}

fn switch(value: &str) -> Option<bool> {
    match value {
        "on" | "true" | "yes" | "1" => Some(true),
        "off" | "false" | "no" | "0" => Some(false),
        _ => None,
    }
}

/// The schemas in a `search_path`. `None` if it isn't a list.
pub(crate) fn schemas_in(path: &str) -> Option<Vec<String>> {
    let mut schemas = Vec::new();
    let mut rest = path.trim_start();
    while !rest.is_empty() {
        let mut name = String::new();
        if let Some(quoted) = rest.strip_prefix('"') {
            rest = quoted;
            loop {
                let (part, after) = rest.split_once('"')?;
                name.push_str(part);
                rest = after;
                let Some(after) = rest.strip_prefix('"') else {
                    break;
                };
                name.push('"');
                rest = after;
            }
        } else {
            let end = rest.find(|c: char| c == ',' || c.is_whitespace());
            let (part, after) = rest.split_at(end.unwrap_or(rest.len()));
            name = part.to_lowercase();
            rest = after;
            if name.is_empty() {
                return None;
            }
        }
        schemas.push(name);
        rest = rest.trim_start();
        if !rest.is_empty() {
            rest = rest.strip_prefix(',')?.trim_start();
            if rest.is_empty() {
                return None;
            }
        }
    }
    Some(schemas)
}

/// Whether a client can make up this name. It needs a dot.
fn is_own(name: &str) -> bool {
    let is_part = |part: &str| {
        !part.starts_with(|c: char| c.is_ascii_digit() || c == '$')
            && !part.is_empty()
            && part
                .chars()
                .all(|c| c.is_alphanumeric() || c == '_' || c == '$')
    };
    name.contains('.') && !name.starts_with("poneglyph.") && name.split('.').all(is_part)
}

/// Checks a value for a setting, and returns it as it is shown, or `None` if it is what the setting is without this.
/// No value stands for the keyword `DEFAULT`.
pub(crate) fn checked(name: &str, given: Option<&str>) -> Result<Option<String>, SqlError> {
    if name == IS_SUPERUSER {
        let message = format!("parameter \"{name}\" cannot be changed");
        return Err(SqlError::new(code::NOT_POSSIBLE_NOW, message));
    }
    let Some(given) = given else {
        return match setting(name).is_some() || is_own(name) {
            true => Ok(None),
            false => Err(no_setting(name)),
        };
    };
    let value = given.to_lowercase();
    if is_role(name) {
        let what = format!("{name} in this place");
        return Err(SqlError::unsupported(what).hint("Use SET ROLE."));
    }
    if is_own(name) {
        return Ok(Some(given.into()));
    }
    let only = setting(name).ok_or_else(|| no_setting(name))?;
    let refused = || {
        let only = if only.is_empty() { "''" } else { only };
        let message = format!("{name} can only be {only}");
        SqlError::new(code::UNSUPPORTED, message)
    };
    // Whatever only says something about the client, or can't change any result here, is kept to be shown.
    let is_kept = match name {
        "statement_timeout"
        | "lock_timeout"
        | "idle_in_transaction_session_timeout"
        | "idle_session_timeout" => {
            return milliseconds(name, given).map(|value| Some(show_time(value)));
        }
        COPY_IN_PARTS
        | FIRST_READ_ONLY
        | "check_function_bodies"
        | "row_security"
        | "synchronize_seqscans" => {
            let is_on = switch(&value).ok_or_else(|| {
                let message = format!("parameter \"{name}\" requires a Boolean value");
                SqlError::new(code::INVALID_PARAMETER, message)
            })?;
            return Ok(Some(if is_on { "on" } else { "off" }.into()));
        }
        "application_name" | "extra_float_digits" => true,
        "transaction_isolation" | "default_transaction_isolation" => {
            return match value.as_str() {
                // This is how Postgres does it too: nobody ever reads what isn't committed.
                "read committed" | "read uncommitted" | "repeatable read" | "serializable" => {
                    Ok(Some(value))
                }
                _ => Err(invalid(name, given)),
            };
        }
        "search_path" => {
            schemas_in(given).ok_or_else(|| invalid(name, given))?;
            true
        }
        "xmloption" => ["content", "document"].contains(&value.as_str()),
        "client_min_messages" => [
            "debug5", "debug4", "debug3", "debug2", "debug1", "log", "notice", "warning", "error",
        ]
        .contains(&value.as_str()),
        // The rest is always the same, but some values have several names.
        _ => {
            let is_same = match name {
                "client_encoding" => ["utf8", "utf-8", "unicode"].contains(&value.as_str()),
                "timezone" => ["utc", "etc/utc", "gmt", "0", "+00:00"].contains(&value.as_str()),
                "datestyle" => value.starts_with("iso"),
                "transaction_timeout" => milliseconds(name, given)? == 0,
                _ => match (switch(only), switch(&value)) {
                    (Some(only), Some(value)) => only == value,
                    _ => value == only.to_lowercase(),
                },
            };
            return if is_same { Ok(None) } else { Err(refused()) };
        }
    };
    match is_kept {
        true => Ok(Some(given.into())),
        false => Err(refused()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_shown_as_postgres_does() {
        for (given, shown) in [
            ("0", "0"),
            ("0s", "0"),
            ("1500", "1500ms"),
            ("1.5s", "1500ms"),
            (" 5000 ", "5s"),
            ("90 min", "90min"),
            ("120min", "2h"),
            ("48h", "2d"),
            ("1500us", "2ms"),
            ("100us", "0"),
        ] {
            let value = checked("statement_timeout", Some(given)).unwrap();
            assert_eq!(value.as_deref(), Some(shown), "{given}");
        }
        for wrong in ["", "s", "5 weeks", "-1", "1e9d", "25d", "NaN", "5S", "."] {
            let error = checked("lock_timeout", Some(wrong)).unwrap_err();
            assert_eq!(error.code, code::INVALID_PARAMETER, "{wrong}");
        }
    }

    #[test]
    fn most_settings_are_always_the_same() {
        for name in ["server_version", "timezone", "synchronous_commit"] {
            assert!(is_fixed(name), "{name}");
        }
        let others = [
            "statement_timeout",
            "search_path",
            "row_security",
            "transaction_isolation",
            "default_transaction_isolation",
            COPY_IN_PARTS,
        ];
        for name in others.into_iter().chain(["a.b", "nope"]) {
            assert!(!is_fixed(name), "{name}");
        }
    }

    #[test]
    fn a_connection_keeps_what_it_has_set() {
        let mut settings = Settings::default();
        assert_eq!(settings.timeout("statement_timeout"), None);
        settings.set("statement_timeout", Some("2s")).unwrap();
        let before = settings.clone();
        settings.set("shop.user", Some("7")).unwrap();
        settings.set("statement_timeout", None).unwrap();
        let two = Some(Duration::from_secs(2));
        assert_eq!(before.timeout("statement_timeout"), two);
        assert_eq!(settings.get("statement_timeout"), Some("0"));
        assert_eq!(
            (settings.get("shop.user"), before.get("shop.user")),
            (Some("7"), None)
        );
        let long = "x".repeat(MAX_SIZE);
        assert!(settings.set("shop.long", Some(&long)).is_err());
        assert_eq!(settings.get("shop.user"), Some("7"));
        // What it replaces doesn't count.
        for value in ["x", "y"] {
            let long = value.repeat(MAX_SIZE * 2 / 3);
            settings.set("shop.long", Some(&long)).unwrap();
            assert_eq!(settings.get("shop.long"), Some(&*long));
        }
        for name in ["nope", "poneglyph.nope", "a.", ".a", "a.1", "a b.c"] {
            assert!(
                checked(name, Some("x")).is_err() && checked(name, None).is_err(),
                "{name}"
            );
        }
    }
}
