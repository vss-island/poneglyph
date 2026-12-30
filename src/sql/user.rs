//! Who can connect. A user is an entry in the list of tables, with a name that no table can have.
//!
//! Nobody can read a password from the database, not even from its files: what is kept only shows whether a client
//! knows it (`SCRAM-SHA-256`, the same text as in Postgres).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use pgwire::api::auth::sasl::scram::{
    MAX_SCRAM_ITERATIONS, SCRAM_ITERATIONS, ScramSecret, gen_salted_password,
};

use super::USER;
use super::catalog::encode_row;
use super::error::{SqlError, code};
use super::value::Value;
use crate::numbers::TableNumber;

/// Says that an entry in the list of tables is a user, see [`Listing`](super::catalog::Listing).
pub(super) const USER_VERSION: i64 = 13;

/// What the name of such an entry starts with.
const PREFIX: &str = "\0user ";

const METHOD: &str = "SCRAM-SHA-256";
/// The length of a SHA-256.
const KEY: usize = 32;

/// All users, by their names. The built-in one is always there, but isn't in the list before it gets a password.
#[derive(Clone, Debug, Default)]
pub(crate) struct Users(BTreeMap<String, User>);

#[derive(Clone, Debug)]
pub(crate) struct User {
    pub number: TableNumber,
    /// Without one, the user can only connect as long as nobody has one.
    pub password: Option<Verifier>,
}

impl Users {
    pub fn insert(&mut self, name: String, user: User) {
        self.0.insert(name, user);
    }

    pub fn get(&self, name: &str) -> Option<&User> {
        self.0.get(name)
    }

    pub fn has(&self, name: &str) -> bool {
        name == USER || self.0.contains_key(name)
    }

    /// Without the built-in one.
    pub fn others(&self) -> impl Iterator<Item = (&str, &User)> {
        let all = self.0.iter().map(|(name, user)| (name.as_str(), user));
        all.filter(|(name, _)| *name != USER)
    }

    /// Whether a client needs a password.
    pub fn need_password(&self) -> bool {
        self.0.values().any(|user| user.password.is_some())
    }

    /// Fails if nobody but `gone` has a password. The server would let everybody in again.
    pub fn check_left(&self, gone: &[&str]) -> Result<(), SqlError> {
        let mut left = self.0.iter();
        let is_left = |name: &String| !gone.contains(&name.as_str());
        if !self.need_password()
            || left.any(|(name, user)| is_left(name) && user.password.is_some())
        {
            return Ok(());
        }
        let message = "this is the last password, and without it anyone could connect";
        Err(SqlError::new(code::NOT_POSSIBLE_NOW, message)
            .hint("Give another user a password first."))
    }
}

/// The name of the user's entry in the list of tables.
pub(super) fn entry_name(user: &str) -> Arc<str> {
    format!("{PREFIX}{user}").into()
}

/// The user that an entry with this name is about.
pub(super) fn name_in(entry: &str) -> &str {
    entry.strip_prefix(PREFIX).unwrap_or(entry)
}

pub(super) fn encode(password: Option<&Verifier>) -> Arc<[u8]> {
    let password = password.map_or(Value::Null, |v| Value::Text(v.0.to_string()));
    encode_row(&[Value::Int(USER_VERSION), password])
}

/// The user's name, and what [`encode`] has made.
pub(super) fn decode(
    number: TableNumber,
    name: &str,
    mut definition: &[u8],
) -> Option<(String, User)> {
    let name = name.strip_prefix(PREFIX)?;
    let version = Value::load(&mut definition)?;
    let password = match Value::load(&mut definition)? {
        Value::Null => None,
        Value::Text(text) => Some(Verifier::parse(&text)?),
        _ => return None,
    };
    let is_whole = version == Value::Int(USER_VERSION) && definition.is_empty();
    is_whole.then(|| (name.into(), User { number, password }))
}

/// `SCRAM-SHA-256$<iterations>:<salt>$<stored key>:<server key>`
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Verifier(Arc<str>);

/// Whoever has it could try passwords, or pretend to be the server.
impl fmt::Debug for Verifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Verifier")
    }
}

impl Verifier {
    /// Takes a password, or a text that a client has made of one, as `\password` in psql does.
    pub fn new(password: &str) -> Result<Self, SqlError> {
        if password.is_empty() {
            let message = "a password can't be empty";
            return Err(SqlError::new(code::INVALID_PARAMETER, message));
        }
        if let Some(verifier) = Self::parse(password) {
            return Ok(verifier);
        }
        let hash = password.strip_prefix("md5");
        if hash.is_some_and(|h| h.len() == 32 && h.bytes().all(|b| b.is_ascii_hexdigit())) {
            let what = "a password that was hashed with MD5";
            return Err(SqlError::unsupported(what).hint("Use the password itself."));
        }
        Ok(Self::of(password, &random()))
    }

    fn of(password: &str, salt: &[u8]) -> Self {
        let salted = gen_salted_password(password, salt, SCRAM_ITERATIONS);
        let salted = salted.expect("the number of iterations is allowed");
        let secret = ScramSecret::verifier_from_salted_password(vec![], salted, SCRAM_ITERATIONS);
        let ScramSecret::Verifier {
            stored_key,
            server_key,
            ..
        } = secret
        else {
            unreachable!("it was asked for");
        };
        let [salt, stored, server] =
            [salt, &stored_key, &server_key].map(|bytes| STANDARD.encode(bytes));
        Self(format!("{METHOD}${SCRAM_ITERATIONS}:{salt}${stored}:{server}").into())
    }

    fn parse(text: &str) -> Option<Self> {
        Self::parts(text).map(|_| Self(text.into()))
    }

    fn parts(text: &str) -> Option<ScramSecret> {
        let rest = text.strip_prefix(METHOD)?.strip_prefix('$')?;
        let (start, keys) = rest.split_once('$')?;
        let (iterations, salt) = start.split_once(':')?;
        let (stored, server) = keys.split_once(':')?;
        let bytes = |text: &str| STANDARD.decode(text).ok();
        let key = |text: &str| bytes(text).filter(|key| key.len() == KEY);
        let iterations = iterations.parse().ok();
        Some(ScramSecret::Verifier {
            salt: bytes(salt).filter(|salt| !salt.is_empty())?,
            iterations: iterations.filter(|n| (1..=MAX_SCRAM_ITERATIONS).contains(n))?,
            stored_key: key(stored)?,
            server_key: key(server)?,
        })
    }

    pub fn secret(&self) -> ScramSecret {
        Self::parts(&self.0).expect("it was checked")
    }
}

fn random() -> [u8; 16] {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).expect("the system has random numbers");
    bytes
}

/// For users that can't connect. A client sees no difference to a wrong password.
pub(crate) struct Decoy([u8; 16]);

impl Decoy {
    /// Takes something that only the database knows. It has to stay the same after a restart and on all nodes, because
    /// that is how the salts of users are.
    pub fn new(secret: u128) -> Self {
        Self(secret.to_le_bytes())
    }

    /// No password fits. The same name always gets the same salt, like a user.
    pub fn secret(&self, name: &str) -> ScramSecret {
        let salt = gen_salted_password(name, &self.0, 1).expect("one iteration is allowed");
        ScramSecret::Verifier {
            salt: salt[..16].into(),
            iterations: SCRAM_ITERATIONS,
            stored_key: random().repeat(2),
            server_key: random().repeat(2),
        }
    }
}

pub(super) fn no_user(name: &str) -> SqlError {
    SqlError::new(code::NO_SETTING, format!("role \"{name}\" does not exist"))
}

pub(super) fn user_exists(name: &str) -> SqlError {
    let message = format!("role \"{name}\" already exists");
    SqlError::new(code::DUPLICATE_OBJECT, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_password_becomes_the_text_that_postgres_makes() {
        // From Postgres 16, which has chosen the salt.
        let text = "SCRAM-SHA-256$4096:WvT5xKalr11YzNbyloN8XQ==$\
                    M5SLbON1gEL+JPmR+S+tEnebatZum0sNRIv/WVLGhWk=:\
                    j4md1sR3ekf60kBkN/kXs9bYuaL6Uc6jwKYseb1F9Yo=";
        let salt = STANDARD.decode("WvT5xKalr11YzNbyloN8XQ==").unwrap();
        assert_eq!(&*Verifier::of("a passwörd", &salt).0, text);
        assert_eq!(&*Verifier::new(text).unwrap().0, text);
    }
}
