//! Who can connect. A user is an entry in the list of tables, with a name that no table can have.
//!
//! Nobody can read a password from the database, not even from its files: what is kept only shows whether a client
//! knows it (`SCRAM-SHA-256`, the same text as in Postgres).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use pgwire::api::auth::sasl::scram::{
    MAX_SCRAM_ITERATIONS, SCRAM_ITERATIONS, ScramSecret, gen_salted_password,
};

use super::USER;
use super::addition::load_row;
use super::catalog::encode_row;
use super::error::{SqlError, code};
use super::rights::Role;
use super::value::Value;
use crate::numbers::TableNumber;

/// Says that an entry in the list of tables is a user, see [`Listing`](super::catalog::Listing). With the older version, every
/// user may do everything.
pub(super) const USER_VERSIONS: [i64; 2] = [13, USER_VERSION];
const USER_VERSION: i64 = 27;

/// What the name of such an entry starts with.
const PREFIX: &str = "\0user ";

const METHOD: &str = "SCRAM-SHA-256";
/// The length of a SHA-256.
const KEY: usize = 32;

/// What a user is allowed in general, one bit for each.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Flags(u8);

impl Flags {
    pub const SUPERUSER: Self = Self(1);
    pub const LOGIN: Self = Self(1 << 1);
    /// To make other users.
    pub const CREATE_ROLE: Self = Self(1 << 2);
    /// Whether a membership gives the user the rights of the group without `SET ROLE`, unless `GRANT` says something else.
    pub const INHERIT: Self = Self(1 << 3);
    // These are only kept to be shown, because there is nothing here that needs them.
    pub const CREATE_DATABASE: Self = Self(1 << 4);
    pub const REPLICATION: Self = Self(1 << 5);
    pub const BYPASS_RLS: Self = Self(1 << 6);
    const ALL: Self = Self((1 << 7) - 1);
    /// What `CREATE ROLE` gives without any options.
    pub const FIRST: Self = Self::INHERIT;

    pub fn has(self, flag: Self) -> bool {
        self.0 & flag.0 == flag.0
    }

    pub fn set(&mut self, flag: Self, on: bool) {
        match on {
            true => self.0 |= flag.0,
            false => self.0 &= !flag.0,
        }
    }
}

/// That a user is in a group, which is another user or role.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Membership {
    pub of: Role,
    pub by: Role,
    /// Whether the user may add others.
    pub is_admin: bool,
    /// Whether the user has the rights of the group without `SET ROLE`.
    pub inherits: bool,
    /// Whether the user may take the group's name with `SET ROLE`.
    pub can_set: bool,
}

/// Which memberships count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Via {
    Any,
    /// Those that give the user the rights of the group at once.
    Inherited,
    /// Those that allow `SET ROLE`.
    Set,
}

/// All users, by their names. The built-in one is always there, but isn't in the list before it gets a password.
#[derive(Clone, Debug, Default)]
pub(crate) struct Users(BTreeMap<String, User>);

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct User {
    pub number: TableNumber,
    /// Without one, the user can only connect as long as nobody has one.
    pub password: Option<Verifier>,
    pub flags: Flags,
    pub groups: Vec<Membership>,
}

impl Users {
    pub fn insert(&mut self, name: String, user: User) {
        self.0.insert(name, user);
    }

    pub fn remove(&mut self, name: &str) {
        self.0.remove(name);
    }

    pub fn get(&self, name: &str) -> Option<&User> {
        self.0.get(name)
    }

    pub fn has(&self, name: &str) -> bool {
        name == USER || self.0.contains_key(name)
    }

    /// Also the built-in one, if it has an entry.
    pub fn all(&self) -> impl Iterator<Item = (&str, &User)> {
        self.0.iter().map(|(name, user)| (name.as_str(), user))
    }

    /// Without the built-in one.
    pub fn others(&self) -> impl Iterator<Item = (&str, &User)> {
        self.all().filter(|(name, _)| *name != USER)
    }

    pub fn role(&self, name: &str) -> Option<Role> {
        match name {
            USER => Some(Role::FIRST),
            "pg_database_owner" => Some(Role::OWNER_OF_DATABASE),
            _ => self.get(name).map(|user| Role::of(user.number)),
        }
    }

    /// All that there are, with their names.
    pub fn roles(&self) -> impl Iterator<Item = (Role, &str)> {
        let others = self
            .others()
            .map(|(name, user)| (Role::of(user.number), name));
        let first = [
            (Role::FIRST, USER),
            (Role::OWNER_OF_DATABASE, "pg_database_owner"),
        ];
        first.into_iter().chain(others)
    }

    pub fn by_role(&self, role: Role) -> Option<&User> {
        if role == Role::FIRST {
            return self.get(USER);
        }
        let mut others = self.others();
        let found = others.find(|(_, user)| Role::of(user.number) == role);
        found.map(|(_, user)| user)
    }

    /// The name of a role, or its number if it is gone.
    pub fn name_of(&self, role: Role) -> String {
        let name = self.known_name(role);
        name.map_or_else(|| role.oid().to_string(), Into::into)
    }

    /// The name of a role, unless it is gone.
    pub fn known_name(&self, role: Role) -> Option<&str> {
        let mut all = self.roles();
        all.find(|(known, _)| *known == role).map(|(_, name)| name)
    }

    pub fn flags(&self, role: Role) -> Flags {
        match role {
            Role::FIRST => Flags::ALL,
            _ => self.by_role(role).map_or(Flags::default(), |u| u.flags),
        }
    }

    pub fn is_superuser(&self, role: Role) -> bool {
        self.flags(role).has(Flags::SUPERUSER)
    }

    /// The role and all groups that it is in, also through others.
    pub fn roles_of(&self, role: Role, via: Via) -> BTreeSet<Role> {
        let mut found = BTreeSet::from([role]);
        let mut rest = vec![role];
        while let Some(role) = rest.pop() {
            if role == Role::FIRST {
                found.insert(Role::OWNER_OF_DATABASE);
            }
            let Some(user) = self.by_role(role) else {
                continue;
            };
            let counts = |group: &&Membership| match via {
                Via::Any => true,
                Via::Inherited => group.inherits,
                Via::Set => group.can_set,
            };
            let new = user.groups.iter().filter(counts).map(|group| group.of);
            rest.extend(new.filter(|of| found.insert(*of)));
        }
        // What belongs to nobody known isn't its own.
        found.remove(&Role::NOBODY);
        found
    }

    /// Whether a client needs a password.
    pub fn need_password(&self) -> bool {
        let mut users = self.0.values();
        users.any(|user| user.password.is_some() && user.flags.has(Flags::LOGIN))
    }

    /// Fails if nobody has a password any more. The server would let everybody in again.
    pub fn check_left(&self, before: &Self) -> Result<(), SqlError> {
        if !before.need_password() || self.need_password() {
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

impl User {
    /// Leaves out what is about some roles.
    pub fn forget(&mut self, roles: &BTreeSet<Role>) {
        self.groups.retain(|group| !roles.contains(&group.of));
        for group in self.groups.iter_mut().filter(|g| roles.contains(&g.by)) {
            group.by = Role::NOBODY;
        }
    }

    /// The built-in one.
    pub fn first(password: Option<Verifier>) -> Self {
        Self {
            // It is only known when the entry is made.
            number: TableNumber::new(0),
            password,
            flags: Flags::ALL,
            groups: Vec::new(),
        }
    }

    pub(super) fn encode(&self) -> Arc<[u8]> {
        let password = self.password.as_ref();
        let password = password.map_or(Value::Null, |v| Value::Text(v.0.to_string()));
        let mut values = vec![Value::Int(USER_VERSION), password];
        values.push(Value::Int(self.flags.0.into()));
        for group in &self.groups {
            values.push(Value::Int(group.of.oid()));
            values.push(Value::Int(group.by.oid()));
            let options = [group.is_admin, group.inherits, group.can_set];
            values.extend(options.map(Value::Bool));
        }
        encode_row(&values)
    }
}

/// The user's name, and what [`User::encode`] has made.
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
    let mut user = User {
        number,
        password,
        flags: Flags::ALL,
        groups: Vec::new(),
    };
    if version != Value::Int(USER_VERSION) {
        return definition.is_empty().then(|| (name.into(), user));
    }
    let values = load_row(definition)?;
    let (Value::Int(flags), groups) = values.split_first()? else {
        return None;
    };
    user.flags = Flags(u8::try_from(*flags).ok()?);
    for group in groups.chunks(5) {
        let [
            Value::Int(of),
            Value::Int(by),
            Value::Bool(is_admin),
            Value::Bool(inherits),
            Value::Bool(can_set),
        ] = group
        else {
            return None;
        };
        user.groups.push(Membership {
            of: Role::with_oid(*of),
            by: Role::with_oid(*by),
            is_admin: *is_admin,
            inherits: *inherits,
            can_set: *can_set,
        });
    }
    Some((name.into(), user))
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
