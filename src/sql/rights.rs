//! Who may do what: owners and what `GRANT` has said. This is only about how it is kept and changed. Which rights a
//! statement needs is found while it is planned, see [`needs`](super::needs).
//!
//! Like comments, it is stored in front of the definition that it is about.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use super::about::About;
use super::actor::Actor;
use super::catalog::encode_row;
use super::error::{SqlError, code};
use super::system::oid_of;
use super::value::Value;
use crate::numbers::TableNumber;

/// Says that an entry in the list of tables begins with this.
const RIGHTS_VERSION: i64 = 26;

/// A user or a group of users, by its oid. A name could change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Role(i64);

impl Role {
    /// Was dropped. No role gets this oid.
    pub const NOBODY: Self = Self(-1);
    /// `PUBLIC`
    pub const EVERYBODY: Self = Self(0);
    /// The one that is built in.
    pub const FIRST: Self = Self(10);
    /// `pg_database_owner`, which is a name for the built-in one, because that one owns the database.
    pub const OWNER_OF_DATABASE: Self = Self(6171);

    pub fn of(number: TableNumber) -> Self {
        Self(oid_of(number))
    }

    pub fn with_oid(oid: i64) -> Self {
        Self(oid)
    }

    /// Stands for this one where its number means something else. It is only the same as itself.
    fn hidden(self) -> Self {
        Self(Self::NOBODY.0 - self.0)
    }

    pub fn oid(self) -> i64 {
        self.0
    }
}

/// Some of the rights that there are.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Rights(u16);

/// In the order in which Postgres shows them.
const NAMES: [(Rights, char, &str); 12] = [
    (Rights::INSERT, 'a', "INSERT"),
    (Rights::SELECT, 'r', "SELECT"),
    (Rights::UPDATE, 'w', "UPDATE"),
    (Rights::DELETE, 'd', "DELETE"),
    (Rights::TRUNCATE, 'D', "TRUNCATE"),
    (Rights::REFERENCES, 'x', "REFERENCES"),
    (Rights::TRIGGER, 't', "TRIGGER"),
    (Rights::USAGE, 'U', "USAGE"),
    (Rights::CREATE, 'C', "CREATE"),
    (Rights::TEMPORARY, 'T', "TEMPORARY"),
    (Rights::CONNECT, 'c', "CONNECT"),
    (Rights::EXECUTE, 'X', "EXECUTE"),
];

impl Rights {
    pub const NONE: Self = Self(0);
    pub const INSERT: Self = Self(1);
    pub const SELECT: Self = Self(1 << 1);
    pub const UPDATE: Self = Self(1 << 2);
    pub const DELETE: Self = Self(1 << 3);
    pub const TRUNCATE: Self = Self(1 << 4);
    pub const REFERENCES: Self = Self(1 << 5);
    pub const TRIGGER: Self = Self(1 << 6);
    pub const USAGE: Self = Self(1 << 7);
    pub const CREATE: Self = Self(1 << 8);
    pub const TEMPORARY: Self = Self(1 << 9);
    pub const CONNECT: Self = Self(1 << 10);
    pub const EXECUTE: Self = Self(1 << 11);

    pub fn named(name: &str) -> Option<Self> {
        let name = if name == "TEMP" { "TEMPORARY" } else { name };
        let found = NAMES.iter().find(|(_, _, known)| *known == name);
        found.map(|(rights, ..)| *rights)
    }

    /// The name of each one.
    pub fn names(self) -> impl Iterator<Item = &'static str> {
        let has = move |(right, ..): &&(Self, char, &str)| self.has(*right);
        NAMES.iter().filter(has).map(|(_, _, name)| *name)
    }

    pub const fn and(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    pub fn common(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    /// Whether these are among them.
    pub fn has(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    pub fn is_none(self) -> bool {
        self.0 == 0
    }
}

/// What there can be rights on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Kind {
    /// Also a view.
    Table = 0,
    Sequence = 1,
    Schema = 2,
    Database = 3,
    Column = 4,
    Type = 5,
}

impl Kind {
    const ALL: [Self; 6] = [
        Self::Table,
        Self::Sequence,
        Self::Schema,
        Self::Database,
        Self::Column,
        Self::Type,
    ];

    pub fn all(self) -> Rights {
        use Rights as R;
        match self {
            Self::Table => [
                R::SELECT,
                R::UPDATE,
                R::DELETE,
                R::TRUNCATE,
                R::REFERENCES,
                R::TRIGGER,
            ]
            .into_iter()
            .fold(R::INSERT, R::and),
            Self::Sequence => R::SELECT.and(R::UPDATE).and(R::USAGE),
            Self::Schema => R::USAGE.and(R::CREATE),
            Self::Database => R::CREATE.and(R::TEMPORARY).and(R::CONNECT),
            Self::Column => R::INSERT.and(R::SELECT).and(R::UPDATE).and(R::REFERENCES),
            Self::Type => R::USAGE,
        }
    }

    /// What everybody may do as long as nobody has said something else.
    fn public(self) -> Rights {
        match self {
            Self::Database => Rights::TEMPORARY.and(Rights::CONNECT),
            Self::Type => Rights::USAGE,
            Self::Schema | Self::Table | Self::Sequence | Self::Column => Rights::NONE,
        }
    }

    /// How messages call it.
    pub fn title(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Sequence => "sequence",
            Self::Schema => "schema",
            Self::Database => "database",
            Self::Column => "column",
            Self::Type => "type",
        }
    }
}

/// What one role has given to another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Grant {
    pub to: Role,
    pub by: Role,
    pub rights: Rights,
    /// Those that `to` may give to others.
    pub options: Rights,
}

/// All that was granted on something, in the order of `relacl` in Postgres.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Acl(pub Vec<Grant>);

/// Others have been given a right by somebody who loses it.
#[derive(Debug)]
pub(crate) struct HasDependents;

impl Acl {
    fn forget(&mut self, roles: &BTreeSet<Role>) {
        self.0.retain(|grant| !roles.contains(&grant.to));
        for grant in self.0.iter_mut().filter(|g| roles.contains(&g.by)) {
            grant.by = Role::NOBODY;
        }
    }

    /// What it is before the first `GRANT`.
    pub fn first(kind: Kind, owner: Role) -> Self {
        let mut all = Vec::new();
        for (to, rights) in [(Role::EVERYBODY, kind.public()), (owner, kind.all())] {
            if !rights.is_none() && kind != Kind::Column {
                all.push(Grant {
                    to,
                    by: owner,
                    rights,
                    options: Rights::NONE,
                });
            }
        }
        Self(all)
    }

    /// What members of these roles may do. `PUBLIC` counts for everybody.
    pub fn rights_of(&self, roles: &BTreeSet<Role>) -> Rights {
        let theirs = self.0.iter();
        let theirs = theirs.filter(|g| g.to == Role::EVERYBODY || roles.contains(&g.to));
        theirs.fold(Rights::NONE, |all, grant| all.and(grant.rights))
    }

    /// The same for whatever nobody owns.
    pub fn for_everybody(rights: Rights) -> Self {
        let mut acl = Self::default();
        acl.grant(Role::FIRST, Role::EVERYBODY, rights, false);
        acl
    }

    /// What members of these roles may give to others, if none of them is the owner.
    pub fn options_for(&self, roles: &BTreeSet<Role>) -> Rights {
        let all = roles.iter().map(|role| self.options_of(*role));
        all.fold(Rights::NONE, Rights::and)
    }

    /// What this role may give to others, if it isn't the owner.
    fn options_of(&self, role: Role) -> Rights {
        let own = self.0.iter().filter(|grant| grant.to == role);
        own.fold(Rights::NONE, |all, grant| all.and(grant.options))
    }

    /// Whether `by` has the right to give these to others only because `to` has it. Then neither could lose it any more, because each
    /// would still have it from the other one.
    pub fn is_circle(&self, by: Role, to: Role, rights: Rights, owner: Role) -> bool {
        let before = self.options_of(by).common(rights);
        let mut rest = self.clone();
        let has_option = |grant: &&Grant| grant.to == to && !grant.options.is_none();
        while let Some(grant) = rest.0.iter().find(has_option).copied() {
            let ends = (grant.by, owner);
            let done = rest.revoke(ends, to, grant.options, true, true);
            done.expect("those that depend on it go too");
        }
        !before.without(rest.options_of(by)).is_none()
    }

    pub fn grant(&mut self, by: Role, to: Role, rights: Rights, with_option: bool) {
        if rights.is_none() {
            return;
        }
        let options = if with_option { rights } else { Rights::NONE };
        match self.0.iter_mut().find(|g| (g.to, g.by) == (to, by)) {
            Some(known) => {
                known.rights = known.rights.and(rights);
                known.options = known.options.and(options);
            }
            None => self.0.push(Grant {
                to,
                by,
                rights,
                options,
            }),
        }
    }

    /// Takes rights away, or only that others can get them from `from`. With `cascade`, those others lose them too.
    pub fn revoke(
        &mut self,
        (by, owner): (Role, Role),
        from: Role,
        rights: Rights,
        only_option: bool,
        cascade: bool,
    ) -> Result<(), HasDependents> {
        let Some(place) = self.0.iter().position(|g| (g.to, g.by) == (from, by)) else {
            return Ok(());
        };
        let before = self.options_of(from);
        let known = &mut self.0[place];
        known.options = known.options.without(rights);
        if !only_option {
            known.rights = known.rights.without(rights);
        }
        if known.rights.is_none() {
            self.0.remove(place);
        }
        // The owner can always give them.
        let lost = before.without(self.options_of(from));
        if lost.is_none() || from == owner {
            return Ok(());
        }
        while let Some(dependent) = {
            let mut all = self.0.iter();
            all.find(|g| g.by == from && !g.rights.common(lost).is_none())
        } {
            if !cascade {
                return Err(HasDependents);
            }
            let to = dependent.to;
            self.revoke((from, owner), to, lost, false, true)?;
        }
        Ok(())
    }

    /// The same for a new owner.
    fn moved(&self, from: Role, to: Role) -> Self {
        let mut new = Self::default();
        let renamed = |role| if role == from { to } else { role };
        for grant in &self.0 {
            let (by, of) = (renamed(grant.by), renamed(grant.to));
            new.grant(by, of, grant.rights.without(grant.options), false);
            new.grant(by, of, grant.options, true);
        }
        new
    }

    /// As `relacl` shows it. A star stands behind what may be given on.
    pub fn show(&self, name: impl Fn(Role) -> String) -> Vec<String> {
        let all = self.0.iter().map(|grant| {
            let mut text = match grant.to {
                Role::EVERYBODY => String::new(),
                role => name(role),
            };
            text.push('=');
            for (right, letter, _) in NAMES {
                if grant.rights.has(right) {
                    text.push(letter);
                }
                if grant.options.has(right) {
                    text.push('*');
                }
            }
            text.push('/');
            text + &name(grant.by)
        });
        all.collect()
    }

    fn encode(&self, values: &mut Vec<Value>) {
        values.push(Value::Int(self.0.len() as i64));
        for grant in &self.0 {
            let bits = [grant.rights.0, grant.options.0].map(i64::from);
            values.extend([grant.to.0, grant.by.0, bits[0], bits[1]].map(Value::Int));
        }
    }

    fn decode(input: &mut &[u8]) -> Option<Self> {
        let mut all = Vec::new();
        for _ in 0..int(input)? {
            let (to, by) = (Role(int(input)?), Role(int(input)?));
            let rights = Rights(u16::try_from(int(input)?).ok()?);
            let options = Rights(u16::try_from(int(input)?).ok()?);
            all.push(Grant {
                to,
                by,
                rights,
                options,
            });
        }
        Some(Self(all))
    }
}

fn int(input: &mut &[u8]) -> Option<i64> {
    match Value::load(input)? {
        Value::Int(n) => Some(n),
        _ => None,
    }
}

/// Whose something is, and what others may do with it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Access {
    pub owner: Role,
    /// `None` before the first `GRANT`.
    pub acl: Option<Acl>,
    /// Those for single columns, by their places.
    pub columns: BTreeMap<usize, Acl>,
}

impl Default for Access {
    fn default() -> Self {
        Self::of(Role::FIRST)
    }
}

impl Access {
    pub fn of(owner: Role) -> Self {
        Self {
            owner,
            acl: None,
            columns: BTreeMap::new(),
        }
    }

    pub fn acl(&self, kind: Kind) -> Acl {
        let known = self.acl.clone();
        known.unwrap_or_else(|| Acl::first(kind, self.owner))
    }

    /// What whoever has these roles may do with it.
    pub fn rights_of(&self, kind: Kind, roles: &BTreeSet<Role>) -> Rights {
        match &self.acl {
            Some(acl) => acl.rights_of(roles),
            None if roles.contains(&self.owner) => kind.all().and(kind.public()),
            None => kind.public(),
        }
    }

    pub fn set_owner(&mut self, owner: Role) {
        let columns = self.columns.values_mut();
        for acl in self.acl.iter_mut().chain(columns) {
            *acl = acl.moved(self.owner, owner);
        }
        self.owner = owner;
    }

    /// Leaves out what is about some roles. An owner among them gets a number that no role has.
    pub fn forget(&mut self, roles: &BTreeSet<Role>) {
        if roles.contains(&self.owner) {
            self.set_owner(self.owner.hidden());
        }
        let columns = self.columns.values_mut();
        let all = self.acl.iter_mut().chain(columns);
        all.for_each(|acl| acl.forget(roles));
    }

    /// All roles that it is about.
    pub fn roles(&self) -> BTreeSet<Role> {
        let all = self.acl.iter().chain(self.columns.values());
        let granted = all.flat_map(|acl| acl.0.iter().flat_map(|grant| [grant.to, grant.by]));
        granted.chain([self.owner]).collect()
    }

    /// Puts it in front of a definition.
    pub fn encode(&self, definition: Arc<[u8]>) -> Arc<[u8]> {
        if *self == Self::default() {
            return definition;
        }
        let mut values = vec![Value::Int(RIGHTS_VERSION)];
        self.push(&mut values);
        [&*encode_row(&values), &definition].concat().into()
    }

    fn push(&self, values: &mut Vec<Value>) {
        values.extend([Value::Int(self.owner.0), Value::Bool(self.acl.is_some())]);
        if let Some(acl) = &self.acl {
            acl.encode(values);
        }
        values.push(Value::Int(self.columns.len() as i64));
        for (column, acl) in &self.columns {
            values.push(Value::Int(*column as i64));
            acl.encode(values);
        }
    }

    /// Takes it off again. The rest is the definition. `None` if it is damaged.
    pub fn decode(definition: &[u8]) -> Option<(Self, &[u8])> {
        let mut rest = definition;
        if Value::load(&mut rest)? != Value::Int(RIGHTS_VERSION) {
            return Some((Self::default(), definition));
        }
        let access = Self::load(&mut rest)?;
        (access != Self::default()).then_some((access, rest))
    }

    /// Reads what [`Self::push`] has made.
    fn load(input: &mut &[u8]) -> Option<Self> {
        let mut access = Self::of(Role(int(input)?));
        access.acl = match Value::load(input)? {
            Value::Bool(true) => Some(Acl::decode(input)?),
            Value::Bool(false) => None,
            _ => return None,
        };
        for _ in 0..int(input)? {
            let column = usize::try_from(int(input)?).ok()?;
            access.columns.insert(column, Acl::decode(input)?);
        }
        Some(access)
    }
}

/// Whose default privileges they are, the oid of the schema that they are only for, and what for.
pub(crate) type DefaultFor = (Role, Option<i64>, Kind);

/// The rights that belong to no entry of the list of tables. They have one of their own once somebody has changed them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Common {
    /// Of the schema `public`. `None` if somebody has dropped it.
    pub schema: Option<Access>,
    /// The comment on that.
    pub schema_comment: Option<String>,
    pub database: Access,
    /// What `ALTER DEFAULT PRIVILEGES` has said. For all schemas, it is instead of what is built in, and for one schema, it is
    /// added.
    pub defaults: BTreeMap<DefaultFor, Acl>,
}

/// Every database of Postgres has it, and pg_dump looks whether somebody has changed it.
const COMMENT_ON_PUBLIC: &str = "standard public schema";

impl Default for Common {
    fn default() -> Self {
        let owner = Role::OWNER_OF_DATABASE;
        let mut schema = Access::of(owner);
        let acl = schema.acl.insert(Acl::first(Kind::Schema, owner));
        // Everybody may look into it, but not make anything there.
        acl.grant(owner, Role::EVERYBODY, Rights::USAGE, false);
        Self {
            schema: Some(schema),
            schema_comment: Some(COMMENT_ON_PUBLIC.into()),
            database: Access::default(),
            defaults: BTreeMap::new(),
        }
    }
}

impl Common {
    /// See [`Access::forget`].
    pub fn forget(&mut self, roles: &BTreeSet<Role>) {
        if let Some(schema) = &mut self.schema {
            schema.forget(roles);
        }
        self.database.forget(roles);
        self.defaults.retain(|(role, ..), _| !roles.contains(role));
        self.defaults.values_mut().for_each(|acl| acl.forget(roles));
    }

    /// The name of its entry in the list of tables, which no table can have.
    pub const ENTRY: &str = "\0rights";
    /// Says that an entry is this one.
    pub const VERSION: i64 = 28;

    pub fn encode(&self) -> Arc<[u8]> {
        let mut values = vec![Value::Int(Self::VERSION)];
        values.push(Value::Bool(self.schema.is_some()));
        if let Some(schema) = &self.schema {
            schema.push(&mut values);
        }
        let comment = self.schema_comment.clone();
        values.push(comment.map_or(Value::Null, Value::Text));
        self.database.push(&mut values);
        values.push(Value::Int(self.defaults.len() as i64));
        for ((role, schema, kind), acl) in &self.defaults {
            values.extend([Value::Int(role.0), Value::Int(schema.unwrap_or(0))]);
            values.push(Value::Int(*kind as i64));
            acl.encode(&mut values);
        }
        encode_row(&values)
    }

    pub fn decode(mut definition: &[u8]) -> Option<Self> {
        let input = &mut definition;
        if int(input)? != Self::VERSION {
            return None;
        }
        // Before there were other schemas, it began with the owner of `public`.
        let is_older = matches!(Value::load(&mut { *input })?, Value::Int(_));
        let mut common = Self {
            schema: match is_older {
                true => Some(Access::load(input)?),
                false => match Value::load(input)? {
                    Value::Bool(true) => Some(Access::load(input)?),
                    Value::Bool(false) => None,
                    _ => return None,
                },
            },
            schema_comment: match is_older {
                true => Some(COMMENT_ON_PUBLIC.into()),
                false => match Value::load(input)? {
                    Value::Text(comment) => Some(comment),
                    Value::Null => None,
                    _ => return None,
                },
            },
            database: Access::load(input)?,
            defaults: BTreeMap::new(),
        };
        for _ in 0..int(input)? {
            let role = Role(int(input)?);
            let schema = match Value::load(input)? {
                Value::Int(schema) if !is_older => Some(schema).filter(|schema| *schema != 0),
                Value::Bool(in_public) if is_older => in_public.then_some(super::system::PUBLIC),
                _ => return None,
            };
            let kind = int(input)?;
            let mut kinds = Kind::ALL.into_iter();
            let kind = kinds.find(|known| *known as i64 == kind)?;
            let acl = Acl::decode(input)?;
            common.defaults.insert((role, schema, kind), acl);
        }
        definition.is_empty().then_some(common)
    }

    /// What there is to know about the schema `public`, if it is there.
    pub fn about_schema(&self) -> Option<About> {
        let mut about = About::of(self.schema.clone()?);
        about.whole.clone_from(&self.schema_comment);
        Some(about)
    }

    pub fn set_schema(&mut self, about: Option<&About>) {
        self.schema = about.map(|about| about.access.clone());
        self.schema_comment = about.and_then(|about| about.whole.clone());
    }

    /// What something new of this role gets in the schema with this oid.
    pub fn first(&self, owner: Role, schema: i64, kind: Kind) -> Access {
        let mut access = Access::of(owner);
        let known = |schema| self.defaults.get(&(owner, schema, kind));
        let (everywhere, here) = (known(None), known(Some(schema)));
        if everywhere.is_none() && here.is_none() {
            return access;
        }
        let first = Acl::first(kind, owner);
        let mut acl = everywhere.unwrap_or(&first).clone();
        for grant in here.iter().flat_map(|acl| &acl.0) {
            let only = grant.rights.without(grant.options);
            acl.grant(grant.by, grant.to, only, false);
            acl.grant(grant.by, grant.to, grant.options, true);
        }
        access.acl = (acl != first).then_some(acl);
        access
    }
}

/// Who gives or takes these rights on something, and which of them that role may give.
pub(crate) fn grantor(
    access: &Access,
    acl: &Acl,
    (kind, rights): (Kind, Rights),
    actor: &Actor,
) -> (Role, Rights) {
    if actor.owns(access) {
        return (access.owner, kind.all());
    }
    let options = |role: Role| (role, acl.options_of(role).common(rights));
    let first = options(actor.role);
    let others = actor.roles.iter().map(|role| options(*role));
    // The one that may give the most of them.
    let count = |(_, rights): &(Role, Rights)| rights.0.count_ones();
    others.fold(first, |best, other| {
        if count(&other) > count(&best) {
            other
        } else {
            best
        }
    })
}

pub(crate) fn denied(what: &str, name: impl fmt::Display) -> SqlError {
    let message = format!("permission denied for {what} {name}");
    SqlError::new(code::DENIED, message)
}

pub(crate) fn not_owner(what: &str, name: impl fmt::Display) -> SqlError {
    let message = format!("must be owner of {what} {name}");
    SqlError::new(code::DENIED, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ANN: Role = Role(16_400);
    const BOB: Role = Role(16_402);
    const EVE: Role = Role(16_404);

    fn show(acl: &Acl) -> String {
        let name = |role| {
            let names = [
                (Role::FIRST, "own"),
                (ANN, "ann"),
                (BOB, "bob"),
                (EVE, "eve"),
            ];
            names.iter().find(|(r, _)| *r == role).unwrap().1.into()
        };
        acl.show(name).join(" ")
    }

    #[test]
    fn rights_are_given_and_taken() {
        let own = Role::FIRST;
        let mut acl = Acl::first(Kind::Table, own);
        assert_eq!(show(&acl), "own=arwdDxt/own");
        let read = Rights::SELECT;
        acl.grant(own, ANN, read, true);
        acl.grant(own, ANN, Rights::INSERT, false);
        acl.grant(ANN, BOB, read, true);
        acl.grant(BOB, EVE, read, false);
        acl.grant(own, Role::EVERYBODY, Rights::UPDATE, false);
        let all = "own=arwdDxt/own ann=ar*/own bob=r*/ann eve=r/bob =w/own";
        assert_eq!(show(&acl), all);
        let eve = [EVE].into();
        assert_eq!(acl.rights_of(&eve), read.and(Rights::UPDATE));
        assert!(
            acl.clone()
                .revoke((own, own), ANN, read, true, false)
                .is_err()
        );
        acl.revoke((own, own), ANN, read, true, true).unwrap();
        assert_eq!(show(&acl), "own=arwdDxt/own ann=ar/own =w/own");
        assert_eq!(show(&acl.moved(own, ANN)), "ann=arwdDxt/ann =w/ann");
        acl.revoke((own, own), own, Kind::Table.all(), false, false)
            .unwrap();
        assert_eq!(show(&acl), "ann=ar/own =w/own");
    }

    #[test]
    fn nobody_gives_a_right_back_to_whom_it_is_from() {
        let (own, read) = (Role::FIRST, Rights::SELECT);
        let mut acl = Acl::first(Kind::Table, own);
        acl.grant(own, ANN, read, true);
        acl.grant(ANN, BOB, read, true);
        for (by, to) in [(BOB, ANN), (BOB, BOB), (ANN, ANN)] {
            assert!(acl.is_circle(by, to, read, own), "{by:?} {to:?}");
        }
        assert!(!acl.is_circle(ANN, BOB, read, own));
        assert!(!acl.is_circle(BOB, EVE, read, own));
        // Bob has it from somebody else too.
        acl.grant(own, BOB, read, true);
        assert!(!acl.is_circle(BOB, ANN, read, own));
        assert!(acl.is_circle(BOB, BOB, read, own));
    }

    #[test]
    fn rights_come_before_the_definition() {
        let definition: Arc<[u8]> = encode_row(&[Value::Int(2)]);
        let none = Access::default();
        assert_eq!(none.encode(definition.clone()), definition);
        assert_eq!(Access::decode(&definition), Some((none, &*definition)));
        let mut some = Access::of(ANN);
        let mut acl = Acl::first(Kind::Table, ANN);
        acl.grant(ANN, BOB, Rights::SELECT, true);
        some.acl = Some(acl.clone());
        some.columns = [(2, acl)].into();
        for access in [Access::of(BOB), some] {
            let bytes = access.encode(definition.clone());
            assert_eq!(Access::decode(&bytes), Some((access, &*definition)));
            for len in 0..bytes.len() - definition.len() {
                assert_eq!(Access::decode(&bytes[..len]), None, "{len}");
            }
        }
    }

    #[test]
    fn rights_from_before_there_were_other_schemas_can_be_read() {
        let (owner, other) = (Role(3), Role(4));
        let mut acl = Acl::default();
        acl.grant(owner, other, Rights::SELECT, false);
        let mut schema = Access::of(owner);
        schema.acl = Some(acl.clone());
        let mut old = vec![Value::Int(Common::VERSION)];
        schema.push(&mut old);
        Access::default().push(&mut old);
        old.push(Value::Int(2));
        for in_public in [false, true] {
            old.extend([Value::Int(3), Value::Bool(in_public)]);
            old.push(Value::Int(Kind::Table as i64));
            acl.encode(&mut old);
        }
        let key = |schema| (owner, schema, Kind::Table);
        let expected = Common {
            schema: Some(schema),
            defaults: [
                (key(None), acl.clone()),
                (key(Some(super::super::system::PUBLIC)), acl),
            ]
            .into(),
            ..Common::default()
        };
        assert_eq!(Common::decode(&encode_row(&old)).as_ref(), Some(&expected));
        assert_eq!(Common::decode(&expected.encode()), Some(expected));
    }
}
