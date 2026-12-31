//! What the system tables and functions such as `has_table_privilege` say about roles, owners and rights.

use std::collections::BTreeSet;

use super::functions::Privilege;
use super::information::yes;
use super::{DATABASE, Listed, SchemaTable, System, text};
use crate::sql::actor::Actor;
use crate::sql::catalog::DATABASE_NAME;
use crate::sql::error::{SqlError, code};
use crate::sql::rights::{Access, Acl, Kind, Rights, Role};
use crate::sql::user::{Flags, Membership, Via, no_user};
use crate::sql::value::Value;

/// One of the things that a list such as `SELECT, INSERT WITH GRANT OPTION` asks for.
struct Asked {
    name: String,
    /// Whether it is about giving it to others.
    option: bool,
}

impl Privilege {
    /// Reads a list of privileges. Fails if there is one that doesn't exist.
    fn read(self, list: &str) -> Result<Vec<Asked>, SqlError> {
        let mut found = Vec::new();
        for asked in list.split(',') {
            let asked = asked.trim();
            let lower = asked.to_ascii_lowercase();
            let mut endings = vec![" with grant option"];
            if self == Self::Role {
                endings.push(" with admin option");
            }
            let bare = endings.iter().find_map(|ending| lower.strip_suffix(ending));
            let name = bare.unwrap_or(&lower);
            if !self.names().contains(&name) {
                let message = format!("unrecognized privilege type: \"{asked}\"");
                return Err(SqlError::new(code::INVALID_PARAMETER, message));
            }
            found.push(Asked {
                name: name.to_ascii_uppercase(),
                option: bare.is_some(),
            });
        }
        Ok(found)
    }
}

impl Listed {
    /// Whose it is, and what others may do with it. `None` for a table of the system.
    pub(super) fn access(&self) -> Option<&Access> {
        match self {
            Self::Table(table) => Some(&table.about.access),
            Self::View(view) => Some(&view.new.about.access),
            Self::Sequence(sequence) => Some(&sequence.about.access),
            Self::Index(index) => Some(&index.table.about.access),
            Self::Schema(_) => None,
        }
    }

    fn kind(&self) -> Kind {
        match self {
            Self::Sequence(_) => Kind::Sequence,
            _ => Kind::Table,
        }
    }

    pub(super) fn owner(&self) -> Value {
        let owner = self.access().map_or(Role::FIRST, |access| access.owner);
        Value::Int(owner.oid())
    }
}

/// Whether one of these is given by an entry like `acl`.
fn has(asked: &[Asked], acl: &Acl, owner: Option<Role>, roles: &BTreeSet<Role>) -> bool {
    let rights = acl.rights_of(roles);
    let options = acl.options_for(roles);
    let is_owner = owner.is_some_and(|owner| roles.contains(&owner));
    asked.iter().any(|asked| {
        let right = Rights::named(&asked.name).unwrap_or(Rights::NONE);
        match asked.option {
            true => is_owner || options.has(right),
            false => rights.has(right),
        }
    })
}

impl System {
    pub(super) fn owner_name(&self, access: &Access) -> String {
        self.users.name_of(access.owner)
    }

    /// As `relacl` and the like show it. Null as long as nobody has said anything.
    pub(super) fn acl(&self, acl: Option<&Acl>) -> Value {
        let Some(acl) = acl else {
            return Value::Null;
        };
        let name = |role| {
            let name = self.users.name_of(role);
            let is_plain = |c: char| c.is_alphanumeric() || c == '_';
            match name.chars().all(is_plain) {
                true => name,
                false => format!("\"{}\"", name.replace('"', "\"\"")),
            }
        };
        Value::Array(acl.show(name).into_iter().map(Value::Text).collect())
    }

    /// The rows of the tables about roles. `None` if it is another one.
    pub(super) fn role_rows(&self, table: &SchemaTable) -> Option<Vec<Vec<Value>>> {
        let flag = |flags: Flags, flag| Value::Bool(flags.has(flag));
        let all = self.users.roles();
        Some(match table.name {
            "pg_roles" => {
                let rows = all.map(|(role, name)| {
                    let flags = match role {
                        Role::OWNER_OF_DATABASE => Flags::INHERIT,
                        role => self.users.flags(role),
                    };
                    table.row([
                        ("oid", Value::Int(role.oid())),
                        ("rolname", text(name)),
                        ("rolsuper", flag(flags, Flags::SUPERUSER)),
                        ("rolinherit", flag(flags, Flags::INHERIT)),
                        ("rolcreaterole", flag(flags, Flags::CREATE_ROLE)),
                        ("rolcreatedb", flag(flags, Flags::CREATE_DATABASE)),
                        ("rolcanlogin", flag(flags, Flags::LOGIN)),
                        ("rolreplication", flag(flags, Flags::REPLICATION)),
                        ("rolconnlimit", Value::Int(-1)),
                        ("rolpassword", text("********")),
                        ("rolbypassrls", flag(flags, Flags::BYPASS_RLS)),
                    ])
                });
                rows.collect()
            }
            "pg_user" => {
                let users = all.map(|(role, name)| (role, name, self.users.flags(role)));
                let users = users.filter(|(_, _, flags)| flags.has(Flags::LOGIN));
                let rows = users.map(|(role, name, flags)| {
                    table.row([
                        ("usename", text(name)),
                        ("usesysid", Value::Int(role.oid())),
                        ("usecreatedb", flag(flags, Flags::CREATE_DATABASE)),
                        ("usesuper", flag(flags, Flags::SUPERUSER)),
                        ("userepl", flag(flags, Flags::REPLICATION)),
                        ("usebypassrls", flag(flags, Flags::BYPASS_RLS)),
                        ("passwd", text("********")),
                    ])
                });
                rows.collect()
            }
            "pg_group" => {
                let groups = all.filter(|(role, _)| !self.users.flags(*role).has(Flags::LOGIN));
                let rows = groups.map(|(role, name)| {
                    let members = self.memberships().filter(|(_, group)| group.of == role);
                    let members: BTreeSet<_> = members.map(|(member, _)| member.oid()).collect();
                    let members = members.into_iter().map(Value::Int).collect();
                    table.row([
                        ("groname", text(name)),
                        ("grosysid", Value::Int(role.oid())),
                        ("grolist", Value::Array(members)),
                    ])
                });
                rows.collect()
            }
            "pg_auth_members" => {
                let rows = self
                    .memberships()
                    .enumerate()
                    .map(|(index, (member, group))| {
                        table.row([
                            // Nobody refers to it.
                            ("oid", Value::Int(super::FIRST_OID - 1 - index as i64)),
                            ("roleid", Value::Int(group.of.oid())),
                            ("member", Value::Int(member.oid())),
                            ("grantor", Value::Int(group.by.oid())),
                            ("admin_option", Value::Bool(group.is_admin)),
                            ("inherit_option", Value::Bool(group.inherits)),
                            ("set_option", Value::Bool(group.can_set)),
                        ])
                    });
                rows.collect()
            }
            "pg_default_acl" => {
                let defaults = self.common.defaults.iter().enumerate();
                let rows = defaults.map(|(index, ((role, schema, kind), acl))| {
                    table.row([
                        ("oid", Value::Int(super::FIRST_OID - 1 - index as i64)),
                        ("defaclrole", Value::Int(role.oid())),
                        ("defaclnamespace", Value::Int(schema.unwrap_or(0))),
                        (
                            "defaclobjtype",
                            text(match kind {
                                Kind::Table => "r",
                                Kind::Sequence => "S",
                                Kind::Type => "T",
                                _ => "n",
                            }),
                        ),
                        ("defaclacl", self.acl(Some(acl))),
                    ])
                });
                rows.collect()
            }
            _ => return None,
        })
    }

    /// Who is a member, and of what.
    fn memberships(&self) -> impl Iterator<Item = (Role, &Membership)> {
        self.users.roles().flat_map(|(role, name)| {
            let groups = self.users.get(name).map(|user| &user.groups[..]);
            let groups = groups.unwrap_or_default().iter();
            groups.map(move |group| (role, group))
        })
    }

    /// Whether a user has a right. It is null for the number of something that isn't there.
    pub(super) fn has_privilege(
        &self,
        what: Privilege,
        args: &[Value],
        privilege: &str,
    ) -> Result<Value, SqlError> {
        let role_of = |role: &Value| match role {
            Value::Text(name) => self.users.role(name).ok_or_else(|| no_user(name)),
            Value::Int(oid) => Ok(Role::with_oid(*oid)),
            other => unreachable!("a user {other:?}"),
        };
        let [user, object @ ..] = args else {
            unreachable!("there is always a user");
        };
        // It stands for all users, but it isn't one that others can be members of.
        let is_public = what != Privilege::Role
            && (*user == Value::Int(0) || matches!(user, Value::Text(name) if name == "public"));
        let actor = match is_public {
            true => Actor::everybody(),
            false => {
                let role = role_of(user)?;
                Actor::of(&self.users, role, self.users.name_of(role))
            }
        };
        // A wrong one is also an error for something that isn't there.
        let asked = what.read(privilege)?;
        let relation = |oid: &i64| self.relations.get(oid);
        let has = |acl: &Acl, owner| -> Result<bool, SqlError> {
            Ok(actor.is_superuser() || has(&asked, acl, owner, &actor.roles))
        };
        let of = |access: &Access, kind| has(&access.acl(kind), Some(access.owner));
        let of_listed = |listed: &Listed, access: &Access| {
            let acl = match listed {
                // Nobody can give rights on an index, and those on its table don't count.
                Listed::Index(_) => Acl::first(Kind::Table, access.owner),
                _ => access.acl(listed.kind()),
            };
            has(&acl, Some(access.owner))
        };
        // Everybody can read the system tables.
        let of_system = || Acl::for_everybody(Rights::SELECT);
        let column = |listed: &Listed, index: usize| match listed.access() {
            Some(access) => {
                let acl = access.columns.get(&index);
                let acl = acl.filter(|_| !matches!(listed, Listed::Index(_)));
                Ok(of_listed(listed, access)? || has(&acl.cloned().unwrap_or_default(), None)?)
            }
            None => has(&of_system(), None),
        };
        let found = match (what, object) {
            (Privilege::Table, [Value::Int(oid)]) => match relation(oid) {
                Some(listed) => match listed.access() {
                    Some(access) => of_listed(listed, access)?,
                    None => has(&of_system(), None)?,
                },
                None => return Ok(Value::Null),
            },
            (Privilege::AnyColumn, [Value::Int(oid)]) => match relation(oid) {
                Some(listed) => {
                    let columns = 0..listed.columns().len();
                    // A sequence has no columns here.
                    let mut found = match listed.access() {
                        Some(access) => of_listed(listed, access)?,
                        None => has(&of_system(), None)?,
                    };
                    for index in columns {
                        found |= column(listed, index)?;
                    }
                    found
                }
                None => return Ok(Value::Null),
            },
            (Privilege::Sequence, [Value::Int(oid)]) => match relation(oid) {
                Some(Listed::Sequence(sequence)) => of(&sequence.about.access, Kind::Sequence)?,
                Some(other) => {
                    let message = format!("\"{}\" is not a sequence", other.name());
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                }
                None => return Ok(Value::Null),
            },
            (Privilege::Column, [Value::Int(oid), asked]) => {
                let Some(listed) = relation(oid) else {
                    return Ok(Value::Null);
                };
                let index = match asked {
                    Value::Int(n) => usize::try_from(*n).ok().and_then(|n| n.checked_sub(1)),
                    Value::Text(name) => {
                        let index = listed.columns().iter().position(|c| c.name == *name);
                        if index.is_none() {
                            let of = listed.name();
                            let message =
                                format!("column \"{name}\" of relation \"{of}\" does not exist");
                            return Err(SqlError::new(code::NO_COLUMN, message));
                        }
                        index
                    }
                    other => unreachable!("a column {other:?}"),
                };
                match index.filter(|index| *index < listed.columns().len()) {
                    Some(index) => column(listed, index)?,
                    None => return Ok(Value::Null),
                }
            }
            (Privilege::Schema, [Value::Int(oid)]) => {
                match self.schemas.values().find(|schema| schema.oid == *oid) {
                    Some(schema) => match &schema.access {
                        Some(access) => of(access, Kind::Schema)?,
                        None => has(&Acl::for_everybody(Rights::USAGE), None)?,
                    },
                    None => return Ok(Value::Null),
                }
            }
            (Privilege::Database, [Value::Int(DATABASE)]) => {
                of(&self.common.database, Kind::Database)?
            }
            (Privilege::Database, [Value::Int(_)]) => return Ok(Value::Null),
            (Privilege::Database, [Value::Text(name)]) => {
                if name != DATABASE_NAME {
                    let message = format!("database \"{name}\" does not exist");
                    return Err(SqlError::new("3D000", message));
                }
                of(&self.common.database, Kind::Database)?
            }
            (Privilege::Role, [role]) => {
                let role = role_of(role)?;
                let is_in = |via| self.users.roles_of(actor.role, via).contains(&role);
                let mut asked = asked.iter();
                actor.is_superuser()
                    || asked.any(|asked| {
                        if asked.option {
                            let all = self.users.roles_of(actor.role, Via::Any);
                            let mut groups = self.memberships();
                            return groups.any(|(member, group)| {
                                all.contains(&member) && group.of == role && group.is_admin
                            });
                        }
                        is_in(match asked.name.as_str() {
                            "USAGE" => Via::Inherited,
                            "SET" => Via::Set,
                            _ => Via::Any,
                        })
                    })
            }
            (what, object) => unreachable!("{what:?} of {object:?}"),
        };
        Ok(Value::Bool(found))
    }

    /// What `information_schema.table_privileges` and those like it show.
    pub(super) fn table_privileges(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for listed in self.tables_by_name() {
            let Some(access) = listed.access() else {
                continue;
            };
            for (grantee, grantor, right, can_grant) in
                self.grants(&access.acl(Kind::Table), access)
            {
                rows.push(table.information_row(
                    listed.schema(),
                    [
                        ("grantor", text(&grantor)),
                        ("grantee", text(&grantee)),
                        ("table_name", text(listed.name())),
                        ("privilege_type", text(right)),
                        ("is_grantable", yes(can_grant)),
                        ("with_hierarchy", yes(right == "SELECT")),
                    ],
                ));
            }
        }
        rows
    }

    pub(super) fn column_privileges(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for listed in self.tables_by_name() {
            let Some(access) = listed.access() else {
                continue;
            };
            let whole = self.grants(&access.acl(Kind::Table), access);
            for (index, column) in listed.columns().iter().enumerate() {
                if column.is_dropped() {
                    continue;
                }
                let own = access.columns.get(&index).cloned().unwrap_or_default();
                let of_column = |right: &str| Kind::Column.all().names().any(|name| name == right);
                let mut all: Vec<_> = whole.iter().filter(|g| of_column(g.2)).cloned().collect();
                all.extend(self.grants(&own, access));
                all.sort();
                all.dedup();
                for (grantee, grantor, right, can_grant) in all {
                    rows.push(table.information_row(
                        listed.schema(),
                        [
                            ("grantor", text(&grantor)),
                            ("grantee", text(&grantee)),
                            ("table_name", text(listed.name())),
                            ("column_name", text(&column.name)),
                            ("privilege_type", text(right)),
                            ("is_grantable", yes(can_grant)),
                        ],
                    ));
                }
            }
        }
        rows
    }

    /// Each right by itself: who has it, from whom, its name, and whether that one may give it to others.
    fn grants(&self, acl: &Acl, access: &Access) -> Vec<(String, String, &'static str, bool)> {
        let name = |role| match role {
            Role::EVERYBODY => "PUBLIC".into(),
            role => self.users.name_of(role),
        };
        let is_owner = |role| {
            let has = || {
                self.users
                    .roles_of(role, Via::Inherited)
                    .contains(&access.owner)
            };
            role != Role::EVERYBODY && (self.users.is_superuser(role) || has())
        };
        let all = acl.0.iter().flat_map(|grant| {
            let rights = grant.rights.names().map(move |right| (grant, right));
            rights.map(|(grant, right)| {
                let is_option = Rights::named(right).is_some_and(|r| grant.options.has(r));
                let can_grant = is_option || is_owner(grant.to);
                (name(grant.to), name(grant.by), right, can_grant)
            })
        });
        all.collect()
    }

    pub(super) fn applicable_roles(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.memberships().map(|(member, group)| {
            table.row([
                ("grantee", text(&self.users.name_of(member))),
                ("role_name", text(&self.users.name_of(group.of))),
                ("is_grantable", yes(group.is_admin)),
            ])
        });
        rows.collect()
    }
}
