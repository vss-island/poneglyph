//! The functions of Postgres that say something about tables, types and the like.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{Constraint, Listed, OWNER, System, TYPES, quoted, with_schema};
use crate::sql::USER;
use crate::sql::advisory::LockFunction;
use crate::sql::catalog::Catalog;
use crate::sql::enums::Id;
use crate::sql::error::{SqlError, code};
use crate::sql::name::{Name, is_temporary};
use crate::sql::rights::Role;
use crate::sql::schema::no_schema;
use crate::sql::sequence::{Numbers, Sequence};
use crate::sql::user::no_user;
use crate::sql::value::Value;

/// What Postgres calls the encoding.
pub(super) const UTF8: i64 = 6;

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum CatalogFunction {
    /// The name of a table or an index with this oid.
    RelationName,
    /// The oid of a table or an index with this name.
    Relation,
    /// The same, but null if there is none. `to_regclass`
    RelationOrNull,
    /// `current_schema`: the first one on the search path that is there.
    CurrentSchema,
    TypeName,
    TypeNamed,
    /// `to_regtype`
    TypeOrNull,
    SchemaName,
    SchemaNamed,
    RoleTitle,
    RoleNamed,
    /// Whether a table or an index is found without its schema. `pg_table_is_visible`
    IsVisible,
    /// `pg_my_temp_schema`
    OwnTemporary,
    /// `pg_is_other_temp_schema`
    IsOtherTemporary,
    /// The same for a type. `pg_type_is_visible`
    TypeIsVisible,
    /// `pg_get_indexdef`, also with the number of a column.
    IndexDefinition,
    /// `pg_get_constraintdef`
    ConstraintDefinition,
    /// `pg_get_viewdef`
    ViewDefinition,
    /// `obj_description`, with or without the name of a system table.
    Comment,
    /// `col_description`
    CommentOnColumn,
    /// `format_type`
    FormatType,
    /// `pg_get_userbyid`
    RoleName,
    /// `pg_encoding_to_char`
    EncodingName,
    /// `pg_size_pretty`
    PrettySize,
    /// `pg_get_serial_sequence`
    SequenceOf,
    /// `nextval`
    NextNumber,
    /// `setval`
    SetNumber,
    /// `currval`, and `lastval` without an argument.
    LastNumber,
    /// `current_user`
    CurrentUser,
    /// The one that has connected, whatever `SET ROLE` says.
    SessionUser,
    /// `has_table_privilege` and similar. The first argument is a user.
    HasPrivilege(Privilege),
    /// `current_setting`
    Setting,
    /// `set_config`
    SetSetting,
    /// `pg_sleep`
    Sleep,
    /// `pg_advisory_lock` and the like, with one number or two.
    Lock(LockFunction),
    /// `pg_notify`
    Notify,
    /// All channels that the client listens to, for `pg_listening_channels`.
    Channels,
    /// `pg_advisory_unlock_all`
    UnlockAll,
    /// `pg_table_size` and the like.
    Size(SizeOf),
    /// `pg_backend_pid`
    ClientNumber,
    /// `pg_cancel_backend`
    Cancel,
    /// `pg_terminate_backend`
    Terminate,
    /// `regproc` as a text, and a text as `regproc`. No function has an oid here.
    FunctionName,
    FunctionNamed,
    /// `acldefault`
    DefaultPrivileges,
    /// `current_schemas`
    Schemas,
    /// `pg_export_snapshot`
    ExportSnapshot,
    /// What a sequence has in the column with this number, as the only item of an array.
    SequenceColumn,
}

/// What `pg_table_size` and the like count.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum SizeOf {
    /// A table without its indexes, or an index.
    Relation,
    Indexes,
    /// A table with its indexes.
    Everything,
    Database,
}

/// What a user can have the right to use.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum Privilege {
    Table,
    AnyColumn,
    Column,
    Sequence,
    Schema,
    Database,
    /// To be another user.
    Role,
}

impl Privilege {
    /// What `name` is about, if it is such a function.
    pub fn of_function(name: &str) -> Option<Self> {
        Some(match name {
            "has_table_privilege" => Self::Table,
            "has_any_column_privilege" => Self::AnyColumn,
            "has_column_privilege" => Self::Column,
            "has_sequence_privilege" => Self::Sequence,
            "has_schema_privilege" => Self::Schema,
            "has_database_privilege" => Self::Database,
            "pg_has_role" => Self::Role,
            _ => return None,
        })
    }

    /// The names of what one can do with it.
    pub(super) fn names(self) -> &'static [&'static str] {
        match self {
            Self::Table => &[
                "select",
                "insert",
                "update",
                "delete",
                "truncate",
                "references",
                "trigger",
            ],
            Self::AnyColumn | Self::Column => &["select", "insert", "update", "references"],
            Self::Sequence => &["usage", "select", "update"],
            Self::Schema => &["create", "usage"],
            Self::Database => &["create", "connect", "temporary", "temp"],
            Self::Role => &["usage", "member", "set"],
        }
    }
}

/// What such a function knows. It is filled in before a query runs, and never sent to a shard.
#[derive(Clone, Debug, Default)]
pub(crate) enum Known {
    #[default]
    Nothing,
    System(Result<Arc<System>, SqlError>),
    /// For those about the connection, such as the numbers that it has got from sequences.
    Numbers(Arc<Numbers>, Arc<Catalog>),
    /// The user of the connection.
    User(Arc<str>),
}

/// Expressions are equal if they compute the same.
impl PartialEq for Known {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl CatalogFunction {
    /// Whether it needs [`Known::Numbers`].
    pub fn is_about_session(self) -> bool {
        matches!(
            self,
            Self::NextNumber
                | Self::SetNumber
                | Self::LastNumber
                | Self::ClientNumber
                | Self::SequenceColumn
                | Self::ExportSnapshot
                | Self::Size(_)
                | Self::Notify
                | Self::Channels
        ) || self.is_about_locks()
            || self.is_about_settings()
            || self.is_about_clients()
    }

    fn is_about_settings(self) -> bool {
        matches!(self, Self::Setting | Self::SetSetting | Self::Schemas)
    }

    fn is_about_locks(self) -> bool {
        matches!(self, Self::Lock(_) | Self::UnlockAll)
    }

    fn is_about_clients(self) -> bool {
        matches!(self, Self::Sleep | Self::Cancel | Self::Terminate)
    }

    /// Whether it needs [`Known::System`].
    pub fn needs_tables(self) -> bool {
        !self.is_about_session() && !self.is_user()
    }

    /// Whether it is only the name of a role.
    pub fn is_user(self) -> bool {
        matches!(self, Self::CurrentUser | Self::SessionUser)
    }

    /// Whether it changes something, so that each call counts.
    pub fn has_effect(self) -> bool {
        matches!(
            self,
            Self::NextNumber | Self::SetNumber | Self::SetSetting | Self::Notify
        ) || self.is_about_locks()
            || self.is_about_clients()
    }

    pub fn call(self, known: &Known, args: &[Value]) -> Result<Value, SqlError> {
        // Only these can do without their last argument.
        let takes_null = [Self::FormatType, Self::SetSetting, Self::Notify].contains(&self);
        if !takes_null && args.iter().any(Value::is_null) {
            return Ok(Value::Null);
        }
        let text = |text: String| Ok(Value::Text(text));
        let number = |oid: &i64| text(oid.to_string());
        let unknown = || {
            let what = "a function that looks at the system tables or sequences in this place";
            SqlError::unsupported(what)
        };
        let system = || match known {
            Known::System(Ok(system)) => Ok(system),
            Known::System(Err(e)) => Err(e.clone()),
            _ => Err(unknown()),
        };
        // Those of Postgres are known without the tables.
        let title = |oid: i64| match type_title(oid) {
            None if oid >= Id::FIRST_OID.into() => Ok(system()?.type_title(oid)),
            title => Ok::<_, SqlError>(title),
        };
        let oid_of = |name: &str| match type_oid(name) {
            None => Ok(system()?.type_oid(name)),
            oid => Ok::<_, SqlError>(oid),
        };
        if self.is_about_session() {
            return match known {
                Known::Numbers(numbers, catalog) => numbers.call(self, catalog, args),
                _ => Err(unknown()),
            };
        }
        if self.is_user() {
            return match known {
                Known::User(name) => text(name.to_string()),
                _ => Err(unknown()),
            };
        }
        match (self, args) {
            // This is how Postgres shows that there is nothing.
            (
                Self::RelationName
                | Self::TypeName
                | Self::SchemaName
                | Self::FunctionName
                | Self::RoleTitle,
                [Value::Int(0)],
            ) => text("-".into()),
            (Self::FunctionName, [Value::Int(oid)]) => number(oid),
            (Self::FunctionNamed, [Value::Text(name)]) => {
                let message = || format!("function \"{name}\" does not exist");
                let oid = oid_in(name);
                let oid = oid.ok_or_else(|| SqlError::new(code::NO_FUNCTION, message()))?;
                Ok(Value::Int(oid))
            }
            (Self::DefaultPrivileges, [Value::Text(kind), Value::Int(owner)]) => {
                let owner = quoted(&system()?.users.name_of(Role::with_oid(*owner)));
                default_privileges(kind, &owner)
            }
            (Self::RelationName, [Value::Int(oid)]) => match system()?.relations.get(oid) {
                Some(listed) => text(system()?.shown_name(listed)),
                None => number(oid),
            },
            (Self::Relation | Self::RelationOrNull, [Value::Text(name)]) => {
                if let Some(oid) = oid_in(name) {
                    return Ok(Value::Int(oid));
                }
                match system()?.find(name) {
                    Ok(Some(oid)) => Ok(Value::Int(oid)),
                    _ if self == Self::RelationOrNull => Ok(Value::Null),
                    Ok(None) => Err(no_table(name)),
                    Err(e) => Err(e),
                }
            }
            (Self::TypeName, [Value::Int(oid)]) => match title(*oid)? {
                Some(title) => text(title),
                None => number(oid),
            },
            (Self::TypeOrNull, [Value::Text(name)]) => {
                let found = match oid_in(name) {
                    Some(oid) => Some(oid),
                    None => oid_of(name.trim())?,
                };
                Ok(found.map_or(Value::Null, Value::Int))
            }
            (Self::TypeNamed, [Value::Text(name)]) => {
                if let Some(oid) = oid_in(name) {
                    return Ok(Value::Int(oid));
                }
                let found = oid_of(name.trim())?;
                let message = || format!("type \"{name}\" does not exist");
                let found = found.ok_or_else(|| SqlError::new(code::NO_SETTING, message()));
                Ok(Value::Int(found?))
            }
            (Self::SchemaName, [Value::Int(oid)]) => {
                let all = system()?.schemas_by_oid();
                match all.into_iter().find(|(_, schema)| schema.oid == *oid) {
                    Some((name, _)) => text(quoted(name)),
                    None => number(oid),
                }
            }
            (Self::SchemaNamed, [Value::Text(name)]) => {
                if let Some(oid) = oid_in(name) {
                    return Ok(Value::Int(oid));
                }
                let parts = split_names(name).unwrap_or_default();
                let [name] = &parts[..] else {
                    return Err(SqlError::new(code::INVALID_NAME, "invalid name syntax"));
                };
                let found = system()?.schemas.get(name);
                Ok(Value::Int(found.ok_or_else(|| no_schema(name))?.oid))
            }
            (Self::RoleTitle, [Value::Int(oid)]) => {
                let users = &system()?.users;
                let found = users.roles().find(|(role, _)| role.oid() == *oid);
                match found {
                    Some((_, name)) => text(quoted(name)),
                    None => number(oid),
                }
            }
            (Self::RoleNamed, [Value::Text(name)]) => {
                if let Some(oid) = oid_in(name) {
                    return Ok(Value::Int(oid));
                }
                let parts = split_names(name).unwrap_or_default();
                let [name] = &parts[..] else {
                    return Err(SqlError::new(code::INVALID_NAME, "invalid name syntax"));
                };
                let role = system()?.users.role(name).ok_or_else(|| no_user(name))?;
                Ok(Value::Int(role.oid()))
            }
            (Self::IsVisible, [Value::Int(oid)]) => {
                let listed = system()?.relations.get(oid);
                let is_visible = |l| system().map(|system| system.is_visible(l));
                Ok(match listed {
                    Some(listed) => Value::Bool(is_visible(listed)?),
                    None => Value::Null,
                })
            }
            (Self::OwnTemporary, []) => {
                let system = system()?;
                let own = system.path.temporary();
                Ok(Value::Int(own.map_or(0, |own| system.schema_oid(own))))
            }
            (Self::IsOtherTemporary, [Value::Int(oid)]) => {
                let system = system()?;
                let mut all = system.schemas.iter();
                let is_other =
                    |name: &str| is_temporary(name) && !system.path.is_own_temporary(name);
                Ok(Value::Bool(
                    all.any(|(name, area)| area.oid == *oid && is_other(name)),
                ))
            }
            (Self::TypeIsVisible, [Value::Int(oid)]) => {
                if TYPES.iter().any(|ty| [ty.oid, ty.array].contains(oid)) {
                    return Ok(Value::Bool(true));
                }
                let system = system()?;
                let ty = u32::try_from(*oid)
                    .ok()
                    .and_then(|oid| system.types.with_oid(oid));
                let name = ty.and_then(|ty| {
                    let of = ty.element().unwrap_or(ty).enumeration()?;
                    let array = if ty.element().is_some() { "_" } else { "" };
                    Some(format!("{array}{}", of.definition().name.plain()))
                });
                Ok(name.map_or(Value::Null, |name| {
                    Value::Bool(system.type_oid(&quoted(&name)) == Some(*oid))
                }))
            }
            (Self::IndexDefinition, [Value::Int(oid), rest @ ..]) => {
                let Some(index) = system()?.index(*oid) else {
                    return Ok(Value::Null);
                };
                let column = match rest {
                    [Value::Int(n), ..] => usize::try_from(*n).unwrap_or(usize::MAX),
                    _ => 0,
                };
                if column == 0 {
                    let is_pretty = matches!(rest, [_, Value::Bool(true)]);
                    let table = &index.table.name;
                    let table = match is_pretty {
                        true => system()?.shown(table),
                        false => with_schema(table),
                    };
                    return text(index.definition(system()?, &table));
                }
                let column = index.columns.get(column - 1);
                let system = system()?;
                text(column.map_or(String::new(), |c| system.names_of(&index.table, &[*c])))
            }
            (Self::ConstraintDefinition, [Value::Int(oid), ..]) => {
                match system()?.constraints.get(oid) {
                    Some(constraint) => text(system()?.constraint_sql(constraint)),
                    None => Ok(Value::Null),
                }
            }
            (Self::ViewDefinition, [Value::Int(oid), ..]) => match system()?.relations.get(oid) {
                Some(Listed::View(view)) => text(system()?.definition(view)),
                _ => Ok(Value::Null),
            },
            (Self::Comment, [Value::Int(oid), kind @ ..]) => {
                let kind = match kind {
                    [Value::Text(kind)] => Some(&**kind),
                    _ => None,
                };
                let found = system()?.comment(kind, *oid, 0);
                Ok(found.cloned().map_or(Value::Null, Value::Text))
            }
            (Self::CommentOnColumn, [Value::Int(oid), Value::Int(column)]) => {
                let column = usize::try_from(*column).ok();
                let system = system()?;
                let found = column.and_then(|c| system.comment(Some("pg_class"), *oid, c));
                Ok(found.cloned().map_or(Value::Null, Value::Text))
            }
            (Self::FormatType, [Value::Null, ..]) => Ok(Value::Null),
            (Self::FormatType, [Value::Int(oid), modifier])
                if let Some(ty) = TYPES.iter().find(|ty| ty.array == *oid && *oid != 0) =>
            {
                // The modifier is for the items.
                let args = [Value::Int(ty.oid), modifier.clone()];
                match self.call(known, &args)? {
                    Value::Text(name) => text(name + "[]"),
                    other => Ok(other),
                }
            }
            (Self::FormatType, [Value::Int(oid), _]) if *oid >= Id::FIRST_OID.into() => {
                text(title(*oid)?.unwrap_or_else(|| "???".into()))
            }
            // Without a length, `character` would be one with 1.
            (Self::FormatType, [Value::Int(1042), Value::Int(-1)]) => text("bpchar".into()),
            (Self::FormatType, [Value::Int(oid), modifier]) => {
                let limit = match (oid, modifier) {
                    (1042 | 1043, Value::Int(n)) if *n >= 4 => format!("({})", n - 4),
                    (1700, Value::Int(n)) if *n >= 4 => {
                        let n = n - 4;
                        format!("({},{})", n >> 16, n & 0x7ff)
                    }
                    (1083 | 1114 | 1184, Value::Int(n)) if *n >= 0 => format!("({n})"),
                    (1186, Value::Int(n)) if *n >= 0 && n & 0xffff <= 6 => {
                        format!("({})", n & 0xffff)
                    }
                    _ => String::new(),
                };
                text(match title(*oid)? {
                    _ if *oid == 0 => "-".into(),
                    // As in `timestamp(3) without time zone`.
                    Some(title) => match title.split_once(' ') {
                        Some((name, zone)) if zone.ends_with("time zone") => {
                            format!("{name}{limit} {zone}")
                        }
                        _ => title + &limit,
                    },
                    None => "???".into(),
                })
            }
            (Self::RoleName, [Value::Int(OWNER)]) => text(USER.into()),
            (Self::RoleName, [Value::Int(oid)]) => {
                let name = system()?.users.known_name(Role::with_oid(*oid));
                text(name.map_or_else(|| format!("unknown (OID={oid})"), Into::into))
            }
            (Self::CurrentSchema, []) => match system()?.path.named().next() {
                Some(schema) => text(schema.into()),
                None => Ok(Value::Null),
            },
            (Self::EncodingName, [Value::Int(UTF8)]) => text("UTF8".into()),
            (Self::EncodingName, [Value::Int(_)]) => text(String::new()),
            (Self::SequenceOf, [Value::Text(table), Value::Text(column)]) => {
                match system()?.sequence_of(table, column)? {
                    Some(sequence) => text(with_schema(&sequence.name)),
                    None => Ok(Value::Null),
                }
            }
            (Self::PrettySize, [Value::Int(size)]) => text(pretty_size(*size)),
            (Self::HasPrivilege(what), args) => {
                let (privilege, args) = args.split_last().expect("it has some");
                let Value::Text(privilege) = privilege else {
                    unreachable!("a privilege {privilege:?}");
                };
                system()?.has_privilege(what, args, privilege)
            }
            (function, args) => unreachable!("{function:?} of {args:?}"),
        }
    }
}

impl System {
    /// Whether it is found without its schema.
    fn is_visible(&self, listed: &Listed) -> bool {
        let name = Name::new(listed.schema(), listed.name());
        self.find_visible(listed.name()) == self.names.get(&name).copied()
    }

    /// The name as Postgres shows it, with the schema if it is needed.
    fn shown_name(&self, listed: &Listed) -> String {
        self.shown(&Name::new(listed.schema(), listed.name()))
    }

    /// How a type is written in SQL.
    fn type_title(&self, oid: i64) -> Option<String> {
        let made = || {
            let ty = self.types.with_oid(u32::try_from(oid).ok()?)?;
            let is_array = if ty.element().is_some() { "[]" } else { "" };
            Some(self.shown_type(ty.enumeration()?) + is_array)
        };
        type_title(oid).or_else(made)
    }

    /// The oid of a type by its name in Postgres or in SQL.
    fn type_oid(&self, name: &str) -> Option<i64> {
        let made = || {
            let (own, is_array) = match name.strip_suffix("[]") {
                Some(own) => (own, true),
                None => (name, false),
            };
            let parts = split_names(own)?;
            let (own, schemas) = parts.split_last()?;
            let schema = match schemas {
                [] => None,
                [schema] => Some(schema.as_str()),
                _ => return None,
            };
            let (made, is_listed_array) = self.types.find_listed(schema, own)?;
            if is_array && is_listed_array {
                return None;
            }
            Some(i64::from(made.ty.id().oid()) + i64::from(is_array || is_listed_array))
        };
        type_oid(name).or_else(made)
    }

    /// The oid of a table or an index by its name as in SQL, such as `public."Orders"`.
    fn find(&self, name: &str) -> Result<Option<i64>, SqlError> {
        let invalid = || SqlError::new("42602", "invalid name syntax");
        let mut parts = split_names(name).ok_or_else(invalid)?;
        let table = parts.pop().ok_or_else(invalid)?;
        match &parts[..] {
            [] => Ok(self.find_visible(&table)),
            [schema] => Ok(self
                .names
                .get(&Name::new(self.path.meant(schema), &table))
                .copied()),
            _ => Err(SqlError::unsupported(format!("the name {name}"))),
        }
    }

    /// The sequence of a column. The table is named as in SQL.
    fn sequence_of(&self, table: &str, column: &str) -> Result<Option<&Arc<Sequence>>, SqlError> {
        let oid = self.find(table)?;
        let oid = oid.ok_or_else(|| no_table(table))?;
        let columns = match self.relations.get(&oid) {
            Some(Listed::Table(table)) => &table.columns,
            Some(Listed::Schema(table)) => table.shown_columns(),
            _ => {
                let message = format!("\"{table}\" is not a table");
                return Err(SqlError::new(code::WRONG_OBJECT, message));
            }
        };
        let index = columns.iter().position(|c| c.name == column);
        let index = index.ok_or_else(|| {
            let message = format!("column \"{column}\" of relation \"{table}\" does not exist");
            SqlError::new(code::NO_COLUMN, message)
        })?;
        Ok(match self.relations.get(&oid) {
            Some(Listed::Table(table)) => {
                let owned = table.sequences_owned_by(index);
                table.sequence_of(index).or(owned.max_by_key(|s| s.number))
            }
            _ => None,
        })
    }

    /// How a table, an index or a sequence with this oid is called.
    pub fn name_of(&self, oid: i64) -> Option<&str> {
        Some(self.relations.get(&oid)?.name())
    }

    pub(super) fn constraint_sql(&self, constraint: &Constraint) -> String {
        let end = |is_valid| if is_valid { "" } else { " NOT VALID" };
        match constraint {
            Constraint::Key(index) => match self.index(*index) {
                Some(index) => {
                    let kind = match index.is_primary {
                        true => "PRIMARY KEY",
                        false => "UNIQUE",
                    };
                    format!("{kind} ({})", self.names_of(&index.table, &index.columns))
                }
                None => String::new(),
            },
            Constraint::Check(_, check) => {
                format!(
                    "CHECK ({}){}",
                    self.expression(&check.sql),
                    end(check.is_valid)
                )
            }
            Constraint::Reference(table, reference) => {
                let key = self.table(&reference.table);
                let key =
                    key.map(|(_, table)| self.names_of(table, reference.referred_columns(table)));
                let actions = [
                    ("UPDATE", reference.on_update),
                    ("DELETE", reference.on_delete),
                ];
                let actions = actions
                    .into_iter()
                    .filter_map(|(event, action)| Some(format!(" ON {event} {}", action.sql()?)));
                let actions: String = actions.collect();
                format!(
                    "FOREIGN KEY ({}) REFERENCES {}({}){actions}{}{}",
                    self.names_of(table, &reference.columns),
                    self.shown(&reference.table),
                    key.unwrap_or_default(),
                    reference.deferral.sql(),
                    end(reference.is_valid)
                )
            }
        }
    }
}

/// The name is as somebody wrote it.
fn no_table(name: &str) -> SqlError {
    let message = format!("relation \"{name}\" does not exist");
    SqlError::new(code::NO_TABLE, message)
}

/// Who may do what with a new object of this kind, as in `pg_class.relacl`. Each letter is a privilege.
fn default_privileges(kind: &str, owner: &str) -> Result<Value, SqlError> {
    let (everybody, own) = match kind {
        "c" => return Ok(Value::Array(Vec::new().into())),
        "r" => ("", "arwdDxt"),
        "s" => ("", "rwU"),
        "d" => ("Tc", "CTc"),
        "f" => ("X", "X"),
        "l" | "T" => ("U", "U"),
        "L" => ("", "rw"),
        "n" => ("", "UC"),
        "t" => ("", "C"),
        "F" | "S" => ("", "U"),
        "p" => ("", "sA"),
        _ => {
            let message = format!("unrecognized object type abbreviation: {kind}");
            return Err(SqlError::new("XX000", message));
        }
    };
    let everybody = (!everybody.is_empty()).then(|| format!("={everybody}/{owner}"));
    let all = everybody
        .into_iter()
        .chain([format!("{owner}={own}/{owner}")]);
    Ok(Value::Array(all.map(Value::Text).collect()))
}

/// An oid that is written where a name could be.
fn oid_in(text: &str) -> Option<i64> {
    if text == "-" {
        return Some(0);
    }
    let is_number = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    let number = is_number.then(|| text.parse::<u32>().ok());
    number.flatten().map(i64::from)
}

/// The parts of a name such as `public."Orders"`. `None` if it can't be one.
pub(crate) fn split_names(text: &str) -> Option<Vec<String>> {
    let mut parts = Vec::new();
    let mut rest = text.trim();
    loop {
        let mut name = String::new();
        if let Some(quoted) = rest.strip_prefix('"') {
            rest = quoted;
            loop {
                let (part, after) = rest.split_once('"')?;
                name.push_str(part);
                rest = after;
                match rest.strip_prefix('"') {
                    Some(after) => {
                        name.push('"');
                        rest = after;
                    }
                    None => break,
                }
            }
        } else {
            let end = rest.find(|c: char| c == '.' || c.is_whitespace());
            let (part, after) = rest.split_at(end.unwrap_or(rest.len()));
            name = part.to_lowercase();
            rest = after;
        }
        if name.is_empty() {
            return None;
        }
        parts.push(name);
        rest = rest.trim_start();
        if rest.is_empty() {
            return Some(parts);
        }
        rest = rest.strip_prefix('.')?.trim_start();
    }
}

/// How a type is written in SQL.
fn type_title(oid: i64) -> Option<String> {
    TYPES.iter().find_map(|ty| match oid {
        _ if ty.oid == oid => Some(ty.title.into()),
        _ if ty.array == oid => Some(format!("{}[]", ty.title)),
        _ => None,
    })
}

/// The oid of a type by its name in Postgres or in SQL.
fn type_oid(name: &str) -> Option<i64> {
    // In quotes, it can only be the name that it has in Postgres.
    if name.contains('"') && TYPES.iter().all(|ty| ty.title != name) {
        let parts = split_names(name)?;
        let (own, schemas) = parts.split_last()?;
        let ty = TYPES.iter().find(|ty| ty.name == own)?;
        return (schemas.is_empty() || schemas == ["pg_catalog"]).then_some(ty.oid);
    }
    let name = name.strip_prefix("pg_catalog.").unwrap_or(name);
    let (own, is_array) = match (name.strip_suffix("[]"), name.strip_prefix('_')) {
        (Some(element), _) | (None, Some(element)) => (element, true),
        _ => (name, false),
    };
    let own = own.to_lowercase();
    let own = match own.as_str() {
        "int" => "integer",
        "decimal" => "numeric",
        "char" => "character",
        own => own,
    };
    let ty = TYPES.iter().find(|ty| ty.name == own || ty.title == own)?;
    Some(if is_array { ty.array } else { ty.oid })
}

/// As `pg_size_pretty` writes a number of bytes.
fn pretty_size(size: i64) -> String {
    let mut size = i128::from(size);
    let units = ["bytes", "kB", "MB", "GB", "TB", "PB"];
    for (index, unit) in units.iter().enumerate() {
        // Up to here, sizes are counted in halves, so that they can be rounded.
        let limit = if index == 0 { 10 * 1024 } else { 20 * 1024 };
        if size.abs() < limit - i128::from(index > 0) || index == units.len() - 1 {
            if index > 0 {
                size = (size + size.signum()) / 2;
            }
            return format!("{size} {unit}");
        }
        size /= if index == 0 { 512 } else { 1024 };
    }
    unreachable!("the last unit has no limit")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_split_like_in_sql() {
        let split = |text| split_names(text).map(|names| names.join("|"));
        for (text, expected) in [
            ("a", "a"),
            (" A.b ", "a|b"),
            ("\"A.b\" . c", "A.b|c"),
            ("\"a\"\"b\"", "a\"b"),
        ] {
            assert_eq!(split(text).as_deref(), Some(expected), "{text}");
        }
        for text in ["", " ", "a.", ".a", "a b", "\"a", "\"\"", "a..b", "\"a\"b"] {
            assert_eq!(split(text), None, "{text}");
        }
    }

    /// As in Postgres 16.
    #[test]
    fn sizes_are_rounded() {
        for (size, expected) in [
            (0, "0 bytes"),
            (10_239, "10239 bytes"),
            (10_240, "10 kB"),
            (-10_240, "-10 kB"),
            (10_485_247, "10239 kB"),
            (10_485_248, "10 MB"),
            (i64::MAX, "8192 PB"),
            (i64::MIN, "-8192 PB"),
        ] {
            assert_eq!(pretty_size(size), expected, "{size}");
        }
    }
}
