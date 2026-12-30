//! The functions of Postgres that say something about tables, types and the like.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{
    Constraint, DATABASE, Listed, OWNER, PG_CATALOG, PUBLIC, SCHEMAS, System, TYPES, names_of,
    quoted,
};
use crate::sql::USER;
use crate::sql::catalog::{Catalog, DATABASE_NAME};
use crate::sql::enums::Id;
use crate::sql::error::{SqlError, code};
use crate::sql::sequence::{Numbers, Sequence};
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
    TypeName,
    TypeNamed,
    /// `to_regtype`
    TypeOrNull,
    SchemaName,
    SchemaNamed,
    /// Whether a table or an index is found without its schema. `pg_table_is_visible`
    IsVisible,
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
    /// `has_table_privilege` and similar: what is asked for, and whether the first argument is a user.
    HasPrivilege(Privilege, bool),
    /// `current_setting`
    Setting,
    /// `set_config`
    SetSetting,
    /// `pg_sleep`
    Sleep,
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
    fn names(self) -> &'static [&'static str] {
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

    /// Refuses a list of privileges with one that there isn't.
    fn check(self, list: &str) -> Result<(), SqlError> {
        for asked in list.split(',') {
            let asked = asked.trim();
            let lower = asked.to_ascii_lowercase();
            let known = self.names().iter().any(|name| {
                lower.strip_prefix(name).is_some_and(|rest| {
                    rest.is_empty()
                        || rest == " with grant option"
                        || (self == Self::Role && rest == " with admin option")
                })
            });
            if !known {
                let message = format!("unrecognized privilege type: \"{asked}\"");
                return Err(SqlError::new(code::INVALID_PARAMETER, message));
            }
        }
        Ok(())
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
        ) || self.is_about_settings()
            || self.is_about_clients()
    }

    fn is_about_settings(self) -> bool {
        matches!(self, Self::Setting | Self::SetSetting | Self::Schemas)
    }

    fn is_about_clients(self) -> bool {
        matches!(self, Self::Sleep | Self::Cancel | Self::Terminate)
    }

    /// Whether it needs [`Known::System`].
    pub fn needs_tables(self) -> bool {
        !self.is_about_session() && self != Self::CurrentUser
    }

    /// Whether it changes something, so that each call counts.
    pub fn has_effect(self) -> bool {
        matches!(self, Self::NextNumber | Self::SetNumber | Self::SetSetting)
            || self.is_about_clients()
    }

    pub fn call(self, known: &Known, args: &[Value]) -> Result<Value, SqlError> {
        // Only these can do without their last argument.
        let takes_null = [Self::FormatType, Self::SetSetting].contains(&self);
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
        if self == Self::CurrentUser {
            return match known {
                Known::User(name) => text(name.to_string()),
                _ => Err(unknown()),
            };
        }
        match (self, args) {
            // This is how Postgres shows that there is nothing.
            (
                Self::RelationName | Self::TypeName | Self::SchemaName | Self::FunctionName,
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
                let owner = match system()?.users.get(owner) {
                    Some(name) => quoted(name),
                    None => owner.to_string(),
                };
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
                    Ok(None) => Err(SqlError::no_table(name)),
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
                match SCHEMAS.iter().find(|(known, _)| known == oid) {
                    Some((_, name)) => text((*name).into()),
                    None => number(oid),
                }
            }
            (Self::SchemaNamed, [Value::Text(name)]) => {
                if let Some(oid) = oid_in(name) {
                    return Ok(Value::Int(oid));
                }
                let parts = split_names(name).unwrap_or_default();
                let found = SCHEMAS.iter().find(|(_, known)| parts == [*known]);
                let message = || format!("schema \"{name}\" does not exist");
                let (oid, _) = found.ok_or_else(|| SqlError::new("3F000", message()))?;
                Ok(Value::Int(*oid))
            }
            (Self::IsVisible, [Value::Int(oid)]) => {
                let listed = system()?.relations.get(oid);
                let is_visible = |l| system().map(|system| system.is_visible(l));
                Ok(match listed {
                    Some(listed) => Value::Bool(is_visible(listed)?),
                    None => Value::Null,
                })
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
                    return text(index.definition(!is_pretty || system()?.with_schemas));
                }
                let column = index.columns.get(column - 1);
                text(column.map_or(String::new(), |c| names_of(&index.table, &[*c])))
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
            (Self::RoleName, [Value::Int(oid)]) if let Some(name) = system()?.users.get(oid) => {
                text(name.clone())
            }
            (Self::RoleName, [Value::Int(oid)]) => text(format!("unknown (OID={oid})")),
            (Self::EncodingName, [Value::Int(UTF8)]) => text("UTF8".into()),
            (Self::EncodingName, [Value::Int(_)]) => text(String::new()),
            (Self::SequenceOf, [Value::Text(table), Value::Text(column)]) => {
                match system()?.sequence_of(table, column)? {
                    Some(sequence) => text(format!("public.{}", quoted(&sequence.name))),
                    None => Ok(Value::Null),
                }
            }
            (Self::PrettySize, [Value::Int(size)]) => text(pretty_size(*size)),
            (Self::HasPrivilege(what, has_user), args) => {
                let (privilege, args) = args.split_last().expect("it has some");
                let Value::Text(privilege) = privilege else {
                    unreachable!("a privilege {privilege:?}");
                };
                system()?.has_privilege(what, has_user, args, privilege)
            }
            (function, args) => unreachable!("{function:?} of {args:?}"),
        }
    }
}

impl System {
    /// Whether it is found without its schema.
    fn is_visible(&self, listed: &Listed) -> bool {
        match listed.schema() {
            PUBLIC => !self.with_schemas,
            schema => schema == PG_CATALOG,
        }
    }

    /// The name as Postgres shows it, with the schema if it is needed.
    fn shown_name(&self, listed: &Listed) -> String {
        let name = quoted(listed.name());
        match self.is_visible(listed) {
            true => name,
            false => format!("{}.{name}", super::schema_name(listed.schema())),
        }
    }

    /// How a type is written in SQL.
    fn type_title(&self, oid: i64) -> Option<String> {
        let made = || {
            let ty = self.types.with_oid(u32::try_from(oid).ok()?)?;
            Some(format!("{}{}", self.prefix(), ty.name()))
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
            if !schemas.is_empty() && schemas != ["public"] {
                return None;
            }
            let array = || self.types.get(own.strip_prefix('_')?);
            let (made, is_array) = match self.types.get(own) {
                Some(made) => (made, is_array),
                None => (array().filter(|_| !is_array)?, true),
            };
            Some(i64::from(made.ty.id().oid()) + i64::from(is_array))
        };
        type_oid(name).or_else(made)
    }

    /// The oid of a table or an index by its name as in SQL, such as `public."Orders"`.
    fn find(&self, name: &str) -> Result<Option<i64>, SqlError> {
        let invalid = || SqlError::new("42602", "invalid name syntax");
        let mut parts = split_names(name).ok_or_else(invalid)?;
        let table = parts.pop().ok_or_else(invalid)?;
        let schemas = match &parts[..] {
            // Those of Postgres come first there too.
            [] => vec![PG_CATALOG, PUBLIC],
            [schema] => {
                let known = SCHEMAS.iter().filter(|(_, name)| name == schema);
                known.map(|(oid, _)| *oid).collect()
            }
            _ => return Err(SqlError::unsupported(format!("the name {name}"))),
        };
        let mut found = schemas.into_iter();
        Ok(found.find_map(|schema| self.names.get(&(schema, table.clone())).copied()))
    }

    /// The sequence of a column. The table is named as in SQL.
    fn sequence_of(&self, table: &str, column: &str) -> Result<Option<&Arc<Sequence>>, SqlError> {
        let oid = self.find(table)?;
        let oid = oid.ok_or_else(|| SqlError::no_table(table))?;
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

    fn constraint_sql(&self, constraint: &Constraint) -> String {
        let end = |is_valid| if is_valid { "" } else { " NOT VALID" };
        match constraint {
            Constraint::Key(index) => match self.index(*index) {
                Some(index) => {
                    let kind = match index.is_primary {
                        true => "PRIMARY KEY",
                        false => "UNIQUE",
                    };
                    format!("{kind} ({})", names_of(&index.table, &index.columns))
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
                let key = key.map(|(_, table)| names_of(table, reference.referred_columns(table)));
                let actions = [
                    ("UPDATE", reference.on_update),
                    ("DELETE", reference.on_delete),
                ];
                let actions = actions
                    .into_iter()
                    .filter_map(|(event, action)| Some(format!(" ON {event} {}", action.sql()?)));
                let actions: String = actions.collect();
                format!(
                    "FOREIGN KEY ({}) REFERENCES {}{}({}){actions}{}{}",
                    names_of(table, &reference.columns),
                    self.prefix(),
                    quoted(&reference.table),
                    key.unwrap_or_default(),
                    reference.deferral.sql(),
                    end(reference.is_valid)
                )
            }
        }
    }
}

impl System {
    /// Whether a user has a right. Every user may do everything, so this is about whether there is such a thing. It is
    /// null for the number of something that isn't there.
    fn has_privilege(
        &self,
        what: Privilege,
        has_user: bool,
        args: &[Value],
        privilege: &str,
    ) -> Result<Value, SqlError> {
        let user_exists = |user: &Value| match user {
            Value::Text(name) if self.users.values().any(|known| known == name) => Ok(true),
            Value::Text(name) => Err(crate::sql::user::no_user(name)),
            Value::Int(oid) => Ok(self.users.contains_key(oid)),
            other => unreachable!("a user {other:?}"),
        };
        let (users, object) = args.split_at(usize::from(has_user));
        // It stands for all users, but it isn't one that others can be members of.
        let is_public = |user: &Value| {
            what != Privilege::Role
                && (*user == Value::Int(0) || matches!(user, Value::Text(name) if name == "public"))
        };
        // Postgres says that a user who isn't there may do nothing.
        let is_user = users
            .iter()
            .map(|user| Ok::<_, SqlError>(is_public(user) || user_exists(user)?))
            .collect::<Result<Vec<_>, _>>()?;
        let is_user = is_user.into_iter().all(|exists| exists);
        let relation = |oid: &i64| self.relations.get(oid);
        let exists = match (what, object) {
            (Privilege::Table | Privilege::AnyColumn, [Value::Int(oid)]) => relation(oid).is_some(),
            (Privilege::Sequence, [Value::Int(oid)]) => match relation(oid) {
                Some(Listed::Sequence(_)) => true,
                Some(other) => {
                    let message = format!("\"{}\" is not a sequence", other.name());
                    return Err(SqlError::new(code::WRONG_OBJECT, message));
                }
                None => false,
            },
            (Privilege::Column, [Value::Int(oid), column]) => match (relation(oid), column) {
                (None, _) => false,
                (Some(listed), Value::Int(n)) => {
                    usize::try_from(*n).is_ok_and(|n| n > 0 && n <= listed.columns().len())
                }
                (Some(listed), Value::Text(name)) => {
                    if !listed.columns().iter().any(|c| c.name == *name) {
                        let of = listed.name();
                        let message =
                            format!("column \"{name}\" of relation \"{of}\" does not exist");
                        return Err(SqlError::new(code::NO_COLUMN, message));
                    }
                    true
                }
                (_, other) => unreachable!("a column {other:?}"),
            },
            (Privilege::Schema, [Value::Int(oid)]) => SCHEMAS.iter().any(|(known, _)| known == oid),
            (Privilege::Database, [Value::Int(oid)]) => *oid == DATABASE,
            (Privilege::Database, [Value::Text(name)]) => {
                if name != DATABASE_NAME {
                    let message = format!("database \"{name}\" does not exist");
                    return Err(SqlError::new("3D000", message));
                }
                true
            }
            (Privilege::Role, [role]) => {
                user_exists(role)?;
                // Everybody has all of them, also those that aren't there.
                true
            }
            (what, object) => unreachable!("{what:?} of {object:?}"),
        };
        what.check(privilege)?;
        Ok(if exists {
            Value::Bool(is_user)
        } else {
            Value::Null
        })
    }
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
