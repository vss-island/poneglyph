//! `CREATE SCHEMA`, `ALTER SCHEMA` and `DROP SCHEMA`, and the names of types in stored SQL.

use std::ops::ControlFlow;

use sqlparser::ast::{
    self, AlterSchemaOperation, ArrayElemTypeDef, DataType, Expr, FunctionArg, FunctionArgExpr,
    FunctionArguments, ObjectName, SchemaName, Statement as Sql, Value, VisitMut, VisitorMut,
};

use super::create_table::check_name;
use super::parse::parse_expression;
use super::user::RoleName;
use super::{Plan, parse, unsupported_clause};
use crate::sql::bind::{name_of, split_name};
use crate::sql::catalog::Catalog;
use crate::sql::enums::Types;
use crate::sql::error::{SqlError, code};
use crate::sql::name::{Name, PUBLIC, TEMPORARY};
use crate::sql::schema::SYSTEM;
use crate::sql::system::{split_names, type_named, with_schema};

#[derive(Clone, Debug)]
pub(crate) enum SchemaPlan {
    Create {
        /// Without one, it is called like its owner.
        name: Option<String>,
        /// Without one, it belongs to whoever makes it.
        owner: Option<RoleName>,
        if_not_exists: bool,
    },
    Rename {
        name: String,
        to: String,
    },
    SetOwner {
        name: String,
        to: RoleName,
    },
    Drop {
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    },
}

impl SchemaPlan {
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Create { .. } => "CREATE SCHEMA",
            Self::Rename { .. } | Self::SetOwner { .. } => "ALTER SCHEMA",
            Self::Drop { .. } => "DROP SCHEMA",
        }
    }
}

/// The name of a schema by itself.
pub(super) fn schema_named(name: &ObjectName) -> Result<String, SqlError> {
    match split_name(name)? {
        (None, name) => Ok(name),
        (Some(database), _) => {
            let message = format!("cross-database references are not implemented: {database}");
            Err(SqlError::unsupported(message))
        }
    }
}

/// Fails if nobody may give a schema this name.
pub(in crate::sql) fn check_new_schema(name: &str) -> Result<(), SqlError> {
    check_name(name)?;
    if name.starts_with("pg_") {
        let message = format!("unacceptable schema name \"{name}\"");
        let hint = "The prefix \"pg_\" is reserved for system schemas.";
        return Err(SqlError::new(code::RESERVED_NAME, message).hint(hint));
    }
    Ok(())
}

pub(super) fn plan_create_schema(sql: &Sql) -> Result<Plan, SqlError> {
    let Sql::CreateSchema {
        schema_name,
        if_not_exists,
        or_replace: false,
        with: None,
        options: None,
        default_collate_spec: None,
        clone: None,
    } = sql
    else {
        return Err(unsupported_clause(sql));
    };
    let role = |name: &ast::Ident| match name.value.to_ascii_lowercase().as_str() {
        "current_user" | "current_role" if name.quote_style.is_none() => RoleName::Current,
        "session_user" if name.quote_style.is_none() => RoleName::Session,
        _ => RoleName::Named(name_of(name)),
    };
    let (name, owner) = match schema_name {
        SchemaName::Simple(name) => (Some(schema_named(name)?), None),
        SchemaName::UnnamedAuthorization(owner) => (None, Some(role(owner))),
        SchemaName::NamedAuthorization(name, owner) => {
            (Some(schema_named(name)?), Some(role(owner)))
        }
    };
    if let Some(name) = &name {
        check_new_schema(name)?;
    }
    Ok(Plan::Schema(SchemaPlan::Create {
        name,
        owner,
        if_not_exists: *if_not_exists,
    }))
}

pub(super) fn plan_alter_schema(sql: &Sql, alter: &ast::AlterSchema) -> Result<Plan, SqlError> {
    let name = schema_named(&alter.name)?;
    Ok(Plan::Schema(match &alter.operations[..] {
        [AlterSchemaOperation::Rename { name: to }] if !alter.if_exists => {
            let to = schema_named(to)?;
            check_new_schema(&to)?;
            SchemaPlan::Rename { name, to }
        }
        [AlterSchemaOperation::OwnerTo { owner }] if !alter.if_exists => SchemaPlan::SetOwner {
            name,
            to: match owner {
                ast::Owner::Ident(name) => RoleName::Named(name_of(name)),
                ast::Owner::CurrentRole | ast::Owner::CurrentUser => RoleName::Current,
                ast::Owner::SessionUser => RoleName::Session,
            },
        },
        _ => return Err(unsupported_clause(sql)),
    }))
}

pub(super) fn plan_drop_schemas(
    names: &[ObjectName],
    if_exists: bool,
    cascade: bool,
) -> Result<Plan, SqlError> {
    let names = names.iter().map(schema_named);
    Ok(Plan::Schema(SchemaPlan::Drop {
        names: names.collect::<Result<_, _>>()?,
        if_exists,
        cascade,
    }))
}

/// Asked for each type that a user can have made, by the schema and the name in the SQL. Returns what it is to be called there.
struct TypeNames<F>(F);

impl<F: FnMut(Option<&str>, &str) -> Option<Name>> TypeNames<F> {
    fn change(&mut self, ty: &mut DataType) {
        match ty {
            DataType::Array(
                ArrayElemTypeDef::SquareBracket(element, _)
                | ArrayElemTypeDef::Qualified(element, _)
                | ArrayElemTypeDef::AngleBracket(element),
            ) => self.change(element),
            DataType::Custom(name, _) => {
                if let Ok((schema, own)) = split_name(name)
                    && let Some(new) = (self.0)(schema.as_deref(), &own)
                {
                    *name = new.written();
                }
            }
            _ => {}
        }
    }
}

impl<F: FnMut(Option<&str>, &str) -> Option<Name>> VisitorMut for TypeNames<F> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Cast { data_type, .. } => self.change(data_type),
            Expr::TypedString(typed) => self.change(&mut typed.data_type),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Gives types other names in SQL. `new` gets the schema and the name that are there now.
pub(in crate::sql) fn rename_types(
    sql: &mut impl VisitMut,
    new: impl FnMut(Option<&str>, &str) -> Option<Name>,
) {
    let _ = sql.visit(&mut TypeNames(new));
}

/// SQL that is stored is read without a search path, so types that aren't in `public` get their schema.
pub(super) fn with_schemas_of_types<T: VisitMut + Clone>(sql: &T, types: &Types) -> T {
    let mut sql = sql.clone();
    rename_types(&mut sql, |schema, name| {
        // Only the client itself knows which schema it calls `pg_temp`.
        let found = match schema {
            Some(TEMPORARY) | None => types.find(schema, name)?,
            Some(_) => return None,
        };
        let name = &found.ty.definition().name;
        (name.schema() != PUBLIC).then(|| name.clone())
    });
    sql
}

/// What a text names that Postgres would keep the number of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::sql) enum Quoted {
    /// `'t'::regclass`, or the sequence in `nextval('q')`.
    Relation,
    /// `'t'::regtype`
    Type,
}

impl Quoted {
    fn of(ty: &DataType) -> Option<Self> {
        match ty {
            DataType::Regclass => Some(Self::Relation),
            DataType::Custom(name, _) => {
                let (schema, name) = split_name(name).ok()?;
                match &*name {
                    _ if schema.is_some_and(|s| s != SYSTEM) => None,
                    "regclass" => Some(Self::Relation),
                    "regtype" => Some(Self::Type),
                    _ => None,
                }
            }
            _ => None,
        }
    }
}

/// Asked like [`TypeNames`], but for what is in quotes.
struct QuotedNames<F>(F);

impl<F: FnMut(Quoted, Option<&str>, &str) -> Option<Name>> QuotedNames<F> {
    fn change(&mut self, what: Quoted, value: &mut Value) {
        let text = match value {
            Value::SingleQuotedString(text) | Value::EscapedStringLiteral(text) => &*text,
            Value::DollarQuotedString(text) => &text.value,
            _ => return,
        };
        let (own, array) = match text.trim().strip_suffix("[]") {
            Some(own) if what == Quoted::Type => (own, "[]"),
            _ => (&**text, ""),
        };
        let parts = split_names(own).unwrap_or_default();
        let new = match &parts[..] {
            [name] => (self.0)(what, None, name),
            [schema, name] => (self.0)(what, Some(schema), name),
            _ => None,
        };
        if let Some(new) = new {
            *value = Value::SingleQuotedString(with_schema(&new) + array);
        }
    }
}

impl<F: FnMut(Quoted, Option<&str>, &str) -> Option<Name>> VisitorMut for QuotedNames<F> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Cast {
                data_type, expr, ..
            } => {
                if let (Some(what), Expr::Value(value)) = (Quoted::of(data_type), &mut **expr) {
                    self.change(what, &mut value.value);
                }
            }
            Expr::TypedString(typed) => {
                if let Some(what) = Quoted::of(&typed.data_type) {
                    self.change(what, &mut typed.value.value);
                }
            }
            Expr::Function(function) => {
                let takes_sequence = matches!(split_name(&function.name), Ok((schema, name))
                    if schema.as_deref().is_none_or(|schema| schema == SYSTEM)
                        && ["nextval", "currval", "setval"].contains(&&*name));
                if takes_sequence
                    && let FunctionArguments::List(list) = &mut function.args
                    && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value)))) =
                        list.args.first_mut()
                {
                    self.change(Quoted::Relation, &mut value.value);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Gives other names to what SQL has in quotes, as [`rename_types`] does for types.
pub(in crate::sql) fn rename_quoted(
    sql: &mut impl VisitMut,
    new: impl FnMut(Quoted, Option<&str>, &str) -> Option<Name>,
) {
    let _ = sql.visit(&mut QuotedNames(new));
}

/// Everything that a stored query has in quotes. There, all of it has a schema.
pub(in crate::sql) fn names_in_quotes(sql: &str) -> Result<Vec<Name>, SqlError> {
    let mut names = Vec::new();
    rename_quoted(&mut parse(sql)?, |_, schema, name| {
        names.push(Name::new(schema.unwrap_or(PUBLIC), name));
        None
    });
    Ok(names)
}

/// The same as [`with_schemas_of_types`] for the names in quotes. They get their schema even if it is `public`, because they are
/// looked up on the search path of whoever reads the view.
pub(super) fn with_schemas_in_quotes<T: VisitMut>(mut sql: T, catalog: &Catalog) -> T {
    rename_quoted(&mut sql, |what, schema, name| {
        if let Some(schema) = schema {
            let meant = catalog.path.meant(schema);
            return (meant != schema).then(|| Name::new(meant, name));
        }
        match what {
            Quoted::Relation => {
                if let Some(table) = catalog.system_table(None, name) {
                    return Some(Name::new(table.schema, name));
                }
                let found = catalog.path.iter().map(|schema| Name::new(schema, name));
                let mut found = found.filter(|name| catalog.has(name) || catalog.is_key(name));
                found.next()
            }
            Quoted::Type if type_named(name).is_some() => None,
            Quoted::Type => {
                let (found, _) = catalog.types.find_listed(None, name)?;
                Some(found.ty.definition().name.beside(name))
            }
        }
    });
    sql
}

/// Gives the tables in a query their schema.
struct WholeTables<'a> {
    catalog: &'a Catalog,
    /// Whether those in `public` get it too.
    all: bool,
    /// The names in `WITH` that hide tables, for each query around.
    hidden: Vec<Vec<String>>,
    /// The `WITH` of these queries, which are changed already.
    with: Vec<Option<ast::With>>,
}

impl VisitorMut for WholeTables<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<()> {
        let mut with = query.with.take();
        let mut names = Vec::new();
        if let Some(with) = &mut with {
            if with.recursive {
                let all = with.cte_tables.iter();
                names.extend(all.map(|cte| name_of(&cte.alias.name)));
            }
            for cte in &mut with.cte_tables {
                // A query sees only those before it.
                self.hidden.push(names.clone());
                let _ = cte.query.visit(self);
                self.hidden.pop();
                names.push(name_of(&cte.alias.name));
            }
        }
        self.with.push(with);
        self.hidden.push(names);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<()> {
        query.with = self.with.pop().flatten();
        self.hidden.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &mut ast::TableFactor) -> ControlFlow<()> {
        if let ast::TableFactor::Table {
            name, args: None, ..
        } = factor
            && let Ok((Some(schema), own)) = split_name(name)
            && self.catalog.path.meant(&schema) != schema
        {
            *name = self.catalog.resolve(Some(&schema), &own).written();
        } else if let ast::TableFactor::Table {
            name, args: None, ..
        } = factor
            && let Ok((None, own)) = split_name(name)
            && !self.hidden.iter().flatten().any(|hidden| *hidden == own)
        {
            if let Some(system) = self.catalog.system_table(None, &own) {
                if self.all {
                    *name = Name::new(system.schema, &own).written();
                }
                return ControlFlow::Continue(());
            }
            let found = self.catalog.resolve(None, &own);
            if (self.all || found.schema() != PUBLIC) && self.catalog.has(&found) {
                *name = found.written();
            }
        }
        ControlFlow::Continue(())
    }
}

/// Without a schema, a table in a stored query is in `public`, like a type.
pub(super) fn with_schemas_of_tables<T: VisitMut>(sql: T, catalog: &Catalog) -> T {
    with_schemas(sql, catalog, false)
}

/// For a query that has to read the same tables when there is a new one that hides one of them.
pub(super) fn with_all_schemas<T: VisitMut>(sql: T, catalog: &Catalog) -> T {
    with_schemas(with_schemas_in_quotes(sql, catalog), catalog, true)
}

fn with_schemas<T: VisitMut>(mut sql: T, catalog: &Catalog, all: bool) -> T {
    let _ = sql.visit(&mut WholeTables {
        catalog,
        all,
        hidden: Vec::new(),
        with: Vec::new(),
    });
    sql
}

/// Whether an expression that is stored names one of these types.
pub(in crate::sql) fn names_a_type(sql: &str, types: &[Name]) -> Result<bool, SqlError> {
    let mut is_named = false;
    rename_types(&mut parse_expression(sql)?, |schema, name| {
        is_named |= types.contains(&Name::new(schema.unwrap_or(PUBLIC), name));
        None
    });
    Ok(is_named)
}
