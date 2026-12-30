//! Writes the SQL that somebody gave for a view, a `CHECK` or a default so that it means the same for others: with the
//! names that the tables and columns have now, and with their schema for those who don't look into it.

use std::ops::ControlFlow;

use sqlparser::ast::{
    self, DataType, Expr, Ident, ObjectName, Query, SelectItem, SetExpr, TableFactor, VisitMut,
    VisitorMut,
};

use super::{SchemaTable, System};
use crate::sql::bind::{name_of, split_name};
use crate::sql::plan::{blank_query, parse_expression};
use crate::sql::view::{Read, View};

/// Changes the names in SQL.
struct Shown<'a> {
    system: &'a System,
    /// `None` for an expression, which reads no tables.
    view: Option<&'a View>,
    /// The names in `WITH` that hide tables, for each query around.
    hidden: Vec<Vec<String>>,
    /// The `WITH` of these queries, which are changed already.
    with: Vec<Option<ast::With>>,
    /// What each query around calls what it reads, and whether that is a table with the schema `public`.
    scopes: Vec<Vec<(String, bool)>>,
}

impl System {
    /// The query of a view, as `pg_get_viewdef` shows it.
    pub(super) fn definition(&self, view: &View) -> String {
        match view.parsed() {
            Ok(parsed) => {
                let mut query = parsed.query.clone();
                let _ = query.visit(&mut Shown::new(self, Some(view)));
                format!(" {query:#};")
            }
            Err(_) => format!(" {};", view.new.sql),
        }
    }

    /// An expression of a table.
    pub(super) fn expression(&self, sql: &str) -> String {
        // Only the names of types can need something.
        if !self.with_schemas || self.types.all().next().is_none() {
            return sql.into();
        }
        let Ok(mut expr) = parse_expression(sql) else {
            return sql.into();
        };
        let _ = expr.visit(&mut Shown::new(self, None));
        expr.to_string()
    }
}

impl<'a> Shown<'a> {
    fn new(system: &'a System, view: Option<&'a View>) -> Self {
        Self {
            system,
            view,
            hidden: Vec::new(),
            with: Vec::new(),
            scopes: Vec::new(),
        }
    }

    fn scope(&self, select: &ast::Select) -> Vec<(String, bool)> {
        let named = tables_of(&select.from).into_iter().filter_map(|table| {
            let (alias, own) = match table {
                TableFactor::Table {
                    name, alias, args, ..
                } => {
                    let (schema, own) = split_name(name).ok()?;
                    let is_ours = match schema {
                        Some(schema) => schema == "public",
                        None => {
                            args.is_none()
                                && !self.is_hidden(&own)
                                && self.view.is_some_and(|view| view.new.read(&own).is_some())
                        }
                    };
                    (alias, Some((own, is_ours)))
                }
                TableFactor::Derived { alias, .. }
                | TableFactor::TableFunction { alias, .. }
                | TableFactor::Function { alias, .. }
                | TableFactor::UNNEST { alias, .. }
                | TableFactor::NestedJoin { alias, .. } => (alias, None),
                _ => return None,
            };
            let is_ours = own.as_ref().is_some_and(|(_, is_ours)| *is_ours);
            match alias {
                Some(alias) => Some((name_of(&alias.name), is_ours)),
                None => own,
            }
        });
        named.collect()
    }

    /// Whether `public.t.a` means the same as `t.a`. A table that gets an alias has no schema any more, so it is shown like
    /// that. But a query in between can call something else `t`.
    fn is_same_without_schema(&self, schema: &Ident, table: &Ident) -> bool {
        let table = name_of(table);
        let mut found = self.scopes.iter().rev().flatten();
        name_of(schema) == "public"
            && found
                .find(|(name, _)| *name == table)
                .is_none_or(|(_, is_ours)| *is_ours)
    }

    /// Takes the schema away from `public.t` in `public.t.*`.
    fn shorten(&self, name: &mut ObjectName) {
        if let [schema, table] = &name.0[..]
            && let (Some(schema), Some(own)) = (schema.as_ident(), table.as_ident())
            && self.is_same_without_schema(schema, own)
        {
            *name = ObjectName(vec![table.clone()]);
        }
    }

    fn is_hidden(&self, name: &str) -> bool {
        self.hidden.iter().flatten().any(|hidden| hidden == name)
    }

    fn show_type(&self, ty: &mut DataType) {
        match ty {
            DataType::Array(
                ast::ArrayElemTypeDef::SquareBracket(element, _)
                | ast::ArrayElemTypeDef::Qualified(element, _)
                | ast::ArrayElemTypeDef::AngleBracket(element),
            ) => self.show_type(element),
            DataType::Custom(name, _)
                if self.system.with_schemas
                    && let Ok((None, own)) = split_name(name)
                    && self.system.types.get(&own).is_some() =>
            {
                *name = in_public(&own);
            }
            _ => {}
        }
    }
}

fn quoted(name: &str) -> Ident {
    // It is written without quotes where that means the same.
    match super::quoted(name) == name {
        true => Ident::new(name),
        false => Ident::with_quote('"', name),
    }
}

fn in_public(name: &str) -> ObjectName {
    vec![Ident::new("public"), quoted(name)].into()
}

fn alias(name: &str) -> ast::TableAlias {
    ast::TableAlias {
        explicit: true,
        name: quoted(name),
        columns: Vec::new(),
        at: None,
    }
}

/// The tables that a query names after `FROM`.
fn tables_of(from: &[ast::TableWithJoins]) -> Vec<&TableFactor> {
    let mut tables = Vec::new();
    for with_joins in from {
        let joined = with_joins.joins.iter().map(|join| &join.relation);
        for table in std::iter::once(&with_joins.relation).chain(joined) {
            match table {
                TableFactor::NestedJoin {
                    table_with_joins,
                    alias: None,
                } => tables.extend(tables_of(std::slice::from_ref(table_with_joins))),
                _ => tables.push(table),
            }
        }
    }
    tables
}

/// `(SELECT new AS old, … FROM …) AS …`, for a table whose columns have other names now, or more of them.
fn with_old_names(table: TableFactor, read: &Read, now: &[(usize, &str)]) -> Option<TableFactor> {
    let mut query = blank_query("SELECT 1 FROM t");
    let SetExpr::Select(select) = &mut *query.body else {
        return None;
    };
    let known = now
        .iter()
        .filter_map(|(index, name)| Some((name, read.columns.get(*index)?)));
    let columns = known.map(|(name, old)| match old == name {
        true => SelectItem::UnnamedExpr(Expr::Identifier(quoted(name))),
        false => SelectItem::ExprWithAlias {
            expr: Expr::Identifier(quoted(name)),
            alias: quoted(old),
        },
    });
    select.projection = columns.collect();
    select.from[0].relation = table;
    Some(TableFactor::Derived {
        lateral: false,
        subquery: Box::new(query),
        alias: None,
        sample: None,
    })
}

impl VisitorMut for Shown<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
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
        // `ORDER BY` belongs to the query.
        self.scopes.push(match &*query.body {
            SetExpr::Select(select) => self.scope(select),
            _ => Vec::new(),
        });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        query.with = self.with.pop().flatten();
        self.hidden.pop();
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut ast::Select) -> ControlFlow<()> {
        self.scopes.push(self.scope(select));
        for item in &mut select.projection {
            if let SelectItem::QualifiedWildcard(
                ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) = item
            {
                self.shorten(name);
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _: &mut ast::Select) -> ControlFlow<()> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        let (Some(view), TableFactor::Table { name, args, .. }) = (self.view, &*factor) else {
            return ControlFlow::Continue(());
        };
        let Ok((schema, own)) = split_name(name) else {
            return ControlFlow::Continue(());
        };
        if args.is_some() || (schema.is_none() && self.is_hidden(&own)) {
            return ControlFlow::Continue(());
        }
        let Some(read) = view.new.read(&own) else {
            return ControlFlow::Continue(());
        };
        let table = self.system.relation(&read.table);
        let Some(columns) = table.map(|table| table.columns()) else {
            return ControlFlow::Continue(());
        };
        let there: Vec<_> = columns.iter().enumerate().collect();
        let there: Vec<_> = there
            .into_iter()
            .filter(|(_, column)| !column.is_dropped())
            .map(|(index, column)| (index, column.name.as_str()))
            .collect();
        let is_same = there
            .iter()
            .all(|(index, name)| read.columns.get(*index).is_some_and(|old| old == name));
        let TableFactor::Table {
            name, alias: given, ..
        } = factor
        else {
            return ControlFlow::Continue(());
        };
        // The new name can be one in `WITH`, or that of a system table.
        let is_other =
            self.is_hidden(&read.table) || SchemaTable::find(None, &read.table).is_some();
        if schema.is_some() || self.system.with_schemas || is_other {
            *name = in_public(&read.table);
        } else {
            *name = vec![quoted(&read.table)].into();
        }
        if read.table != own && given.is_none() {
            *given = Some(alias(&own));
        }
        if !is_same {
            let outer = given.take().unwrap_or_else(|| alias(&own));
            if let Some(mut derived) = with_old_names(factor.clone(), read, &there) {
                if let TableFactor::Derived { alias, .. } = &mut derived {
                    *alias = Some(outer);
                }
                *factor = derived;
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Cast { data_type, .. } => self.show_type(data_type),
            Expr::CompoundIdentifier(parts)
                if parts.len() > 2
                    && self.view.is_some()
                    && self.is_same_without_schema(&parts[0], &parts[1]) =>
            {
                parts.remove(0);
            }
            Expr::QualifiedWildcard(name, _) if self.view.is_some() => self.shorten(name),
            Expr::TypedString(typed) => self.show_type(&mut typed.data_type),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}
