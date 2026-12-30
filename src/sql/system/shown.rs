//! Writes the SQL that somebody gave for a view, a `CHECK` or a default so that it means the same for others: with the
//! names that the tables and columns have now, and with their schema for those who don't look into it.

use std::ops::ControlFlow;

use sqlparser::ast::{
    self, DataType, Expr, Ident, ObjectName, Query, SelectItem, SetExpr, TableFactor, VisitMut,
    VisitorMut,
};

use super::System;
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

/// Takes the schema away from `public.t` in `public.t.a` and `public.t.*`. It means the same without, and a table that gets
/// an alias has no schema any more.
fn without_schema(name: &ObjectName) -> Option<ObjectName> {
    let [schema, table] = &name.0[..] else {
        return None;
    };
    (name_of(schema.as_ident()?) == "public").then(|| ObjectName(vec![table.clone()]))
}

/// Does the same for what the queries in this select themselves.
fn shorten_wildcards(body: &mut SetExpr) {
    match body {
        SetExpr::Select(select) => {
            for item in &mut select.projection {
                if let SelectItem::QualifiedWildcard(
                    ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                    _,
                ) = item
                    && let Some(shorter) = without_schema(name)
                {
                    *name = shorter;
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            shorten_wildcards(left);
            shorten_wildcards(right);
        }
        // The visitor comes to a query in parentheses by itself.
        _ => {}
    }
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
        shorten_wildcards(&mut query.body);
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

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        query.with = self.with.pop().flatten();
        self.hidden.pop();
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
        if schema.is_some() || self.system.with_schemas {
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
                if parts.len() > 2 && self.view.is_some() && name_of(&parts[0]) == "public" =>
            {
                parts.remove(0);
            }
            Expr::QualifiedWildcard(name, _) if self.view.is_some() => {
                if let Some(shorter) = without_schema(name) {
                    *name = shorter;
                }
            }
            Expr::TypedString(typed) => self.show_type(&mut typed.data_type),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}
