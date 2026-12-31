//! Writes the SQL that somebody gave for a view, a `CHECK` or a default so that it means the same for others: with the
//! names that the tables and columns have now, and with their schema for those who don't look into it.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use sqlparser::ast::{
    self, DataType, Expr, Ident, ObjectName, Query, SelectItem, SetExpr, TableFactor, VisitMut,
    Visitor, VisitorMut,
};

use super::{SchemaTable, System};
use crate::sql::bind::{name_of, split_name};
use crate::sql::name::{Name, PUBLIC};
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
    /// What each query around reads.
    scopes: Vec<Vec<Source>>,
    /// What the tables and their aliases are called anywhere in the view.
    names: BTreeSet<String>,
}

/// Collects [`Shown::names`].
struct Names(BTreeSet<String>);

impl Visitor for Names {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        let (name, alias) = match factor {
            TableFactor::Table { name, alias, .. } => (split_name(name).ok(), alias),
            TableFactor::Derived { alias, .. }
            | TableFactor::TableFunction { alias, .. }
            | TableFactor::Function { alias, .. }
            | TableFactor::UNNEST { alias, .. }
            | TableFactor::NestedJoin { alias, .. } => (None, alias),
            _ => return ControlFlow::Continue(()),
        };
        self.0.extend(name.map(|(_, name)| name));
        self.0.extend(alias.as_ref().map(|a| name_of(&a.name)));
        ControlFlow::Continue(())
    }
}

/// Something that a query reads.
#[derive(Clone)]
struct Source {
    /// What the query calls it.
    name: String,
    /// The schema that can be in front of that, see [`NamedTable::schema`](crate::sql::bind::NamedTable).
    schema: Option<String>,
    /// What it is called now. It has no schema any more, so tables with the same name in different schemas get numbers.
    shown: String,
}

impl System {
    /// The query of a view, as `pg_get_viewdef` shows it.
    pub(super) fn definition(&self, view: &View) -> String {
        match view.parsed() {
            Ok(parsed) => {
                let mut query = parsed.query.clone();
                let mut names = Names(BTreeSet::new());
                let _ = ast::Visit::visit(&query, &mut names);
                let mut shown = Shown::new(self, Some(view));
                shown.names = names.0;
                let _ = VisitMut::visit(&mut query, &mut shown);
                format!(" {query:#};")
            }
            Err(_) => format!(" {};", view.new.sql),
        }
    }

    /// An expression of a table.
    pub(super) fn expression(&self, sql: &str) -> String {
        // Only the names of types can need something.
        let all = self.types.all();
        let mut titles = all.map(|made| (self.shown_type(made.ty), &made.ty.definition().name));
        if titles.all(|(shown, name)| shown == super::quoted(name.plain())) {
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
            names: BTreeSet::new(),
        }
    }

    fn scope(&self, select: &ast::Select) -> Vec<Source> {
        let named = tables_of(&select.from).into_iter().filter_map(|table| {
            let (alias, own) = match table {
                TableFactor::Table {
                    name, alias, args, ..
                } => {
                    let (schema, own) = split_name(name).ok()?;
                    let is_table = schema.is_some() || (args.is_none() && !self.is_hidden(&own));
                    let schema = schema.unwrap_or_else(|| PUBLIC.into());
                    (alias, Some((own, is_table.then_some(schema))))
                }
                TableFactor::Derived { alias, .. }
                | TableFactor::TableFunction { alias, .. }
                | TableFactor::Function { alias, .. }
                | TableFactor::UNNEST { alias, .. }
                | TableFactor::NestedJoin { alias, .. } => (alias, None),
                _ => return None,
            };
            match alias {
                Some(alias) => Some((name_of(&alias.name), None)),
                None => own,
            }
        });
        let mut sources: Vec<Source> = Vec::new();
        for (name, schema) in named {
            let shown = name.clone();
            sources.push(Source {
                name,
                schema,
                shown,
            });
        }
        // A query and its SELECT read the same, and then the same names have the same numbers.
        let is_same = |scope: &&Vec<Source>| {
            let names = scope.iter().map(|source| (&source.name, &source.schema));
            names.eq(sources.iter().map(|source| (&source.name, &source.schema)))
        };
        if let Some(scope) = self.scopes.iter().rev().find(is_same) {
            return scope.clone();
        }
        for index in 0..sources.len() {
            let name = sources[index].name.clone();
            let around = self.scopes.iter().flatten();
            // One of a query around would be hidden.
            let mut hidden = around
                .clone()
                .filter(|source| source.schema.is_some() && source.schema != sources[index].schema);
            let is_table = sources[index].schema.is_some();
            let is_same = |source: &Source| source.name == name;
            if !sources[..index].iter().any(is_same) && !(is_table && hidden.any(is_same)) {
                continue;
            }
            let is_used = |new: &String| {
                let mut all = around.clone().chain(&sources);
                self.names.contains(new) || all.any(|source| source.shown == *new)
            };
            let mut new = (1..).map(|number| format!("{name}_{number}"));
            let new = new.find(|new| !is_used(new));
            sources[index].shown = new.unwrap_or(name);
        }
        sources
    }

    /// What `s.t` is called now in `s.t.a`.
    fn source(&self, schema: &str, table: &str) -> Option<&Source> {
        self.scopes.iter().rev().find_map(|scope| {
            let mut named = scope.iter().filter(|source| source.name == table);
            named.find(|source| source.schema.as_deref() == Some(schema))
        })
    }

    /// The names in `s.t.a` without the schema, because a table that gets an alias has none any more. A query in between can
    /// call something else `t`. Then it stays.
    fn without_schema(&self, schema: &Ident, table: &Ident) -> Option<Ident> {
        let (schema, table) = (name_of(schema), name_of(table));
        let source = self.source(&schema, &table)?;
        let mut names = self.scopes.iter().rev().flatten();
        let nearest = names.find(|other| other.shown == source.shown)?;
        (std::ptr::eq(nearest, source)).then(|| quoted(&source.shown))
    }

    /// What `t` is called now in `t.a`, if that is something else.
    fn renamed(&self, table: &Ident) -> Option<Ident> {
        let table = name_of(table);
        let mut names = self.scopes.iter().rev().flatten();
        let source = names.find(|source| source.name == table)?;
        (source.shown != table).then(|| quoted(&source.shown))
    }

    /// The same for `s.t` in `s.t.*`, and for `t` in `t.*`.
    fn shorten(&self, name: &mut ObjectName) {
        if let [table] = &name.0[..]
            && let Some(own) = table.as_ident().and_then(|table| self.renamed(table))
        {
            *name = ObjectName(vec![ast::ObjectNamePart::Identifier(own)]);
        } else if let [schema, table] = &name.0[..]
            && let (Some(schema), Some(own)) = (schema.as_ident(), table.as_ident())
            && let Some(own) = self.without_schema(schema, own)
        {
            *name = ObjectName(vec![ast::ObjectNamePart::Identifier(own)]);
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
                if let Ok((schema, own)) = split_name(name)
                    && let Some(made) = self.system.stored_type(schema.as_deref(), &own) =>
            {
                let own = &made.definition().name;
                let is_visible = self.system.shown_type(made) == super::quoted(own.plain());
                *name = written(own, !is_visible);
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

fn written(name: &Name, with_schema: bool) -> ObjectName {
    let schema = with_schema.then(|| quoted(name.schema()));
    let parts = schema.into_iter().chain([quoted(name.plain())]);
    parts.collect::<Vec<_>>().into()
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
        let Some(read) = view.new.read(schema.as_deref(), &own) else {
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
        let mut sources = self.scopes.last().into_iter().flatten();
        let written_schema = schema.as_deref().unwrap_or(PUBLIC);
        let source = sources
            .find(|source| source.name == own && source.schema.as_deref() == Some(written_schema));
        let shown = source.map_or_else(|| own.clone(), |source| source.shown.clone());
        // The new name can be one in `WITH`, or that of a system table.
        let plain = read.table.plain();
        let is_other = self.is_hidden(plain) || SchemaTable::find(None, plain).is_some();
        let is_visible = self.system.shown(&read.table) == super::quoted(plain);
        *name = written(&read.table, schema.is_some() || is_other || !is_visible);
        if plain != shown && given.is_none() {
            *given = Some(alias(&shown));
        }
        if !is_same {
            let outer = given.take().unwrap_or_else(|| alias(&shown));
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
                    && let Some(table) = self.without_schema(&parts[0], &parts[1]) =>
            {
                parts.splice(..2, [table]);
            }
            Expr::CompoundIdentifier(parts)
                if parts.len() == 2
                    && self.view.is_some()
                    && let Some(table) = self.renamed(&parts[0]) =>
            {
                parts[0] = table;
            }
            Expr::QualifiedWildcard(name, _) if self.view.is_some() => self.shorten(name),
            Expr::TypedString(typed) => self.show_type(&mut typed.data_type),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}
