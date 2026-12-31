//! `CREATE VIEW`, and reading views.
//!
//! A view becomes a part of the query that reads it, as if its own query stood in FROM there. It knows none of the names
//! around it.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

use sqlparser::ast::{self, Statement as Sql};

use super::computed::Computed;
use super::create_table::check_name;
use super::parse::{parse, size_of};
use super::schema::{with_schemas_in_quotes, with_schemas_of_tables, with_schemas_of_types};
use super::with::Tables;
use super::with_changes::has_changes;
use super::{Derived, Plan, new_name_of, plan_subquery, unsupported_clause};
use crate::sql::bind::name_of;
use crate::sql::catalog::{Catalog, Column, Relation};
use crate::sql::error::{SqlError, code};
use crate::sql::name::Name;
use crate::sql::needs::{self, Need};
use crate::sql::rights::Rights;
use crate::sql::view::{self, Forbidden, NewView, ParsedView, Read, View};

/// How many queries all views in a statement can have together. A view can read another one several times, and that one
/// the next, so a few lines could make billions.
const MAX_SELECTS: usize = 100;
/// How many parts can be within each other in views that read each other, see [`size_of`]. A statement itself can have
/// more, but these come on top of it, and each takes stack space.
const MAX_DEPTH: usize = 1_000;

#[derive(Clone, Debug)]
pub(crate) struct ViewPlan {
    pub name: Name,
    /// The names of the first columns, if they get others.
    columns: Vec<String>,
    query: Box<ast::Query>,
    pub or_replace: bool,
}

/// What planning needs to know about views, besides those in the catalog.
#[derive(Clone, Default)]
pub(super) struct Views<'a> {
    /// The queries of all views so far.
    selects: Rc<Cell<usize>>,
    /// The parts of the views around this place.
    depth: usize,
    /// The one whose query this is.
    within: Option<Arc<View>>,
    /// Gets what is read, for a view that is being made.
    seen: Option<Rc<RefCell<Vec<Read>>>>,
    forbidden: Option<&'a Forbidden>,
}

/// Parses the query of a view that is stored.
pub(in crate::sql) fn parse_view(sql: &str) -> Result<ParsedView, SqlError> {
    let (depth, selects) = size_of(sql)?;
    match parse(sql)?.pop() {
        Some(Sql::Query(query)) => Ok(ParsedView {
            query: *query,
            depth,
            selects,
        }),
        _ => Err(SqlError::new(code::CORRUPT, "a view isn't a query")),
    }
}

pub(super) fn plan_create_view(
    sql: &Sql,
    create: &ast::CreateView,
    catalog: &Catalog,
) -> Result<Plan, SqlError> {
    let Ok(Some(Sql::CreateView(mut blank))) =
        parse("CREATE VIEW v AS SELECT 1").map(|mut s| s.pop())
    else {
        unreachable!("it makes a view");
    };
    blank.name.clone_from(&create.name);
    blank.columns.clone_from(&create.columns);
    blank.query.clone_from(&create.query);
    blank.or_replace = create.or_replace;
    let has_options = |c: &ast::ViewColumnDef| c.data_type.is_some() || c.options.is_some();
    if create.materialized {
        return Err(SqlError::unsupported("CREATE MATERIALIZED VIEW"));
    }
    blank.temporary = create.temporary;
    if blank != *create || create.columns.iter().any(has_options) {
        return Err(unsupported_clause(sql));
    }
    let name = new_name_of(&create.name, create.temporary, catalog)?;
    let columns: Vec<_> = create.columns.iter().map(|c| name_of(&c.name)).collect();
    columns.iter().try_for_each(|name| check_name(name))?;
    let mut plan = ViewPlan {
        name,
        columns,
        query: create.query.clone(),
        or_replace: create.or_replace,
    };
    // One that reads temporary tables is temporary too. If something is wrong with it, running the statement says so.
    if catalog.path.temporary().is_some()
        && !plan.name.is_temporary()
        && let Ok(view) = plan.resolve(catalog)
        && view.reads.iter().any(|read| read.table.is_temporary())
    {
        plan.name = new_name_of(&create.name, true, catalog)?;
    }
    Ok(Plan::CreateView(plan))
}

impl ViewPlan {
    /// Works out what the view is with these tables.
    pub fn resolve(&self, catalog: &Catalog) -> Result<NewView, SqlError> {
        if has_changes(&self.query) {
            let message = "views must not contain data-modifying statements in WITH";
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        // Who reads it can have another search path.
        let query = with_schemas_of_types(&*self.query, &catalog.types);
        let query = with_schemas_of_tables(with_schemas_in_quotes(query, catalog), catalog);
        let sql = query.to_string();
        let is_same = |sql: &str| matches!(parse_view(sql), Ok(view) if view.query == query);
        if !is_same(&sql) {
            // What is stored must mean the same.
            return Err(SqlError::unsupported("a view with this query"));
        }
        let seen = Rc::default();
        let mut tables = Tables::new(catalog);
        tables.views.seen = Some(Rc::clone(&seen));
        let mut params = Vec::new();
        let select = plan_subquery(&query, &tables, &mut params, &mut Vec::new())?;
        if !params.is_empty() {
            let message = "a view can't have parameters such as $1";
            return Err(SqlError::new(code::NO_PARAMETER, message));
        }
        if self.columns.len() > select.columns.len() {
            let message = "CREATE VIEW specifies more column names than columns";
            return Err(SqlError::new(code::SYNTAX, message));
        }
        let mut columns: Vec<Column> = Vec::new();
        for (index, column) in select.columns.iter().enumerate() {
            let name = self.columns.get(index).unwrap_or(&column.name);
            if columns.iter().any(|c| c.name == *name) {
                let message = format!("column \"{name}\" specified more than once");
                return Err(SqlError::new(code::DUPLICATE_COLUMN, message));
            }
            columns.push(view::column(name, column.ty));
        }
        if columns.is_empty() {
            return Err(SqlError::unsupported("a view without columns"));
        }
        drop(tables);
        Ok(NewView {
            columns,
            reads: seen.take(),
            sql,
            about: Arc::default(),
        })
    }

    /// Fails if the view can't take the place of another one, whose readers must not notice.
    pub fn check_replaces(
        &self,
        old: &View,
        new: &NewView,
        catalog: &Catalog,
    ) -> Result<(), SqlError> {
        let mut later = new.columns.iter();
        for old in &old.new.columns {
            let message = match later.next() {
                None => "cannot drop columns from view".into(),
                Some(new) if new.name != old.name => format!(
                    "cannot change name of view column \"{}\" to \"{}\"",
                    old.name, new.name
                ),
                Some(new) if new.ty != old.ty => format!(
                    "cannot change data type of view column \"{}\" from {} to {}",
                    old.name, old.ty, new.ty
                ),
                Some(_) => continue,
            };
            return Err(SqlError::new(code::BAD_TABLE, message));
        }
        let mut readers = catalog.views_of(&[&self.name]).into_iter();
        if new.reads(&self.name) || readers.any(|reader| new.reads(&reader.name)) {
            let message = format!(
                "infinite recursion detected in rules for relation \"{}\"",
                self.name
            );
            return Err(SqlError::new("42P17", message));
        }
        Ok(())
    }
}

impl Tables<'_> {
    /// Whether the query is that of a view, which can be older than the names of the tables.
    pub(super) fn is_in_view(&self) -> bool {
        self.views.within.is_some()
    }

    /// A table or view of the database.
    pub(super) fn find_lasting(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> Result<Relation, SqlError> {
        let known = match &self.views.within {
            Some(view) => match view.new.read(schema, name) {
                Some(read) => Some(read),
                None => return Err(SqlError::no_table(&self.catalog.resolve(schema, name))),
            },
            None => None,
        };
        // It can have got the name of a system table later.
        let system = match known {
            Some(_) => None,
            None => self.catalog.system_table(schema, name),
        };
        let current = match known {
            Some(read) => read.table.clone(),
            None => self.catalog.resolve(schema, name),
        };
        let mut found = match (self.catalog.view(&current), known) {
            _ if system.is_some() => self.catalog.find(schema, name)?,
            (Some(view), _) => Relation::Query(Arc::new(self.expand(view)?)),
            (None, known) => match self.catalog.sequence_named(&current) {
                Some(sequence) => {
                    if self.views.seen.is_some() {
                        return Err(SqlError::unsupported("a view of a sequence"));
                    }
                    Relation::Computed(Arc::new(Computed::of_sequence(sequence)))
                }
                None if known.is_some() => Relation::Table(self.catalog.table_named(&current)?),
                None => self.catalog.find(schema, name)?,
            },
        };
        if !matches!(found, Relation::Schema(_)) {
            needs::note(Need {
                by: self.views.within.as_ref().map(|view| view.name.clone()),
                ..Need::of(&current, Rights::SELECT)
            });
        }
        if let Some(seen) = &self.views.seen {
            if matches!(found, Relation::Schema(_)) {
                return Err(SqlError::unsupported("a view of a system table"));
            }
            let mut seen = seen.borrow_mut();
            let written = Read::written(schema, name);
            if !seen.iter().any(|read| read.name == written) {
                seen.push(Read {
                    name: written,
                    table: current,
                    columns: found.columns().iter().map(|c| c.name.clone()).collect(),
                });
            }
        }
        if let Some(known) = known {
            found = known.fit(found, self.views.forbidden);
        }
        Ok(found)
    }

    fn expand(&self, view: &Arc<View>) -> Result<Derived, SqlError> {
        let parsed = view.parsed()?;
        let selects = self.views.selects.get() + parsed.selects;
        let depth = self.views.depth + parsed.depth;
        if selects > MAX_SELECTS || depth > MAX_DEPTH {
            let message = format!(
                "the views in this statement, up to \"{}\", are too many",
                view.name
            );
            return Err(SqlError::new(code::TOO_COMPLEX, message).hint(format!(
                "Together, they can have {MAX_SELECTS} queries, and {MAX_DEPTH} parts within each other."
            )));
        }
        self.views.selects.set(selects);
        let mut tables = Tables::new(self.catalog);
        tables.types = self.catalog.types_in_views();
        tables.for_sets = self.for_sets.clone();
        tables.views = Views {
            selects: self.views.selects.clone(),
            depth,
            within: Some(view.clone()),
            seen: None,
            forbidden: self.views.forbidden,
        };
        let select = plan_subquery(&parsed.query, &tables, &mut Vec::new(), &mut Vec::new())?;
        let types = select.columns.iter().map(|c| c.ty);
        if !types.eq(view.new.columns.iter().map(|c| c.ty)) {
            let message = format!("the view \"{}\" would get other columns", view.name);
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        let names = view.new.columns.iter().map(|c| c.name.clone());
        let derived = Derived::new(view.name.plain().into(), select, names.collect())?;
        Ok(Derived {
            view: Some(view.name.clone()),
            ..derived
        })
    }
}

/// Fails if a view doesn't work any more with these tables, or if it uses one of the forbidden columns.
pub(in crate::sql) fn check_view(
    view: &View,
    catalog: &Catalog,
    forbidden: Option<&Forbidden>,
) -> Result<(), SqlError> {
    let mut tables = Tables::new(catalog);
    tables.views.forbidden = forbidden;
    let (schema, name) = (view.name.schema(), view.name.plain());
    tables.find_lasting(Some(schema), name).map(|_| ())
}
