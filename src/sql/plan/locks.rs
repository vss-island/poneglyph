//! `FOR UPDATE` in a query within a statement, as in
//! `UPDATE jobs … WHERE id = (SELECT id FROM jobs … FOR UPDATE SKIP LOCKED LIMIT 1)`.

use std::ops::ControlFlow;

use sqlparser::ast::{self, VisitMut, VisitorMut};

use super::with::uses;
use super::{Sql, blank_query};
use crate::sql::bind::name_of;
use crate::sql::error::{SqlError, code};

/// Begins the names of the queries that this moves.
const PREFIX: &str = "rows for update ";

/// Moves the queries with `FOR UPDATE` within a statement to its `WITH`, where each runs once before the rest. Returns `None` if
/// there are none.
pub(super) fn without_inner_locks(sql: &Sql) -> Option<Sql> {
    let mut query = match sql {
        Sql::Query(query) => (**query).clone(),
        Sql::Insert(_) | Sql::Update(_) | Sql::Delete(_) => {
            let mut query = blank_query("SELECT 1");
            let sql = sql.clone();
            query.body = Box::new(match sql {
                Sql::Insert(_) => ast::SetExpr::Insert(sql),
                Sql::Update(_) => ast::SetExpr::Update(sql),
                _ => ast::SetExpr::Delete(sql),
            });
            query
        }
        _ => return None,
    };
    // Somebody could have called something the same.
    if query.to_string().contains(PREFIX) {
        return None;
    }
    let mut moved = Moved::default();
    let mut blank = blank_with().with.expect("it has one");
    // The name in it could be that of a table.
    blank.cte_tables.clear();
    let mut with = query.with.take().unwrap_or(blank);
    let given = std::mem::take(&mut with.cte_tables);
    let mut all = Vec::new();
    for mut cte in given {
        moved.look_in(&mut cte.query);
        all.append(&mut moved.queries);
        all.push(cte);
    }
    moved.look_in(&mut query);
    all.append(&mut moved.queries);
    if moved.count == 0 || moved.is_refused {
        return None;
    }
    with.cte_tables = all;
    query.with = Some(with);
    Some(Sql::Query(Box::new(query)))
}

/// Says it better if such a query can't run by itself.
pub(super) fn about_inner_lock(name: &str, e: SqlError) -> SqlError {
    if name.starts_with(PREFIX) && [code::NO_COLUMN, code::NO_TABLE].contains(&&*e.code) {
        return e.hint("A query with FOR UPDATE can't use columns or names from around it here.");
    }
    e
}

#[derive(Default)]
struct Moved {
    count: usize,
    queries: Vec<ast::Cte>,
    /// The names in the `WITH` of each query around this place.
    around: Vec<Vec<String>>,
    /// Whether one of them is a side of a `UNION` or the like, which can't lock, or needs one of those names. It would find a table
    /// with that name instead.
    is_refused: bool,
}

/// Whether a side of a `UNION` or the like locks rows.
fn locks_in_operation(body: &ast::SetExpr) -> bool {
    let ast::SetExpr::SetOperation { left, right, .. } = body else {
        return false;
    };
    [left, right].into_iter().any(|side| match &**side {
        ast::SetExpr::Query(query) => !query.locks.is_empty(),
        side => locks_in_operation(side),
    })
}

impl Moved {
    fn look_in(&mut self, query: &mut ast::Query) {
        let _ = VisitMut::visit(query, self);
    }
}

impl VisitorMut for Moved {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<()> {
        self.is_refused |= locks_in_operation(&query.body);
        if !self.around.is_empty() && !query.locks.is_empty() {
            let mut names = self.around.iter().flatten();
            self.is_refused |= names.any(|name| uses(&*query, name) > 0);
            self.count += 1;
            let name = format!("{PREFIX}{}", self.count);
            let reader = blank_query(&format!("SELECT * FROM \"{name}\""));
            let mut own = std::mem::replace(query, reader);
            // Those within it come first.
            let around = std::mem::take(&mut self.around);
            self.look_in(&mut own);
            self.around = around;
            let mut with = blank_with();
            let ast::With { cte_tables, .. } = with.with.as_mut().expect("it has one");
            let mut cte = cte_tables.pop().expect("it has one");
            cte.alias.name = ast::Ident::with_quote('"', name);
            cte.query = Box::new(own);
            self.queries.push(cte);
        }
        let with = query.with.iter().flat_map(|with| &with.cte_tables);
        let names = with.map(|cte| name_of(&cte.alias.name));
        self.around.push(names.collect());
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
        self.around.pop();
        ControlFlow::Continue(())
    }
}

fn blank_with() -> ast::Query {
    blank_query("WITH a AS (SELECT 1) SELECT 1")
}
