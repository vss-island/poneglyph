//! `WITH RECURSIVE`: a query that reads its own rows.
//!
//! It is a `UNION` of two. The first one gives the first rows. The second one, the step, reads the query itself, and
//! there it sees only the rows that came last. It runs until nothing new comes.

use std::sync::Arc;

use sqlparser::ast::{self, SetExpr, SetOperator, SetQuantifier};

use super::operation::plan_input;
use super::with::{Named, Reader, uses};
use super::{
    Derived, JoinKind, Joined, Operation, OperationKind, OutputColumn, Select, Tables, blank_query,
};
use crate::sql::bind::{Around, Binder, Scope};
use crate::sql::catalog::Relation;
use crate::sql::error::{SqlError, code};
use crate::sql::value::Type;

/// How a query in `WITH` goes on from its first rows.
#[derive(Clone, Debug)]
pub(crate) struct Step {
    pub select: Select,
    /// What the step reads, which are the rows that came last.
    pub last: Arc<Named>,
    /// Whether rows that were there before count too. Otherwise they end the search, as in a graph with a circle.
    pub is_all: bool,
}

/// Resolves a query in `WITH` that names itself. Its columns get these names.
pub(super) fn plan_recursive(
    query: &ast::Query,
    name: &str,
    names: Vec<String>,
    tables: &Tables,
    params: &mut Vec<Option<Type>>,
    around: &mut Vec<Around>,
) -> Result<(Derived, Step), SqlError> {
    let wrong = |message: String| SqlError::new(code::RECURSION, message);
    let mut plain = blank_query("SELECT 1");
    plain.body.clone_from(&query.body);
    if plain != *query {
        let what = "WITH, ORDER BY, LIMIT or FOR UPDATE for all of a recursive query";
        return Err(SqlError::unsupported(what));
    }
    let SetExpr::SetOperation {
        op: SetOperator::Union,
        set_quantifier,
        left,
        right,
    } = &*query.body
    else {
        return Err(wrong(format!(
            "recursive query \"{name}\" does not have the form non-recursive-term UNION [ALL] \
             recursive-term"
        )));
    };
    let is_all = match set_quantifier {
        SetQuantifier::All => true,
        SetQuantifier::None | SetQuantifier::Distinct => false,
        other => return Err(SqlError::unsupported(format!("UNION {other}"))),
    };
    let reference = format!("recursive reference to query \"{name}\"");
    if uses(&**left, name) > 0 {
        let message = format!("{reference} must not appear within its non-recursive term");
        return Err(wrong(message));
    }
    if uses(&**right, name) > 1 {
        return Err(wrong(format!("{reference} must not appear more than once")));
    }

    let mut first = plan_input(left, tables, params, around)?;
    let mut binder = Binder::new(params, around, Scope::default(), None);
    for index in 0..first.select.columns.len() {
        let ty = first.type_of(index).unwrap_or(Type::Text);
        first.convert(index, ty, &mut binder)?;
    }
    let first = Derived::new(name.to_string(), first.select, names)?;

    let last = Arc::new(Named {
        name: name.to_string(),
        columns: first.columns.clone(),
        has_rows: true,
    });
    let reader = Relation::With(Reader {
        of: last.clone(),
        rows: None,
    });
    let tables = tables.and(name.to_string(), reader);
    let mut step = plan_input(right, &tables, params, around)?;
    if step.select.columns.len() != first.columns.len() {
        let message = "each UNION query must have the same number of columns";
        return Err(SqlError::new(code::SYNTAX, message));
    }
    let mut binder = Binder::new(params, around, Scope::default(), None);
    for (index, column) in first.columns.iter().enumerate() {
        let types = [Some(column.ty), step.type_of(index)];
        let ty = Binder::common_type(types, "UNION")?;
        if ty != column.ty {
            let message = format!(
                "recursive query \"{name}\" column {} has type {} in non-recursive term but type \
                 {ty} overall",
                index + 1,
                column.ty
            );
            return Err(SqlError::new(code::TYPE_MISMATCH, message)
                .hint("Cast the output of the non-recursive term to the correct type."));
        }
        step.convert(index, ty, &mut binder)?;
    }
    let mut select = step.select;
    match select.place_of(&last) {
        Place::Fine => {}
        Place::Nowhere => {
            let message = format!("{reference} must not appear within a subquery");
            return Err(wrong(message));
        }
        Place::Nullable => {
            let message = format!("{reference} must not appear within an outer join");
            return Err(wrong(message));
        }
        Place::Compared(name) => {
            let message = format!("{reference} must not appear within {name}");
            return Err(wrong(message));
        }
        Place::Aggregated => {
            let message =
                "aggregate functions are not allowed in a recursive query's recursive term";
            return Err(wrong(message.into()));
        }
    }
    select.columns = first
        .columns
        .iter()
        .map(|c| OutputColumn {
            name: c.name.clone(),
            ty: c.ty,
        })
        .collect();
    Ok((
        first,
        Step {
            select,
            last,
            is_all,
        },
    ))
}

/// Where a step reads the rows that came last.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Place {
    /// In its FROM, or in that of a query there.
    Fine,
    /// Not in FROM.
    Nowhere,
    /// Where an outer join can have nulls instead.
    Nullable,
    /// Where this operation needs all rows, and not only the last ones, to leave out others or to count them.
    Compared(&'static str),
    /// Where the result depends on all rows, and not only on the last ones.
    Aggregated,
}

impl Select {
    fn place_of(&self, of: &Arc<Named>) -> Place {
        for (index, relation) in self.tables.iter().enumerate() {
            let place = match relation {
                Relation::With(reader) if Arc::ptr_eq(&reader.of, of) => Place::Fine,
                Relation::With(reader) => {
                    let mut own = self.with.iter();
                    let own = own.find(|with| Arc::ptr_eq(&with.result, &reader.of));
                    own.map_or(Place::Nowhere, |with| with.select.place_of(of))
                }
                Relation::Query(query) => query.select.place_of(of),
                Relation::Windowed(windowed) => windowed.rows.place_of(of),
                Relation::Operation(operation) => {
                    let places = operation.inputs.iter().map(|input| input.place_of(of));
                    let mut places = places.enumerate();
                    match places.find(|(_, place)| *place != Place::Nowhere) {
                        None => Place::Nowhere,
                        Some((input, Place::Fine)) if operation.compares(input) => {
                            Place::Compared(operation.kind.name())
                        }
                        Some((_, place)) => place,
                    }
                }
                _ => Place::Nowhere,
            };
            if place == Place::Nowhere {
                continue;
            }
            let grouping = self.grouping.as_ref();
            if place == Place::Fine && grouping.is_some_and(|g| !g.aggregates.is_empty()) {
                return Place::Aggregated;
            }
            let joined = self.joined.as_ref();
            if place == Place::Fine && joined.is_some_and(|j| j.can_be_null(index) == Some(true)) {
                return Place::Nullable;
            }
            return place;
        }
        Place::Nowhere
    }
}

impl Operation {
    /// Whether one more row of this input can leave out rows of the others, or make them count.
    fn compares(&self, input: usize) -> bool {
        match self.kind {
            OperationKind::Union => false,
            OperationKind::Intersect => self.is_all,
            OperationKind::Except => self.is_all || input > 0,
        }
    }
}

impl Joined {
    /// Whether there can be nulls instead of a row of this table. `None` if it isn't in here.
    fn can_be_null(&self, table: usize) -> Option<bool> {
        match self {
            Self::Table(index) => (*index == table).then_some(false),
            Self::Join {
                kind, left, right, ..
            } => {
                let of_left = left.can_be_null(table);
                let of_left =
                    of_left.map(|found| found || matches!(kind, JoinKind::Right | JoinKind::Full));
                of_left.or_else(|| {
                    let of_right = right.can_be_null(table);
                    of_right.map(|found| found || matches!(kind, JoinKind::Left | JoinKind::Full))
                })
            }
        }
    }
}
