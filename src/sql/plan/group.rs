//! The keys of `GROUP BY`, also with `GROUPING SETS`, `ROLLUP` and `CUBE`.

use sqlparser::ast::{self, Expr as Ast};

use super::query::{output_alias, position};
use crate::sql::bind::{Binder, Grouping, Typed, function_name};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::value::Type;

/// As many as in Postgres.
const MAX_SETS: usize = 4096;
const MAX_CUBE: usize = 12;

/// The expressions of a set.
type Set<'a> = Vec<&'a Ast>;

/// Resolves the keys. `items` is what the query returns.
pub(super) fn plan_groups(
    group_by: &[Ast],
    items: &[(Ast, String)],
    binder: &mut Binder,
) -> Result<Grouping, SqlError> {
    let mut sets: Vec<Set> = vec![Vec::new()];
    for e in group_by {
        // A row belongs to each combination of these sets and those before.
        let more = sets_of(e)?;
        if sets.len() * more.len() > MAX_SETS {
            let message = format!("too many grouping sets present (maximum {MAX_SETS})");
            return Err(SqlError::new(code::TOO_COMPLEX, message));
        }
        let combined = sets.iter().flat_map(|set| {
            more.iter()
                .map(move |other| set.iter().chain(other).copied().collect())
        });
        sets = combined.collect();
    }
    let mut result = Grouping::default();
    // The same expression is most often in several sets.
    let mut known: Vec<(&Ast, usize)> = Vec::new();
    for set in sets {
        let mut keys = Vec::with_capacity(set.len());
        for e in set {
            let found = known.iter().find(|(other, _)| std::ptr::eq(*other, e));
            let key = match found {
                Some((_, key)) => *key,
                None => {
                    let key = add_key(e, items, &mut result, binder)?;
                    known.push((e, key));
                    key
                }
            };
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        result.sets.push(keys);
    }
    if result.sets.len() == 1 {
        result.sets.clear();
    } else {
        // Nobody can write something that is taken for this one.
        result
            .keys
            .push(Typed::new(Expr::Row(Vec::new()), Type::Int4));
    }
    Ok(result)
}

fn add_key(
    e: &Ast,
    items: &[(Ast, String)],
    grouping: &mut Grouping,
    binder: &mut Binder,
) -> Result<usize, SqlError> {
    let e = match position(e, items.len(), "GROUP BY")? {
        Some(index) => &items[index].0,
        None => output_alias(e, items, binder).unwrap_or(e),
    };
    if let Some((_, key)) = grouping.with_subqueries.iter().find(|(key, _)| key == e) {
        return Ok(*key);
    }
    let before = binder.subqueries.len();
    let key = binder.bind_key(e)?;
    let index = grouping.keys.len();
    if binder.subqueries.len() > before {
        grouping.with_subqueries.push((e.clone(), index));
    } else if let Some(known) = grouping.keys.iter().position(|k| k.is_identical(&key)) {
        return Ok(known);
    }
    grouping.keys.push(key);
    Ok(index)
}

/// What a part of `GROUP BY` stands for. That is one set, unless it is one of the words for several.
fn sets_of(e: &Ast) -> Result<Vec<Set<'_>>, SqlError> {
    Ok(match e {
        Ast::Rollup(list) => rollup(list.iter().map(|set| items_of(set)).collect()),
        Ast::Cube(list) => cube(list.iter().map(|set| items_of(set)).collect())?,
        Ast::GroupingSets(list) => {
            let mut sets = Vec::new();
            for set in list {
                match &set[..] {
                    // Within the others, the parser takes these for functions.
                    [Ast::Function(f)] if let Some((name, list)) = call_of(f) => {
                        sets.extend(match name {
                            "rollup" => rollup(list),
                            _ => cube(list)?,
                        });
                    }
                    set => sets.push(items_of(set)),
                }
            }
            sets
        }
        e => vec![items_of(std::slice::from_ref(e))],
    })
}

fn rollup(list: Vec<Set>) -> Vec<Set> {
    let first = |count: usize| list[..count].concat();
    (0..=list.len()).rev().map(first).collect()
}

fn cube(list: Vec<Set>) -> Result<Vec<Set>, SqlError> {
    if list.len() > MAX_CUBE {
        let message = format!("CUBE is limited to {MAX_CUBE} elements");
        return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
    }
    let some = |chosen: usize| {
        let is_chosen = |(i, _): &(usize, &Set)| chosen >> i & 1 == 1;
        let chosen = list.iter().enumerate().filter(is_chosen);
        chosen.flat_map(|(_, set)| set.iter().copied()).collect()
    };
    Ok((0..1 << list.len()).rev().map(some).collect())
}

/// The name and the arguments, if it is `rollup` or `cube`.
fn call_of(function: &ast::Function) -> Option<(&'static str, Vec<Set<'_>>)> {
    let name = function_name(&function.name)?;
    let name = ["rollup", "cube"].into_iter().find(|n| *n == name)?;
    let ast::FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let args = list.args.iter().map(|arg| match arg {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
            Some(items_of(std::slice::from_ref(e)))
        }
        _ => None,
    });
    Some((name, args.collect::<Option<_>>()?))
}

/// `(a, b)` is the same as without the parentheses.
fn items_of(list: &[Ast]) -> Set<'_> {
    let items = list.iter().flat_map(|mut e| {
        while let Ast::Nested(inner) = e {
            e = inner;
        }
        match e {
            Ast::Tuple(items) => &items[..],
            e => std::slice::from_ref(e),
        }
    });
    items.collect()
}
