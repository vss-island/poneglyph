//! The keys of `GROUP BY`, also with `GROUPING SETS`, `ROLLUP` and `CUBE`.

use sqlparser::ast::{self, Expr as Ast};

use super::query::{MAX_OUTPUT, output_alias, position};
use crate::sql::bind::{Binder, Grouping, Typed, function_name};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::Expr;
use crate::sql::value::Type;

/// As many as in Postgres.
const MAX_SETS: usize = 4096;
const MAX_CUBE: usize = 12;

/// The positions of the keys of a set, each one once.
type Set = Vec<usize>;

/// Resolves the keys. `items` is what the query returns.
pub(super) fn plan_groups(
    group_by: &[Ast],
    items: &[(Ast, String)],
    binder: &mut Binder,
) -> Result<Grouping, SqlError> {
    let mut keys = Keys {
        items,
        grouping: Grouping::default(),
        binder,
    };
    // What every set has, and the parts that stand for several sets. There can be thousands of the first ones, so they aren't
    // added to each set one by one.
    let mut common = Set::new();
    let (mut several, mut count) = (Vec::new(), 1);
    for e in group_by {
        let mut sets = keys.sets_of(e)?;
        count *= sets.len();
        check_count(count)?;
        match sets.len() {
            1 => add_new(&mut common, &sets.remove(0)),
            _ => several.push(sets),
        }
    }
    let tables = keys.binder.tables;
    let mut sets = vec![common];
    for more in several {
        // A row belongs to each combination of these sets and those before. They have at least the keys that they have now.
        if let Some(tables) = tables {
            let size: usize = sets.iter().map(Set::len).sum();
            tables.check_for_sets(size * more.len())?;
        }
        let combined = sets
            .iter()
            .flat_map(|set| more.iter().map(move |other| union([set, other])));
        sets = combined.collect();
    }
    let mut result = keys.grouping;
    if sets.len() > 1 {
        if let Some(tables) = tables {
            tables.take_for_sets(sets.iter().map(|set| 1 + set.len()).sum())?;
        }
        result.sets = sets;
        // Nobody can write something that is taken for this one.
        result
            .keys
            .push(Typed::new(Expr::Row(Vec::new()), Type::Int4));
    }
    Ok(result)
}

/// Must be called before the sets are made, because a short text can stand for more of them than fit into the memory.
fn check_count(sets: usize) -> Result<(), SqlError> {
    if sets <= MAX_SETS {
        return Ok(());
    }
    let message = format!("too many grouping sets present (maximum {MAX_SETS})");
    Err(SqlError::new(code::TOO_COMPLEX, message))
}

/// The keys found so far.
struct Keys<'a, 'b, 'c> {
    items: &'a [(Ast, String)],
    grouping: Grouping,
    binder: &'b mut Binder<'c>,
}

impl Keys<'_, '_, '_> {
    /// Returns the position of this key, which can be there already.
    fn add(&mut self, e: &Ast) -> Result<usize, SqlError> {
        let e = match position(e, self.items.len(), "GROUP BY")? {
            Some(index) => &self.items[index].0,
            None => output_alias(e, self.items, self.binder).unwrap_or(e),
        };
        let grouping = &mut self.grouping;
        if let Some((_, key)) = grouping.with_subqueries.iter().find(|(key, _)| key == e) {
            return Ok(*key);
        }
        let before = self.binder.subqueries.len();
        let key = self.binder.bind_key(e)?;
        let index = grouping.keys.len();
        if self.binder.subqueries.len() > before {
            grouping.with_subqueries.push((e.clone(), index));
        } else if let Some(known) = grouping.keys.iter().position(|k| k.is_identical(&key)) {
            return Ok(known);
        }
        if index >= MAX_OUTPUT {
            let message = format!("a query can have at most {MAX_OUTPUT} keys in GROUP BY");
            return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
        }
        grouping.keys.push(key);
        Ok(index)
    }

    /// `(a, b)` is the same as without the parentheses, also within others.
    fn set_of(&mut self, list: &[Ast]) -> Result<Set, SqlError> {
        let mut set = Vec::new();
        let mut rest: Vec<&Ast> = list.iter().rev().collect();
        while let Some(e) = rest.pop() {
            match e {
                Ast::Nested(inner) => rest.push(inner),
                Ast::Tuple(items) => rest.extend(items.iter().rev()),
                e => add_new(&mut set, &[self.add(e)?]),
            }
        }
        Ok(set)
    }

    /// What a part of `GROUP BY` stands for. That is one set, unless it is one of the words for several.
    fn sets_of(&mut self, e: &Ast) -> Result<Vec<Set>, SqlError> {
        let list = match e {
            Ast::Rollup(list) => return self.rollup(list.iter().map(|set| &set[..])),
            Ast::Cube(list) => return self.cube(list.iter().map(|set| &set[..])),
            Ast::GroupingSets(list) => list,
            e => return Ok(vec![self.set_of(std::slice::from_ref(e))?]),
        };
        let mut sets = Vec::new();
        for set in list {
            match &set[..] {
                // Within the others, the parser takes these for functions.
                [Ast::Function(f)] if let Some((is_cube, list)) = call_of(f) => {
                    let list = list.into_iter().map(std::slice::from_ref);
                    sets.extend(match is_cube {
                        true => self.cube(list)?,
                        false => self.rollup(list)?,
                    });
                }
                set => sets.push(self.set_of(set)?),
            }
            check_count(sets.len())?;
        }
        Ok(sets)
    }

    fn rollup<'e>(
        &mut self,
        list: impl ExactSizeIterator<Item = &'e [Ast]>,
    ) -> Result<Vec<Set>, SqlError> {
        check_count(list.len() + 1)?;
        let mut sets = vec![Vec::new()];
        for more in list {
            let more = self.set_of(more)?;
            sets.push(union([&sets[sets.len() - 1], &more]));
        }
        sets.reverse();
        Ok(sets)
    }

    fn cube<'e>(
        &mut self,
        list: impl ExactSizeIterator<Item = &'e [Ast]>,
    ) -> Result<Vec<Set>, SqlError> {
        if list.len() > MAX_CUBE {
            let message = format!("CUBE is limited to {MAX_CUBE} elements");
            return Err(SqlError::new(code::TOO_MANY_COLUMNS, message));
        }
        let list = list.map(|set| self.set_of(set));
        let list = list.collect::<Result<Vec<_>, _>>()?;
        let some = |chosen: usize| {
            let is_chosen = |(i, _): &(usize, &Set)| chosen >> i & 1 == 1;
            let chosen = list.iter().enumerate().filter(is_chosen);
            union(chosen.map(|(_, set)| set))
        };
        Ok((0..1 << list.len()).rev().map(some).collect())
    }
}

/// Adds the keys that aren't there yet. It's quick for a few of them.
fn add_new(set: &mut Set, keys: &[usize]) {
    for key in keys {
        if !set.contains(key) {
            set.push(*key);
        }
    }
}

/// The keys of all of these.
fn union<'a>(sets: impl IntoIterator<Item = &'a Set>) -> Set {
    let mut seen = [false; MAX_OUTPUT];
    let keys = sets.into_iter().flatten().copied();
    keys.filter(|key| !std::mem::replace(&mut seen[*key], true))
        .collect()
}

/// Whether it is `cube`, and the arguments, if it is `rollup` or `cube`.
fn call_of(function: &ast::Function) -> Option<(bool, Vec<&Ast>)> {
    let is_cube = match &*function_name(&function.name)? {
        "rollup" => false,
        "cube" => true,
        _ => return None,
    };
    let ast::FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let args = list.args.iter().map(|arg| match arg {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    });
    Some((is_cube, args.collect::<Option<_>>()?))
}
