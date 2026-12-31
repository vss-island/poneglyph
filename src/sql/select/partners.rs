//! Turns `EXISTS`, `NOT EXISTS` and `IN` with a subquery into joins that only ask whether a row has a partner.
//!
//! So both sides are read once at the same time, as in any other join, and nothing has to be done for each row of the query
//! around the subquery. That works for subqueries that compare one of their columns with that row by `=`. The others stay,
//! see [`super::dependent`].

use super::*;
use crate::sql::plan::{JoinKind, Joined, Subquery, SubqueryKind};

/// No plan has more tables than this, also with those of its subqueries.
const MAX_TABLES: usize = 100;

/// The same query with such joins, or nothing if none of its subqueries can be one.
pub(in crate::sql) fn joined(select: &Select) -> Option<Select> {
    let can_be = |s: &Subquery| {
        let is_known = matches!(s.kind, SubqueryKind::Exists | SubqueryKind::Set);
        is_known && s.is_dependent()
    };
    if select.tables.is_empty() || !select.subqueries.iter().any(can_be) {
        return None;
    }
    let mut select = select.clone();
    // It may run again in another way.
    if select.is_random() {
        return None;
    }
    if let [Relation::Table(table)] = &mut select.tables[..]
        && !table.shows_time
    {
        // What changes a row asks for its time, as the column after the last one. Another table comes there now.
        *table = Arc::new(table.with_time());
    }
    let (mut others, mut has_found) = (Vec::new(), false);
    for condition in select.filter.take().into_iter().flat_map(Expr::conditions) {
        match Partner::of(&condition, &select) {
            Some(partner) => {
                partner.join(&mut select);
                has_found = true;
            }
            None => others.push(condition),
        }
    }
    select.filter = Expr::all(others);
    has_found.then(|| {
        forget_unused(&mut select);
        select
    })
}

/// The tables of a subquery on their way into the query around it.
struct Partner {
    kind: JoinKind,
    tables: Vec<Relation>,
    joined: Joined,
    on: Vec<Expr>,
}

impl Partner {
    fn of(condition: &Expr, around: &Select) -> Option<Self> {
        let (kind, index, wanted) = match condition {
            Expr::Subquery(index) => (JoinKind::Semi, *index, None),
            Expr::InSubquery(e, index) => (JoinKind::Semi, *index, Some(&**e)),
            Expr::Not(e) => match **e {
                Expr::Subquery(index) => (JoinKind::Anti, index, None),
                // With a null among the values, `NOT IN` is something else.
                _ => return None,
            },
            _ => return None,
        };
        let Subquery {
            select,
            kind: of,
            args,
        } = &around.subqueries[index];
        let fits = match of {
            SubqueryKind::Exists => wanted.is_none(),
            SubqueryKind::Set => wanted.is_some(),
            _ => false,
        };
        // It can have some of its own.
        let within = match select.subqueries.is_empty() {
            true => None,
            false => Some(joined(select)?),
        };
        let select = within.as_ref().unwrap_or(select);
        let is_one = |e: &Expr| matches!(e, Expr::Const(Value::Int(n)) if *n > 0);
        let is_plain = select.with.is_empty()
            && select.subqueries.is_empty()
            && select.grouping.is_none()
            && select.having.is_none()
            && select.offset.is_none()
            && select.distinct_on == 0
            // One row is as good as many, but not for `IN`.
            && (select.limit.as_ref()).is_none_or(|e| wanted.is_none() && is_one(e))
            && !select.tables.is_empty()
            && around.tables.len() + select.tables.len() <= MAX_TABLES;
        let has_others = |e: &Expr| !e.subqueries().is_empty();
        if !fits || !is_plain || args.iter().chain(wanted).any(has_others) {
            return None;
        }
        let mut select = select.clone();
        // Nobody sees its output, but others can fail.
        let is_simple = |e: &Expr| matches!(e, Expr::Const(_) | Expr::Column(_));
        if wanted.is_none() && !select.output.iter().all(is_simple) {
            return None;
        }
        let is_outer = |e: &Expr| e.has(|e| matches!(e, Expr::Outer(_)));
        let mut needs_outer = false;
        if let Some(joined) = &mut select.joined {
            joined.visit(&mut |e| needs_outer |= is_outer(e));
        }
        select.visit_tables(|e| needs_outer |= is_outer(e));
        select.visit_inner(|inner| needs_outer |= inner.needs_outer());
        if needs_outer {
            return None;
        }

        let conditions = select.filter.take().into_iter().flat_map(Expr::conditions);
        let mut on: Vec<_> = conditions.collect();
        // `equal` is the one that finds the partners.
        let is_own = |e: &Expr| !is_outer(e) && !e.columns().is_empty();
        let is_around = |e: &Expr| {
            let of_row = |e: &Expr| matches!(e, Expr::Outer(i) if !args[*i].columns().is_empty());
            e.columns().is_empty() && e.has(of_row)
        };
        let is_link = |e: &Expr| {
            matches!(e, Expr::Compare(CompareOp::Equal, a, b)
                if is_own(a) && is_around(b) || is_own(b) && is_around(a))
        };
        if !on.iter().any(is_link) {
            return None;
        }
        let first: usize = around.tables.iter().map(|t| t.columns().len()).sum();
        let mut shift = |e: &mut Expr| {
            e.visit(&mut |e| {
                if let Expr::Column(index) = e {
                    *index += first;
                }
            });
        };
        on.iter_mut().for_each(&mut shift);
        for e in &mut on {
            e.visit(&mut |e| {
                if let Expr::Outer(index) = e {
                    *e = args[*index].clone();
                }
            });
        }
        if let Some(wanted) = wanted {
            let [output] = &mut select.output[..] else {
                return None;
            };
            if is_outer(output) {
                return None;
            }
            shift(output);
            let output = std::mem::replace(output, Expr::Const(Value::Null));
            on.push(Expr::Compare(
                CompareOp::Equal,
                output.into(),
                wanted.clone().into(),
            ));
        }
        let mut joined = select.joined.take().unwrap_or(Joined::Table(0));
        move_tables(&mut joined, around.tables.len(), &mut shift);
        Some(Self {
            kind,
            tables: select.tables,
            joined,
            on,
        })
    }

    fn join(self, select: &mut Select) {
        let left = select.joined.take().unwrap_or(Joined::Table(0));
        select.joined = Some(Joined::Join {
            kind: self.kind,
            left: left.into(),
            right: self.joined.into(),
            on: Expr::all(self.on),
        });
        select.tables.extend(self.tables);
    }
}

/// Gives the tables other numbers, because there are so many before them, and `shift` does the same for the columns.
fn move_tables(joined: &mut Joined, count: usize, shift: &mut impl FnMut(&mut Expr)) {
    match joined {
        Joined::Table(index) => *index += count,
        Joined::Join {
            left, right, on, ..
        } => {
            move_tables(left, count, shift);
            move_tables(right, count, shift);
            on.iter_mut().for_each(shift);
        }
    }
}

/// Leaves out the subqueries that no expression needs any more.
fn forget_unused(select: &mut Select) {
    let mut used = BTreeSet::new();
    select.visit(|e| used.extend(e.subqueries()));
    let mut numbers = HashMap::new();
    let all = std::mem::take(&mut select.subqueries);
    for (index, subquery) in all.into_iter().enumerate() {
        if used.contains(&index) {
            numbers.insert(index, select.subqueries.len());
            select.subqueries.push(subquery);
        }
    }
    select.visit(|e| {
        e.visit(&mut |e| {
            if let Expr::Subquery(index) | Expr::InSubquery(_, index) = e {
                *index = numbers[&*index];
            }
        });
    });
}
