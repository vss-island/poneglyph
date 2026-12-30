//! Rows in comparisons, such as `(a, b) > (1, 2)` and `(a, b) IN (SELECT …)`.

use sqlparser::ast;

use super::{Binder, Typed, needs_pairs};
use crate::sql::error::{SqlError, code};
use crate::sql::expr::{CompareOp, Expr};
use crate::sql::plan::{Select, SubqueryKind};
use crate::sql::value::Type;

/// As many as in Postgres.
const MAX_ITEMS: usize = 1_664;

type Pair = (Box<Expr>, Box<Expr>);

/// The items of `(a, b)` or `ROW(a, b)`, or `None` if it is something else.
pub(in crate::sql) fn items_of(e: &ast::Expr) -> Option<Vec<&ast::Expr>> {
    match e {
        ast::Expr::Nested(e) => items_of(e),
        ast::Expr::Tuple(items) => Some(items.iter().collect()),
        ast::Expr::Function(call) if call.name.to_string().eq_ignore_ascii_case("row") => {
            let ast::FunctionArguments::List(list) = &call.args else {
                return None;
            };
            let items = list.args.iter().map(|arg| match arg {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
                _ => None,
            });
            items.collect()
        }
        _ => None,
    }
}

/// Joins conditions by `join`. They nest as little as possible, because there can be thousands.
fn joined(mut list: Vec<Expr>, join: fn(Box<Expr>, Box<Expr>) -> Expr) -> Option<Expr> {
    let more = match list.len() {
        0 | 1 => return list.pop(),
        count => list.split_off(count / 2),
    };
    let (a, b) = (joined(list, join)?, joined(more, join)?);
    Some(join(a.into(), b.into()))
}

/// The condition that all of these are true, of which there must be one.
fn all(list: Vec<Expr>) -> Expr {
    joined(list, Expr::And).expect("a row has items")
}

fn unequal() -> SqlError {
    SqlError::new(code::SYNTAX, "unequal number of entries in row expressions")
}

impl Binder<'_> {
    /// Resolves an expression about rows. Returns `None` if it isn't one.
    pub(super) fn bind_about_rows(&mut self, e: &ast::Expr) -> Result<Option<Expr>, SqlError> {
        let negate = |e: Expr, negated| match negated {
            true => Expr::Not(e.into()),
            false => e,
        };
        Ok(Some(match e {
            ast::Expr::BinaryOp { left, op, right } => {
                let Some(op) = super::compare_op(op) else {
                    return Ok(None);
                };
                let Some(a) = items_of(left) else {
                    return Ok(None);
                };
                let a = self.bind_items(&a)?;
                let b = match (items_of(right), &**right) {
                    (Some(b), _) => self.bind_items(&b)?,
                    (None, ast::Expr::Subquery(query)) => {
                        let b = self.bind_row_of(query)?;
                        check_columns(b.len(), a.len())?;
                        b
                    }
                    _ => return Ok(None),
                };
                self.compare_items(op, a, b)?
            }
            ast::Expr::IsDistinctFrom(a, b) | ast::Expr::IsNotDistinctFrom(a, b) => {
                let (Some(a), Some(b)) = (items_of(a), items_of(b)) else {
                    return Ok(None);
                };
                let (a, b) = (self.bind_items(&a)?, self.bind_items(&b)?);
                let pairs = self.pairs(CompareOp::Equal, a, b)?;
                let same = pairs.into_iter().map(|(a, b)| Expr::IsSame(a, b));
                let same = all(same.collect());
                negate(same, matches!(e, ast::Expr::IsDistinctFrom(..)))
            }
            // A row with some nulls is neither.
            ast::Expr::IsNull(row) | ast::Expr::IsNotNull(row) => {
                let Some(items) = items_of(row).filter(|items| !items.is_empty()) else {
                    return Ok(None);
                };
                check_count(items.len())?;
                let is_not = matches!(e, ast::Expr::IsNotNull(_));
                let items = items.into_iter().map(|e| {
                    let (e, _) = self.bind_output(e)?;
                    Ok(negate(Expr::IsNull(e.into()), is_not))
                });
                all(items.collect::<Result<_, SqlError>>()?)
            }
            ast::Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let (Some(row), Some(low), Some(high)) =
                    (items_of(expr), items_of(low), items_of(high))
                else {
                    return Ok(None);
                };
                let row = self.bind_items(&row)?;
                let (low, high) = (self.bind_items(&low)?, self.bind_items(&high)?);
                let low = self.compare_items(CompareOp::GreaterOrEqual, row.clone(), low)?;
                let high = self.compare_items(CompareOp::LessOrEqual, row, high)?;
                negate(Expr::And(low.into(), high.into()), *negated)
            }
            ast::Expr::In {
                expr,
                target,
                negated,
                global: false,
            } => {
                let Some(row) = items_of(expr) else {
                    return Ok(None);
                };
                let row = self.bind_items(&row)?;
                let found = match target {
                    ast::InTarget::List(list) => {
                        // `x IN ((SELECT …))` is a comparison with a value.
                        let Some(rows) = list.iter().map(items_of).collect::<Option<Vec<_>>>()
                        else {
                            return Ok(None);
                        };
                        let rows = rows.iter().map(|items| self.bind_items(items));
                        let rows = rows.collect::<Result<_, _>>()?;
                        self.find_row(row, rows)?
                    }
                    ast::InTarget::Subquery(query) => self.find_row_in(row, query)?,
                    _ => return Ok(None),
                };
                negate(found, *negated)
            }
            ast::Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            }
            | ast::Expr::AllOp {
                left,
                compare_op,
                right,
            } => {
                let is_all = matches!(e, ast::Expr::AllOp { .. });
                let op = super::compare_op(compare_op);
                let (Some(row), ast::Expr::Subquery(query)) = (items_of(left), &**right) else {
                    return Ok(None);
                };
                if op != Some([CompareOp::Equal, CompareOp::NotEqual][usize::from(is_all)]) {
                    let what = if is_all { "ALL" } else { "ANY" };
                    let what = format!("{compare_op} {what} with rows");
                    return Err(SqlError::unsupported(what));
                }
                let row = self.bind_items(&row)?;
                negate(self.find_row_in(row, query)?, is_all)
            }
            _ => return Ok(None),
        }))
    }

    fn bind_items(&mut self, items: &[&ast::Expr]) -> Result<Vec<Typed>, SqlError> {
        check_count(items.len())?;
        items.iter().map(|e| self.bind(e)).collect()
    }

    /// Gives the items at the same place the same type.
    fn pairs(
        &mut self,
        op: CompareOp,
        a: Vec<Typed>,
        b: Vec<Typed>,
    ) -> Result<Vec<Pair>, SqlError> {
        if a.len() != b.len() {
            return Err(unequal());
        }
        let pairs = a.into_iter().zip(b);
        pairs.map(|(a, b)| self.pair(op.sign(), a, b)).collect()
    }

    fn compare_items(
        &mut self,
        op: CompareOp,
        a: Vec<Typed>,
        b: Vec<Typed>,
    ) -> Result<Expr, SqlError> {
        let mut pairs = self.pairs(op, a, b)?;
        if let [_] = pairs[..] {
            let (a, b) = pairs.remove(0);
            return Ok(Expr::Compare(op, a, b));
        }
        if let CompareOp::Equal | CompareOp::NotEqual = op {
            // What finds rows by equal columns knows these.
            let same = pairs
                .into_iter()
                .map(|(a, b)| Expr::Compare(CompareOp::Equal, a, b));
            let same = all(same.collect());
            return Ok(match op {
                CompareOp::Equal => same,
                _ => Expr::Not(same.into()),
            });
        }
        let (a, b) = pairs.into_iter().map(|(a, b)| (*a, *b)).unzip();
        Ok(Expr::Compare(op, Expr::Row(a).into(), Expr::Row(b).into()))
    }

    fn find_row(&mut self, row: Vec<Typed>, rows: Vec<Vec<Typed>>) -> Result<Expr, SqlError> {
        if rows.iter().any(|other| other.len() != row.len()) {
            return Err(unequal());
        }
        let mut is_mixed = false;
        let mut columns = Vec::with_capacity(row.len());
        let mut rest: Vec<_> = rows.iter().map(|row| row.iter()).collect();
        for item in &row {
            let others = rest.iter_mut().map(|row| row.next().expect("just checked"));
            let mut column: Vec<_> = std::iter::once(item).chain(others).cloned().collect();
            is_mixed |= needs_pairs(&mut column);
            columns.push(column);
        }
        if is_mixed {
            let same = rows
                .into_iter()
                .map(|other| self.compare_items(CompareOp::Equal, row.clone(), other));
            let same = same.collect::<Result<_, _>>()?;
            return Ok(joined(same, Expr::Or).expect("a list has items"));
        }
        let mut list = vec![Vec::with_capacity(row.len()); rows.len() + 1];
        for column in columns {
            let (column, _) = self.unify(column, "IN")?;
            for (row, item) in list.iter_mut().zip(column) {
                row.push(item);
            }
        }
        let mut list = list.into_iter().map(Expr::Row);
        let row = list.next().expect("it is the first");
        Ok(Expr::In(row.into(), list.collect()))
    }

    fn find_row_in(&mut self, row: Vec<Typed>, query: &ast::Query) -> Result<Expr, SqlError> {
        let (mut select, args) = self.plan_subquery(query)?;
        check_columns(select.columns.len(), row.len())?;
        // These can name a column of the result.
        if !select.order.is_empty() {
            select = select.within("rows")?;
        }
        let Select {
            output, columns, ..
        } = &mut select;
        let others = output.drain(..).zip(&*columns);
        let others = others.map(|(e, column)| Typed::new(e, column.ty)).collect();
        let pairs = self.pairs(CompareOp::Equal, row, others)?;
        let (row, others): (Vec<_>, Vec<_>) = pairs.into_iter().map(|(a, b)| (*a, *b)).unzip();
        output.push(Expr::Row(others));
        // Nobody sees it, so its type doesn't matter.
        columns.truncate(1);
        columns[0].ty = Type::TEXTS;
        let index = self.add_subquery(select, SubqueryKind::Rows, args);
        Ok(Expr::InSubquery(Expr::Row(row).into(), index))
    }
}

/// Refuses a query that has more or fewer columns than the row that it is compared with.
fn check_columns(count: usize, expected: usize) -> Result<(), SqlError> {
    if count == expected {
        return Ok(());
    }
    let few = if count < expected { "few" } else { "many" };
    let message = format!("subquery has too {few} columns");
    Err(SqlError::new(code::SYNTAX, message))
}

fn check_count(count: usize) -> Result<(), SqlError> {
    if count == 0 {
        return Err(SqlError::unsupported("a row without columns"));
    }
    if count > MAX_ITEMS {
        let message = format!("ROW expressions can have at most {MAX_ITEMS} entries");
        return Err(SqlError::new("54011", message));
    }
    Ok(())
}
