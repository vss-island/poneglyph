//! Queries with window functions, or with functions that return rows in their output or for each row of other tables.
//!
//! Such a query becomes two. One reads the rows, and groups them if it has to. The other one reads these rows together
//! with the results of the functions from a [`Windowed`], and does what comes after that: `DISTINCT`, `ORDER BY` and
//! `LIMIT`.

use std::sync::Arc;

use super::subquery::columns_of;
use super::{Computed, Derived, Joined, OutputColumn, Select, SetFunction, Source, Subquery};
use crate::sql::bind::{FIRST_SET, FIRST_WINDOW, SetCall, Typed, WindowCall, is_varchar};
use crate::sql::catalog::{Column, Relation};
use crate::sql::expr::Expr;
use crate::sql::value::Type;

/// The rows of a query with the results of window functions.
#[derive(Clone, Debug)]
pub(crate) struct Windowed {
    /// First the results of the functions, then those of `sets`, and then the columns of `rows`.
    pub columns: Vec<Column>,
    pub rows: Select,
    /// These find what they need in the columns of `rows`.
    pub calls: Vec<WindowCall<usize>>,
    /// These make several rows of each one, or none.
    pub sets: Vec<SetCall<usize>>,
    /// Whether a row for which `sets` return nothing is there once, with nulls.
    pub keeps_all: bool,
    /// The columns of `rows` by which every function divides them. A condition on only these leaves out whole
    /// partitions, so it can as well be checked before.
    pub divided_by: Vec<usize>,
}

impl Windowed {
    /// The query after `LATERAL` that a column comes from, and which of its columns that is.
    pub fn shown_by_query(&self, column: usize) -> Option<(&Select, usize)> {
        let set = self.sets.get(column.checked_sub(self.calls.len())?)?;
        let (SetFunction::Field(field), [rows]) = (set.function, &set.args[..]) else {
            return None;
        };
        match self.rows.output.get(*rows)? {
            Expr::Subquery(index) => Some((&self.rows.subqueries.get(*index)?.select, field)),
            _ => None,
        }
    }

    /// The query for the rows, if only those of the result that meet `filter` are needed.
    pub fn rows_for(&self, filter: Option<&Expr>) -> Select {
        let mut rows = self.rows.clone();
        let first = self.calls.len() + self.sets.len();
        let is_whole = |column: usize| {
            let column = column.checked_sub(first);
            column.is_some_and(|column| self.divided_by.contains(&column))
        };
        for mut condition in filter.cloned().into_iter().flat_map(Expr::conditions) {
            if condition.has_only(&is_whole) {
                condition.visit(&mut |e| {
                    if let Expr::Column(index) = e {
                        *index -= first;
                    }
                });
                // What the window functions are for can still leave out the row.
                rows.add_conditions_if(Some(&condition), false);
            }
        }
        rows
    }
}

/// The columns that the first of the two queries returns.
struct Needed<'a> {
    /// The types of the columns that it can use.
    types: &'a [Type],
    output: Vec<Expr>,
    columns: Vec<OutputColumn>,
}

impl Needed<'_> {
    /// Returns the place of the column with this expression.
    fn place(&mut self, e: Typed) -> usize {
        let is_same = |known: &Expr| known.is_identical(&e.expr) && !known.has(Expr::is_random);
        if let Some(index) = self.output.iter().position(is_same) {
            return index;
        }
        let ty = match e.expr {
            Expr::Column(index) => Some(self.types[index]),
            _ => e.ty,
        };
        self.output.push(e.expr);
        let column = OutputColumn::new("?column?", ty.unwrap_or(Type::Text));
        self.columns.push(column);
        self.output.len() - 1
    }
}

impl Select {
    /// Divides a query whose output and order use the results of these window functions and of `sets`. `types` are those of the
    /// columns that both can use, and `subqueries` those of both.
    pub(super) fn with_windows(
        self,
        calls: Vec<WindowCall<Typed>>,
        sets: Vec<SetCall<Typed>>,
        types: &[Type],
        subqueries: &[Subquery],
    ) -> Self {
        let mut rows = Self {
            tables: self.tables,
            joined: self.joined,
            filter: self.filter,
            grouping: self.grouping,
            having: self.having,
            ..Self::nothing()
        };
        let mut result = Self {
            output: self.output,
            columns: self.columns,
            order: self.order,
            distinct_on: self.distinct_on,
            limit: self.limit,
            offset: self.offset,
            ..Self::nothing()
        };
        result.take_subqueries(subqueries);
        let mut needed = Needed {
            types,
            output: Vec::new(),
            columns: Vec::new(),
        };
        let calls: Vec<_> = calls
            .into_iter()
            .map(|call| call.map(&mut |e| needed.place(e)))
            .collect();
        let sets = sets.into_iter().map(|call| SetCall {
            function: call.function,
            args: call.args.into_iter().map(|e| needed.place(e)).collect(),
            ty: call.ty,
        });
        let sets: Vec<_> = sets.collect();
        result.visit(|e| {
            e.visit(&mut |e| {
                if let Expr::Column(index) = e {
                    *index = if let Some(set) = index.checked_sub(FIRST_SET) {
                        calls.len() + set
                    } else if let Some(call) = index.checked_sub(FIRST_WINDOW) {
                        call
                    } else {
                        let (expr, ty) = (Expr::Column(*index), None);
                        calls.len() + sets.len() + needed.place(Typed::maybe(expr, ty))
                    };
                }
            });
        });
        let of_calls = calls.iter().map(|call| Column::new("?column?", call.ty));
        let of_sets = sets.iter().map(|call| Column::new("?column?", call.ty));
        let of_rows = needed.columns.iter().map(|c| Column::new(&c.name, c.ty));
        let columns = of_calls.chain(of_sets).chain(of_rows).collect();
        let divides = |index: &usize| {
            // Equal numbers can look different, and a condition can tell.
            !needed.columns[*index].ty.has_equal_forms()
                && calls.iter().all(|c| c.window.partition.contains(index))
        };
        let divided_by = (0..needed.output.len()).filter(divides).collect();
        rows.output = needed.output;
        rows.columns = needed.columns;
        rows.take_subqueries(subqueries);
        result.tables = vec![Relation::Windowed(Arc::new(Windowed {
            columns,
            rows,
            calls,
            sets,
            keeps_all: false,
            divided_by,
        }))];
        result
    }

    /// Takes those of these subqueries that its expressions use, and gives them new numbers. It has none yet.
    pub(in crate::sql) fn take_subqueries(&mut self, all: &[Subquery]) {
        let mut used = Vec::new();
        self.visit(|e| used.extend(e.subqueries()));
        let mut next = 0;
        while let Some(index) = used.get(next) {
            // What one needs from the row can have another one.
            let args = all[*index].args.iter();
            let more: Vec<_> = args.flat_map(Expr::subqueries).collect();
            used.extend(more);
            next += 1;
        }
        used.sort_unstable();
        used.dedup();
        self.subqueries = used.iter().map(|index| all[*index].clone()).collect();
        self.visit(|e| {
            e.visit(&mut |e| {
                if let Expr::Subquery(index) | Expr::InSubquery(_, index) = e {
                    *index = used.binary_search(index).expect("it was found above");
                }
            });
        });
    }
}

impl Derived {
    /// Runs a function for each row of these tables. The result has the columns of the tables and then those of the function.
    /// `on` leaves out some of its rows, and with `keeps_all`, those for which there is nothing are there with nulls.
    /// `subqueries` are those of all these expressions.
    pub(super) fn for_each_row(
        (tables, joined): (Vec<Relation>, Joined),
        function: &Computed,
        keeps_all: bool,
        on: Option<Expr>,
        subqueries: &[Subquery],
    ) -> Self {
        let Source::Function {
            function: kind,
            args,
            is_numbered,
        } = &function.source
        else {
            unreachable!("it is a function");
        };
        let columns = |list: &[Column]| -> Vec<_> {
            let list = list.iter().map(|c| OutputColumn {
                is_varchar: is_varchar(c),
                ..OutputColumn::new(&c.name, c.ty)
            });
            list.collect()
        };
        let mut rows = Select {
            columns: tables.iter().flat_map(|t| columns(t.columns())).collect(),
            tables,
            joined: Some(joined),
            ..Select::nothing()
        };
        let count = rows.columns.len();
        rows.output = (0..count).map(Expr::Column).chain(args.clone()).collect();
        let mut all = rows.columns.clone();
        all.extend(columns(&function.columns));
        // Nobody looks at the types of the arguments.
        let arg = |_: &Expr| OutputColumn::new("?column?", Type::Text);
        rows.columns.extend(args.iter().map(arg));
        rows.take_subqueries(subqueries);

        let args: Vec<_> = (count..count + args.len()).collect();
        let mut calls: Vec<_> = match kind {
            // Each array has its own column.
            SetFunction::Unnest => args.iter().map(|arg| (*kind, vec![*arg])).collect(),
            SetFunction::Rows => (0..function.columns.len())
                .map(|index| (SetFunction::Field(index), args.clone()))
                .collect(),
            _ => vec![(*kind, args)],
        };
        if *is_numbered {
            calls.push((SetFunction::Position, Vec::new()));
        }
        let calls = calls.into_iter().zip(&function.columns);
        let sets: Vec<_> = calls
            .map(|((function, args), column)| SetCall {
                function,
                args,
                ty: column.ty,
            })
            .collect();
        let of_sets = function.columns.iter().cloned();
        let of_rows = rows.columns.iter().map(|c| Column::new(&c.name, c.ty));
        let mut select = Select {
            output: (0..all.len()).map(Expr::Column).collect(),
            columns: all,
            filter: on,
            ..Select::nothing()
        };
        select.take_subqueries(subqueries);
        select.visit(|e| {
            e.visit(&mut |e| {
                if let Expr::Column(index) = e {
                    *index = match index.checked_sub(count) {
                        Some(set) => set,
                        None => sets.len() + *index,
                    };
                }
            });
        });
        select.tables = vec![Relation::Windowed(Arc::new(Windowed {
            columns: of_sets.chain(of_rows).collect(),
            rows,
            calls: Vec::new(),
            sets,
            keeps_all,
            divided_by: (0..count).collect(),
        }))];
        Self {
            view: None,
            name: function.name.clone(),
            columns: columns_of(&select),
            select,
        }
    }
}
