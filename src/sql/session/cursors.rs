//! `DECLARE`, `FETCH`, `MOVE` and `CLOSE`. A cursor has all rows of its query in memory from the start, so what others
//! change later can't be seen in it. That is the same as for a query without a cursor, but the client gets them in parts.

use std::collections::HashMap;

use sqlparser::ast::Statement;

use super::{Outcome, Session};
use crate::sql::error::{SqlError, code};
use crate::sql::interrupt::Steps;
use crate::sql::memory::{Reserved, size_of_values};
use crate::sql::plan::{Declaration, Direction, FetchPlan, OutputColumn, Plan, read_fetch};
use crate::sql::value::Value;

/// Those of a transaction, or those of the session that were made `WITH HOLD`.
#[derive(Debug, Default)]
pub(super) struct Cursors {
    by_name: HashMap<String, Cursor>,
    /// How many there have been.
    count: usize,
}

#[derive(Debug)]
struct Cursor {
    /// How many there were before it, to find those that are newer than a savepoint.
    number: usize,
    columns: Vec<OutputColumn>,
    rows: Vec<Vec<Value>>,
    /// What the rows take. It counts until the cursor is closed.
    _memory: Reserved,
    /// The row that was fetched last, counted from 1. 0 is before the first row, and one more than there are rows is behind
    /// the last one.
    place: usize,
    is_held: bool,
    is_one_way: bool,
}

impl Cursors {
    fn add(&mut self, name: &str, mut cursor: Cursor) {
        cursor.number = self.count;
        self.count += 1;
        self.by_name.insert(name.into(), cursor);
    }

    /// What a savepoint has to know.
    pub fn mark(&self) -> usize {
        self.count
    }

    /// Closes those that were made after a savepoint. The others stay where they are.
    pub fn go_back(&mut self, mark: usize) {
        self.by_name.retain(|_, cursor| cursor.number < mark);
    }

    /// Adds those of a transaction that stay after its commit.
    pub fn hold(&mut self, of_transaction: Self) {
        let mut held: Vec<_> = of_transaction.by_name.into_iter().collect();
        held.retain(|(_, cursor)| cursor.is_held);
        for (name, cursor) in held {
            self.add(&name, cursor);
        }
    }
}

impl Cursor {
    /// Goes to other rows and returns their places, counted from 0.
    fn go(&mut self, direction: Direction, is_move: bool) -> Result<Vec<usize>, SqlError> {
        let count = self.rows.len();
        let end = count + 1;
        // Where so many steps lead, which is at most one more than there are rows.
        let after = |place: usize, steps: u64| {
            let steps = usize::try_from(steps).unwrap_or(usize::MAX);
            place.saturating_add(steps).min(end)
        };
        let before = |place: usize, steps: u64| {
            let steps = usize::try_from(steps).unwrap_or(usize::MAX);
            place.saturating_sub(steps)
        };
        let is_row = |place: &usize| (1..=count).contains(place);
        let (place, found, goes_back) = match direction {
            Direction::Forward(0) | Direction::Backward(0) | Direction::Relative(0) => {
                let found: Vec<_> = Some(self.place).filter(is_row).into_iter().collect();
                // Postgres goes back to read it again.
                let is_back = direction == Direction::Backward(0) || !found.is_empty();
                let goes_back = is_back && !is_move;
                (self.place, found, goes_back)
            }
            Direction::Forward(n) if n > 0 => {
                let place = after(self.place, n.unsigned_abs());
                let found = (self.place + 1..=place).filter(is_row).collect();
                (place, found, false)
            }
            Direction::Backward(n) if n < 0 => {
                return self.go(Direction::Forward(n.saturating_neg()), is_move);
            }
            Direction::Forward(n) | Direction::Backward(n) => {
                let place = before(self.place, n.unsigned_abs());
                let found = (place..self.place).rev().filter(is_row).collect();
                // `MOVE BACKWARD ALL` has nothing to do before the first row.
                let is_nothing = is_move && n == i64::MAX && self.place == 0;
                (place, found, !is_nothing)
            }
            Direction::Absolute(n) => {
                let place = match n < 0 {
                    true => before(end, n.unsigned_abs()),
                    false => after(0, n.unsigned_abs()),
                };
                let found = Some(place).filter(is_row).into_iter().collect();
                let is_back = n.unsigned_abs() <= self.place as u64 && self.place > 0;
                (place, found, n < 0 || is_back)
            }
            Direction::Relative(n) => {
                let place = match n < 0 {
                    true => before(self.place, n.unsigned_abs()),
                    false => after(self.place, n.unsigned_abs()),
                };
                let found = Some(place).filter(is_row).into_iter().collect();
                (place, found, n < 0)
            }
        };
        if goes_back && self.is_one_way {
            let error = SqlError::new(code::NOT_POSSIBLE_NOW, "cursor can only scan forward");
            return Err(error.hint("Declare it with SCROLL option to enable backward scan."));
        }
        self.place = place;
        Ok(found.into_iter().map(|place: usize| place - 1).collect())
    }
}

fn no_cursor(name: &str) -> SqlError {
    let message = format!("cursor \"{name}\" does not exist");
    SqlError::new(code::NO_CURSOR, message)
}

impl Session {
    fn cursor(&self, name: &str) -> Option<&Cursor> {
        let of_transaction = self.transaction.as_ref().map(|open| &open.cursors);
        let all = of_transaction.into_iter().chain([&self.cursors]);
        all.into_iter().find_map(|all| all.by_name.get(name))
    }

    /// The columns of a cursor, if there is one with this name.
    pub fn cursor_columns(&self, name: &str) -> Option<&[OutputColumn]> {
        Some(&self.cursor(name)?.columns)
    }

    /// Plans a `FETCH` or `MOVE`. `None` if it is another statement.
    pub(super) fn plan_fetch(&self, statement: &Statement) -> Option<Result<Plan, SqlError>> {
        let plan = |(name, direction, has_rows): (String, _, bool)| {
            let cursor = self.cursor(&name).ok_or_else(|| no_cursor(&name))?;
            Ok(Plan::Fetch(FetchPlan {
                columns: has_rows.then(|| cursor.columns.clone()),
                direction,
                name,
            }))
        };
        Some(read_fetch(statement)?.and_then(plan))
    }

    pub(super) async fn declare(
        &mut self,
        declaration: &Declaration,
        params: &[Value],
    ) -> Result<Outcome, SqlError> {
        let name = &declaration.name;
        if self.transaction.is_none() && !declaration.is_held {
            let message = "DECLARE CURSOR can only be used in transaction blocks";
            return Err(SqlError::new(code::NO_TRANSACTION, message));
        }
        if self.cursor(name).is_some() {
            let message = format!("cursor \"{name}\" already exists");
            return Err(SqlError::new(code::DUPLICATE_CURSOR, message));
        }
        let outcome = Box::pin(self.run_plan(&declaration.query, params)).await?;
        let Outcome::Rows { columns, rows, .. } = outcome else {
            unreachable!("it is a query");
        };
        let size = rows.iter().map(|row| size_of_values(row)).sum();
        let cursor = Cursor {
            number: 0,
            columns,
            rows,
            _memory: self.db.join_memory.reserve(size)?,
            place: 0,
            is_held: declaration.is_held,
            is_one_way: declaration.is_one_way,
        };
        let cursors = match &mut self.transaction {
            Some(open) => &mut open.cursors,
            None => &mut self.cursors,
        };
        cursors.add(name, cursor);
        Ok(Outcome::Done("DECLARE CURSOR"))
    }

    pub(super) fn fetch(&mut self, fetch: &FetchPlan) -> Result<Outcome, SqlError> {
        let of_transaction = self.transaction.as_mut().map(|open| &mut open.cursors);
        let mut all = of_transaction.into_iter().chain([&mut self.cursors]);
        let cursor = all.find_map(|all| all.by_name.get_mut(&fetch.name));
        let cursor = cursor.ok_or_else(|| no_cursor(&fetch.name))?;
        let is_move = fetch.columns.is_none();
        let before = cursor.place;
        let found = cursor.go(fetch.direction, is_move)?;
        if is_move {
            return Ok(Outcome::Changed {
                tag: "MOVE",
                count: found.len(),
            });
        }
        let mut steps = Steps::new();
        let mut rows = Vec::with_capacity(found.len());
        for i in found {
            if let Err(e) = steps.next() {
                // The client doesn't get any of the rows, so the next one must not go on behind them.
                cursor.place = before;
                return Err(e);
            }
            rows.push(cursor.rows[i].clone());
        }
        Ok(Outcome::Rows {
            tag: "FETCH",
            columns: cursor.columns.clone(),
            rows,
        })
    }

    /// Without a name, all of them.
    pub(crate) fn close_cursor(&mut self, name: Option<&str>) -> Result<Outcome, SqlError> {
        let of_transaction = self.transaction.as_mut().map(|open| &mut open.cursors);
        let mut all = of_transaction.into_iter().chain([&mut self.cursors]);
        let Some(name) = name else {
            all.for_each(|cursors| cursors.by_name.clear());
            return Ok(Outcome::Done("CLOSE CURSOR ALL"));
        };
        let closed = all.find_map(|all| all.by_name.remove(name));
        closed.ok_or_else(|| no_cursor(name))?;
        Ok(Outcome::Done("CLOSE CURSOR"))
    }
}
