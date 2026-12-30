//! Joins the tables of a SELECT, on the node that got the query.
//!
//! Each table is read at most once, all of them at the same time. The shards send only the columns that
//! are needed, and only the rows that meet the conditions on that table alone. When the rows of one
//! table are there and another one is joined by its key, only the rows with those keys are fetched.
//! So `orders JOIN payments ON payments.id = orders.payment WHERE orders.id = …` reads two rows,
//! however many there are.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::Database;
use super::bind::Aggregate;
use super::catalog::Relation;
use super::change::OwnRows;
use super::error::{SqlError, code};
use super::expr::{CompareOp, Expr};
use super::interrupt::Steps;
use super::memory::{Reserved, size_of_values};
use super::plan::{JoinKind, Joined, OutputColumn, Select, SortKey};
use super::select::explain::{self, Explained, Names};
use super::select::{self, Lookup, Part, PartResult, Progress, Reading};
use super::value::Value;

/// The most rows that a join reads from one table, puts together on the way, or returns. Wide rows
/// reach the limit in `memory.rs` before.
const MAX_ROWS: usize = 5_000_000;
/// The most pairs of rows that one query compares. Nobody can stop a query that takes for ever.
const MAX_PAIRS: u64 = 1_000_000_000;
/// With more keys than this, it is faster to read the whole table.
const MAX_KEYS: usize = 10_000;

/// Runs a SELECT from several tables. Its parameters are filled in.
pub(super) fn run(
    db: &Database,
    select: &mut Select,
    joined: Joined,
    needed: Option<usize>,
    own: &OwnRows,
    reading: Reading,
) -> Result<PartResult, SqlError> {
    let mut join = Join::new(db, std::mem::take(&mut select.tables), own, reading)?;
    let mut conditions = Vec::new();
    if let Some(filter) = select.filter.take() {
        join.split(filter, &mut conditions);
    }
    let node = join.arrange(joined, conditions);
    let mut need = |e: &mut Expr| join.need(e);
    match &mut select.grouping {
        // Everything else sees the groups.
        Some(grouping) => {
            grouping.keys.iter_mut().for_each(&mut need);
            let args = grouping.aggregates.iter_mut();
            args.flat_map(Aggregate::exprs).for_each(need);
        }
        None => {
            select.output.iter_mut().for_each(&mut need);
            let order = select.order.iter_mut().filter_map(|o| match &mut o.by {
                SortKey::Expr(e) => Some(e),
                SortKey::Output(_) => None,
            });
            order.for_each(need);
        }
    }

    let last = join.prepare(node, None)?;
    let mut part = Part::new(select, needed, Some(db.join_memory.reserve(0)?));
    join.perform(last, &mut |row| {
        let progress = part.add(&|i| join.value(row, i))?;
        if part.len() > MAX_ROWS {
            return Err(too_many_rows());
        }
        Ok(progress)
    })?;
    Ok(part.finish())
}

/// Says how [`run`] would join the tables. It decides about each step with the rows of those before it, so this can only
/// tell what it does if it finds some, and not too many.
pub(super) fn explain(
    db: &Database,
    select: &Select,
    joined: Joined,
) -> Result<Explained, SqlError> {
    let own = OwnRows::default();
    let names = Names::of(&select.tables);
    let mut join = Join::new(db, select.tables.clone(), &own, Reading::Each)?;
    let mut conditions = Vec::new();
    if let Some(filter) = select.filter.clone() {
        join.split(filter, &mut conditions);
    }
    let node = join.arrange(joined, conditions);
    join.explain(node, None, &names)
}

fn too_many_rows() -> SqlError {
    let message = format!("a join can't have more than {MAX_ROWS} rows");
    SqlError::new(code::TOO_LARGE, message).hint("Add conditions that leave out more rows.")
}

/// A set of tables, with one bit for each.
type Tables = u128;

fn is_within(some: Tables, all: Tables) -> bool {
    some & !all == 0
}

struct Condition {
    expr: Expr,
    /// The tables that it uses.
    tables: Tables,
    /// If it says that two values are the same: the tables of each.
    sides: Option<[Tables; 2]>,
}

impl Condition {
    /// If it compares a value from `a` with one from `b`, returns the one from `a` first.
    fn equal(&self, a: Tables, b: Tables) -> Option<(&Expr, &Expr)> {
        let (Expr::Compare(CompareOp::Equal, x, y), Some([of_x, of_y])) = (&self.expr, self.sides)
        else {
            return None;
        };
        let fits = |x: Tables, y: Tables| x != 0 && y != 0 && is_within(x, a) && is_within(y, b);
        if fits(of_x, of_y) {
            Some((x, y))
        } else if fits(of_y, of_x) {
            Some((y, x))
        } else {
            None
        }
    }
}

/// How to get rows, with every condition as early as it can be checked.
enum Node {
    Table {
        index: usize,
        filter: Vec<Condition>,
    },
    /// Inner joins, which can be done in any order.
    Inner {
        inputs: Vec<Node>,
        conditions: Vec<Condition>,
    },
    /// Keeps all rows of the left side, and for `is_full` also those of the right side. Those without
    /// a partner get nulls.
    Outer {
        left: Box<Node>,
        right: Box<Node>,
        is_full: bool,
        on: Vec<Condition>,
        /// Conditions on the rows that come out.
        after: Vec<Condition>,
    },
}

impl Node {
    fn tables(&self) -> Tables {
        match self {
            Self::Table { index, .. } => 1 << index,
            Self::Inner { inputs, .. } => inputs.iter().fold(0, |all, n| all | n.tables()),
            Self::Outer { left, right, .. } => left.tables() | right.tables(),
        }
    }
}

/// Rows of joined tables. Each has as many numbers as the query has tables, which say what row of
/// that table it has.
struct Rows {
    /// The tables that can have a row in it.
    tables: Tables,
    /// The number of tables in the query.
    width: usize,
    cells: Vec<u32>,
    memory: Reserved,
}

/// In a row, for a table that isn't in it or has no partner. This is the largest number, so the
/// smaller number of two rows is that of the one that has the table.
const NONE: u32 = u32::MAX;

impl Rows {
    /// Makes sure that there is memory for more rows. The list can be half empty.
    fn reserve(&mut self, count: usize) -> Result<(), SqlError> {
        self.memory.grow(2 * count * self.width * size_of::<u32>())
    }

    fn len(&self) -> usize {
        self.cells.len() / self.width
    }

    fn iter(&self) -> impl Iterator<Item = &[u32]> {
        self.cells.chunks_exact(self.width)
    }

    fn get(&self, index: usize) -> &[u32] {
        &self.cells[index * self.width..][..self.width]
    }
}

/// The last thing to do for a node. Its result may be too large to keep.
enum Step {
    Done(Rows),
    Join {
        left: Rows,
        right: Rows,
        kind: Kind,
        on: Vec<Condition>,
        after: Vec<Condition>,
    },
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Inner,
    Left,
    Full,
}

struct Table {
    source: Relation,
    /// The position of its first column among those of all tables.
    first: usize,
    /// For each column its position in `rows`, if the query needs it.
    places: Vec<Option<usize>>,
    rows: Vec<Vec<Value>>,
    memory: Vec<Reserved>,
}

struct Join<'a> {
    db: &'a Database,
    /// The rows that the transaction has changed itself.
    own: &'a OwnRows,
    /// All tables are read at the same time.
    reading: Reading,
    tables: Vec<Table>,
    /// The table of each column.
    owners: Vec<usize>,
    /// How many pairs of rows it has compared.
    pairs: Cell<u64>,
}

impl<'a> Join<'a> {
    fn new(
        db: &'a Database,
        sources: Vec<Relation>,
        own: &'a OwnRows,
        reading: Reading,
    ) -> Result<Self, SqlError> {
        let reading = reading.at_one_time(db)?;
        let mut owners = Vec::new();
        let mut tables = Vec::new();
        for (index, source) in sources.into_iter().enumerate() {
            let count = source.columns().len();
            let first = owners.len();
            owners.extend(std::iter::repeat_n(index, count));
            tables.push(Table {
                source,
                first,
                places: vec![None; count],
                rows: Vec::new(),
                memory: Vec::new(),
            });
        }
        Ok(Self {
            db,
            own,
            reading,
            tables,
            owners,
            pairs: Cell::new(0),
        })
    }

    fn tables_of(&self, e: &mut Expr) -> Tables {
        let mut tables = 0;
        e.visit(&mut |e| {
            if let Expr::Column(i) = e {
                tables |= 1 << self.owners[*i];
            }
        });
        tables
    }

    /// Splits a condition into the parts that all have to be true.
    fn split(&self, condition: Expr, out: &mut Vec<Condition>) {
        let mut rest = vec![condition];
        while let Some(mut expr) = rest.pop() {
            if let Expr::And(a, b) = expr {
                rest.extend([*b, *a]);
                continue;
            }
            let tables = self.tables_of(&mut expr);
            let sides = match &mut expr {
                Expr::Compare(CompareOp::Equal, a, b) => {
                    Some([self.tables_of(a), self.tables_of(b)])
                }
                _ => None,
            };
            out.push(Condition {
                expr,
                tables,
                sides,
            });
        }
    }

    /// Has the shards send the columns in an expression.
    fn need(&mut self, e: &mut Expr) {
        e.visit(&mut |e| {
            if let Expr::Column(i) = e {
                let table = &mut self.tables[self.owners[*i]];
                let taken = table.places.iter().flatten().count();
                table.places[*i - table.first].get_or_insert(taken);
            }
        });
    }

    fn need_all(&mut self, conditions: &mut [Condition]) {
        for c in conditions {
            self.need(&mut c.expr);
        }
    }

    /// Moves conditions that must be true for all rows of a join to the first place where they can
    /// be checked.
    fn arrange(&mut self, joined: Joined, mut conditions: Vec<Condition>) -> Node {
        let (kind, left, right, on) = match joined {
            Joined::Table(index) => {
                return Node::Table {
                    index,
                    filter: conditions,
                };
            }
            Joined::Join {
                kind,
                left,
                right,
                on,
            } => (kind, left, right, on),
        };
        if kind == JoinKind::Inner {
            let mut inputs = Vec::new();
            let joined = Joined::Join {
                kind,
                left,
                right,
                on,
            };
            self.flatten(joined, &mut inputs, &mut conditions);
            let inputs = inputs.into_iter().map(|input| {
                let tables = tables_in(&input);
                let own = take(&mut conditions, |c| {
                    c.tables != 0 && is_within(c.tables, tables)
                });
                self.arrange(input, own)
            });
            let inputs = inputs.collect();
            self.need_all(&mut conditions);
            return Node::Inner { inputs, conditions };
        }
        let (left, right) = match kind {
            JoinKind::Right => (right, left),
            _ => (left, right),
        };
        let is_full = kind == JoinKind::Full;
        let mut on_both = Vec::new();
        if let Some(on) = on {
            self.split(on, &mut on_both);
        }
        let (mut of_left, mut of_right) = (Vec::new(), Vec::new());
        if !is_full {
            let tables = tables_in(&left);
            of_left = take(&mut conditions, |c| is_within(c.tables, tables));
            let tables = tables_in(&right);
            of_right = take(&mut on_both, |c| is_within(c.tables, tables));
        }
        self.need_all(&mut on_both);
        self.need_all(&mut conditions);
        Node::Outer {
            left: Box::new(self.arrange(*left, of_left)),
            right: Box::new(self.arrange(*right, of_right)),
            is_full,
            on: on_both,
            after: conditions,
        }
    }

    /// Collects what inner joins put together, and all their conditions.
    fn flatten(&self, joined: Joined, inputs: &mut Vec<Joined>, conditions: &mut Vec<Condition>) {
        match joined {
            Joined::Join {
                kind: JoinKind::Inner,
                left,
                right,
                on,
            } => {
                self.flatten(*left, inputs, conditions);
                self.flatten(*right, inputs, conditions);
                if let Some(on) = on {
                    self.split(on, conditions);
                }
            }
            other => inputs.push(other),
        }
    }

    /// The value of a column in a row.
    fn value(&self, row: &[u32], column: usize) -> Value {
        let index = self.owners[column];
        let table = &self.tables[index];
        match row[index] {
            NONE => Value::Null,
            number => {
                let place = table.places[column - table.first].expect("it was asked for");
                table.rows[number as usize][place].clone()
            }
        }
    }

    fn eval(&self, e: &Expr, row: &[u32]) -> Result<Value, SqlError> {
        e.eval(&|i| self.value(row, i))
    }

    /// Computes the values that have to be the same as those of another row. `None` if one of them
    /// is null, which equals nothing.
    fn key(&self, exprs: &[&Expr], row: &[u32]) -> Result<Option<Vec<Value>>, SqlError> {
        let mut key = Vec::with_capacity(exprs.len());
        for e in exprs {
            match self.eval(e, row)? {
                Value::Null => return Ok(None),
                value => key.push(value),
            }
        }
        Ok(Some(key))
    }

    /// Does everything for a node but its last step.
    fn prepare(&mut self, node: Node, lookup: Option<Lookup>) -> Result<Step, SqlError> {
        match node {
            Node::Table { index, filter } => {
                let count = self.load(index, filter, lookup)?;
                let mut rows = self.no_rows(1 << index)?;
                rows.reserve(count)?;
                rows.cells = vec![NONE; count * rows.width];
                for (number, row) in rows.cells.chunks_exact_mut(rows.width).enumerate() {
                    row[index] = number as u32;
                }
                Ok(Step::Done(rows))
            }
            Node::Inner { inputs, conditions } => self.prepare_inner(inputs, conditions),
            Node::Outer {
                left,
                right,
                is_full,
                on,
                after,
            } => {
                let mut left = self.rows(*left, None)?;
                let of_right = right.tables();
                let right = match self.partners(&left, *right, &on, !is_full)? {
                    Some(right) => right,
                    None => {
                        // They are part of the rows, as nulls. Conditions on them still count.
                        left.tables |= of_right;
                        return Ok(Step::Done(left));
                    }
                };
                Ok(Step::Join {
                    left,
                    right,
                    kind: if is_full { Kind::Full } else { Kind::Left },
                    on,
                    after,
                })
            }
        }
    }

    fn explain(
        &self,
        node: Node,
        looked_up: Option<Vec<usize>>,
        names: &Names,
    ) -> Result<Explained, SqlError> {
        match node {
            Node::Table { index, filter } => {
                let table = &self.tables[index];
                let filter = table.own_filter(filter.into_iter().map(|c| c.expr));
                let select = Select {
                    tables: vec![table.source.clone()],
                    filter,
                    ..Select::nothing()
                };
                let found = explain::of_relation(
                    self.db,
                    &select,
                    Some(MAX_ROWS + 1),
                    looked_up.as_deref(),
                )?;
                let mut found = found.0;
                if let Some(other) = names.other_name(index) {
                    found.title += &format!(" {other}");
                }
                Ok(found)
            }
            Node::Inner {
                mut inputs,
                mut conditions,
            } => {
                let first = self.first_input(&inputs);
                let first = inputs.remove(first);
                let mut tables = first.tables();
                let mut plan = self.explain(first, None, names)?;
                while !inputs.is_empty() {
                    let next = self.next_input(tables, &inputs, &conditions);
                    let input = inputs.remove(next);
                    let of_input = input.tables();
                    let on = take(&mut conditions, |c| is_within(c.tables, tables | of_input));
                    let columns = self.lookup_columns(tables, &input, &on);
                    let right = self.explain(input, columns.map(|c| c.0), names)?;
                    plan = explain_join("", plan, right, (tables, of_input), &on, names);
                    tables |= of_input;
                }
                Ok(plan)
            }
            Node::Outer {
                left,
                right,
                is_full,
                on,
                after,
            } => {
                let tables = (left.tables(), right.tables());
                let columns = match is_full {
                    true => None,
                    false => self.lookup_columns(tables.0, &right, &on),
                };
                let columns = columns.map(|c| c.0);
                let left = self.explain(*left, None, names)?;
                let right = self.explain(*right, columns, names)?;
                let kind = if is_full { "Full " } else { "Left " };
                let mut plan = explain_join(kind, left, right, tables, &on, names);
                if !after.is_empty() {
                    plan.details.push("Filter: conditions on the result".into());
                }
                Ok(plan)
            }
        }
    }

    fn no_rows(&self, tables: Tables) -> Result<Rows, SqlError> {
        Ok(Rows {
            tables,
            width: self.tables.len(),
            cells: Vec::new(),
            memory: self.db.join_memory.reserve(0)?,
        })
    }

    /// Fetches the rows of a node that can go with `left`. Returns `None` if there is nothing to go
    /// with, unless they are wanted anyway.
    fn partners(
        &mut self,
        left: &Rows,
        node: Node,
        on: &[Condition],
        only_partners: bool,
    ) -> Result<Option<Rows>, SqlError> {
        if !only_partners {
            return self.rows(node, None).map(Some);
        }
        if left.cells.is_empty() {
            return Ok(None);
        }
        let lookup = self.lookup(left, &node, on)?;
        self.rows(node, lookup).map(Some)
    }

    /// Starts with the table that probably has the fewest rows, and goes on with those that it is
    /// connected to.
    fn prepare_inner(
        &mut self,
        mut inputs: Vec<Node>,
        mut conditions: Vec<Condition>,
    ) -> Result<Step, SqlError> {
        let all = inputs.iter().fold(0, |all, n| all | n.tables());
        let first = self.first_input(&inputs);
        let mut rows = self.rows(inputs.remove(first), None)?;
        loop {
            let next = self.next_input(rows.tables, &inputs, &conditions);
            let input = inputs.remove(next);
            let tables = rows.tables | input.tables();
            let on = take(&mut conditions, |c| is_within(c.tables, tables));
            let Some(right) = self.partners(&rows, input, &on, true)? else {
                return Ok(Step::Done(self.no_rows(all)?));
            };
            let step = Step::Join {
                left: rows,
                right,
                kind: Kind::Inner,
                on,
                after: Vec::new(),
            };
            if inputs.is_empty() {
                assert!(conditions.is_empty(), "a condition was not checked");
                return Ok(step);
            }
            rows = self.collect(step)?;
        }
    }

    fn first_input(&self, inputs: &[Node]) -> usize {
        let costs = inputs.iter().map(|n| self.cost(n));
        let first = costs.enumerate().min_by_key(|(_, cost)| *cost);
        first.expect("a join has inputs").0
    }

    /// The one to join with the rows of `tables` next.
    fn next_input(&self, tables: Tables, inputs: &[Node], conditions: &[Condition]) -> usize {
        let ranks = inputs.iter().map(|input| {
            let links = conditions
                .iter()
                .filter(|c| c.equal(tables, input.tables()).is_some());
            let is_linked = links.count() > 0;
            let columns = self.lookup_columns(tables, input, conditions);
            (!is_linked, columns.is_none(), self.cost(input))
        });
        let next = ranks.enumerate().min_by_key(|(_, rank)| *rank);
        next.expect("a join has at least two inputs").0
    }

    fn cost(&self, node: &Node) -> usize {
        match node {
            Node::Table { index, filter } => {
                let table = &self.tables[*index];
                let filter = table.own_filter(filter.iter().map(|c| c.expr.clone()));
                select::cost(&table.source, filter.as_ref())
            }
            Node::Outer { left, is_full, .. } if !is_full => self.cost(left),
            _ => usize::MAX,
        }
    }

    /// The columns of a table for which `left` has the values, with the expressions for those. `None`
    /// if they don't help to find the rows.
    fn lookup_columns<'c>(
        &self,
        left: Tables,
        node: &Node,
        on: &'c [Condition],
    ) -> Option<(Vec<usize>, Vec<&'c Expr>)> {
        let Node::Table { index, filter } = node else {
            return None;
        };
        let table = &self.tables[*index];
        let found = on.iter().filter_map(|c| match c.equal(1 << index, left)? {
            (Expr::Column(i), value) => Some((*i - table.first, value)),
            _ => None,
        });
        let (columns, values): (Vec<_>, Vec<_>) = found.unzip();
        if columns.is_empty() {
            return None;
        }
        let filter = table.own_filter(filter.iter().map(|c| c.expr.clone()));
        select::can_look_up(&table.source, filter.as_ref(), &columns).then_some((columns, values))
    }

    fn lookup(
        &self,
        left: &Rows,
        node: &Node,
        on: &[Condition],
    ) -> Result<Option<Lookup>, SqlError> {
        let Some((columns, values)) = self.lookup_columns(left.tables, node, on) else {
            return Ok(None);
        };
        let mut keys = HashSet::new();
        let mut memory = self.db.join_memory.reserve(0)?;
        for row in left.iter() {
            if let Some(key) = self.key(&values, row)?
                && !keys.contains(&key)
            {
                // Finding out where the rows are takes a few copies.
                memory.grow(4 * size_of_values(&key))?;
                keys.insert(key);
            }
            if keys.len() > MAX_KEYS {
                return Ok(None);
            }
        }
        let keys = keys.into_iter().collect();
        Ok(Some(Lookup {
            columns,
            keys,
            _memory: Some(memory),
        }))
    }

    /// Fetches the rows of a table. Returns how many there are.
    fn load(
        &mut self,
        index: usize,
        filter: Vec<Condition>,
        lookup: Option<Lookup>,
    ) -> Result<usize, SqlError> {
        let table = &mut self.tables[index];
        let mut output = vec![Expr::Const(Value::Null); table.places.iter().flatten().count()];
        for (column, place) in table.places.iter().enumerate() {
            if let Some(place) = place {
                output[*place] = Expr::Column(column);
            }
        }
        let select = Select {
            tables: vec![table.source.clone()],
            joined: None,
            filter: table.own_filter(filter.into_iter().map(|c| c.expr)),
            grouping: None,
            having: None,
            output,
            columns: Vec::<OutputColumn>::new(),
            order: Vec::new(),
            distinct_on: 0,
            limit: None,
            offset: None,
            subqueries: Vec::new(),
            with: Vec::new(),
        };
        // One more shows that there are too many.
        let needed = Some(MAX_ROWS + 1);
        let parts = select::fetch(
            self.db,
            &Arc::new(select),
            needed,
            lookup.as_ref(),
            Some(&self.db.join_memory),
            self.own,
            self.reading,
        )?;
        for part in parts {
            let (rows, memory) = part.into_rows(&self.db.join_memory)?;
            table.rows.extend(rows);
            table.memory.push(memory);
            if table.rows.len() > MAX_ROWS {
                let name = table.source.name();
                let message = format!("a join would read more than {MAX_ROWS} rows of \"{name}\"");
                return Err(SqlError::new(code::TOO_LARGE, message)
                    .hint("Add conditions on that table which leave out more rows."));
            }
        }
        Ok(table.rows.len())
    }

    fn rows(&mut self, node: Node, lookup: Option<Lookup>) -> Result<Rows, SqlError> {
        let step = self.prepare(node, lookup)?;
        self.collect(step)
    }

    fn collect(&self, step: Step) -> Result<Rows, SqlError> {
        let mut rows = match step {
            Step::Done(rows) => return Ok(rows),
            Step::Join {
                ref left,
                ref right,
                ..
            } => self.no_rows(left.tables | right.tables)?,
        };
        self.perform(step, &mut |row| {
            if rows.len() == MAX_ROWS {
                return Err(too_many_rows());
            }
            rows.reserve(1)?;
            rows.cells.extend(row);
            Ok(Progress::More)
        })?;
        Ok(rows)
    }

    /// Passes each row of the result to `f`, until that says it has enough.
    fn perform(
        &self,
        step: Step,
        f: &mut dyn FnMut(&[u32]) -> Result<Progress, SqlError>,
    ) -> Result<(), SqlError> {
        let (mut left, mut right, kind, on, after) = match step {
            Step::Done(rows) => {
                for row in rows.iter() {
                    if f(row)?.is_full() {
                        break;
                    }
                }
                return Ok(());
            }
            Step::Join {
                left,
                right,
                kind,
                on,
                after,
            } => (left, right, kind, on, after),
        };
        if kind == Kind::Inner && left.len() < right.len() {
            // The index is made for the right side, so that should be the smaller one.
            std::mem::swap(&mut left, &mut right);
        }
        let holds = |conditions: &[&Condition], row: &[u32]| -> Result<bool, SqlError> {
            for c in conditions {
                if !c.expr.holds(&|i| self.value(row, i))? {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        let after: Vec<&Condition> = after.iter().collect();
        let mut emit = |row: &[u32]| {
            if holds(&after, row)? {
                f(row)
            } else {
                Ok(Progress::More)
            }
        };

        let (mut left_keys, mut right_keys, mut others) = (Vec::new(), Vec::new(), Vec::new());
        for c in &on {
            match c.equal(left.tables, right.tables) {
                Some((a, b)) => {
                    left_keys.push(a);
                    right_keys.push(b);
                }
                None => others.push(c),
            }
        }
        // Without anything to compare, all rows have the same empty key.
        let mut memory = self.db.join_memory.reserve(right.len())?;
        let mut index = HashMap::<Vec<Value>, Vec<u32>>::new();
        let mut steps = Steps::new();
        for (number, row) in right.iter().enumerate() {
            steps.next()?;
            if let Some(key) = self.key(&right_keys, row)? {
                let entry = 2 * size_of::<(Vec<Value>, Vec<u32>)>() + 4 * size_of::<u32>();
                memory.grow(entry + size_of_values(&key))?;
                index.entry(key).or_default().push(number as u32);
            }
        }
        let mut has_partner = vec![false; right.len()];
        let mut both = vec![NONE; left.width];
        let mut steps = Steps::new();
        for row in left.iter() {
            steps.next()?;
            let key = self.key(&left_keys, row)?;
            let candidates = key.and_then(|key| index.get(&key));
            let mut found = false;
            for number in candidates.into_iter().flatten() {
                steps.next()?;
                self.pairs.set(self.pairs.get() + 1);
                if self.pairs.get() > MAX_PAIRS {
                    let message = format!("a join would compare more than {MAX_PAIRS} pairs");
                    return Err(SqlError::new(code::TOO_LARGE, message)
                        .hint("Add a condition such as a.x = b.y between the tables."));
                }
                let partner = right.get(*number as usize);
                for ((both, a), b) in both.iter_mut().zip(row).zip(partner) {
                    *both = *a.min(b);
                }
                if holds(&others, &both)? {
                    found = true;
                    has_partner[*number as usize] = true;
                    if emit(&both)?.is_full() {
                        return Ok(());
                    }
                }
            }
            if !found && kind != Kind::Inner && emit(row)?.is_full() {
                return Ok(());
            }
        }
        if kind == Kind::Full {
            for (row, has_partner) in right.iter().zip(has_partner) {
                if !has_partner && emit(row)?.is_full() {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

impl Table {
    /// Puts conditions on this table together, with the columns numbered as in the table.
    fn own_filter(&self, conditions: impl Iterator<Item = Expr>) -> Option<Expr> {
        let mut all = conditions.reduce(|a, b| Expr::And(Box::new(a), Box::new(b)))?;
        all.visit(&mut |e| {
            if let Expr::Column(i) = e {
                *i -= self.first;
            }
        });
        Some(all)
    }
}

fn explain_join(
    kind: &str,
    left: Explained,
    right: Explained,
    tables: (Tables, Tables),
    on: &[Condition],
    names: &Names,
) -> Explained {
    let equal = on.iter().filter_map(|c| c.equal(tables.0, tables.1));
    let equal = equal.map(|(a, b)| format!("{} = {}", names.show(a), names.show(b)));
    let equal: Vec<_> = equal.collect();
    let title = match equal.is_empty() {
        true => format!("Nested Loop{}", if kind.is_empty() { "" } else { " " }) + kind.trim(),
        false => format!("Hash {kind}Join"),
    };
    let mut plan = Explained::new(title, vec![left, right]);
    if !equal.is_empty() {
        plan.details
            .push(format!("Hash Cond: {}", equal.join(" AND ")));
    }
    if on.len() > equal.len() {
        plan.details.push("Join Filter: other conditions".into());
    }
    plan
}

fn tables_in(joined: &Joined) -> Tables {
    match joined {
        Joined::Table(index) => 1 << index,
        Joined::Join { left, right, .. } => tables_in(left) | tables_in(right),
    }
}

/// Removes the conditions that meet `f`, and returns them.
fn take(conditions: &mut Vec<Condition>, f: impl Fn(&Condition) -> bool) -> Vec<Condition> {
    let (taken, kept) = std::mem::take(conditions).into_iter().partition(f);
    *conditions = kept;
    taken
}

#[cfg(test)]
mod tests;
