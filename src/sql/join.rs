//! Joins the tables of a SELECT, on the node that got the query.
//!
//! Each table is read at most once, all of them at the same time. The shards send only the columns that
//! are needed, and only the rows that meet the conditions on that table alone. When the rows of one
//! table are there and another one is joined by its key, only the rows with those keys are fetched.
//! So `orders JOIN payments ON payments.id = orders.payment WHERE orders.id = …` reads two rows,
//! however many there are.

use std::hash::{BuildHasher, Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use hashbrown::DefaultHashBuilder;
use hashbrown::hash_table::{Entry, HashTable};
use tokio::task::block_in_place;

use super::Database;
use super::bind::Aggregate;
use super::catalog::Relation;
use super::change::OwnRows;
use super::error::{SqlError, code};
use super::expr::{Columns, CompareOp, Expr};
use super::helpers;
use super::interrupt::Steps;
use super::memory::{Reserved, size_of_values};
use super::plan::{JoinKind, Joined, OutputColumn, Select, SortKey};
use super::select::explain::{self, Explained, Names};
use super::select::{self, List, Lookup, Part, PartResult, Progress, Reading};
use super::value::Value;

/// The most rows that a join reads from one table, puts together on the way, or returns. Wide rows
/// reach the limit in `memory.rs` before.
const MAX_ROWS: usize = 5_000_000;
/// The most pairs of rows that one query compares. Nobody can stop a query that takes for ever.
const MAX_PAIRS: u64 = 1_000_000_000;
/// With more, the thread leaves its other clients to another one.
const MAX_QUICK_PAIRS: usize = 10_000;
/// With more keys than this, it is faster to read the whole table.
const MAX_KEYS: usize = 10_000;

/// With fewer rows of the larger side for each, more threads don't make a join faster.
const MIN_FOR_THREAD: usize = if cfg!(test) { 2 } else { 10_000 };

/// So many pairs for each row are too many to find out whether it has a partner. Then looking for each by itself can be better.
const MAX_PAIRS_FOR_ONE: usize = if cfg!(test) { 20 } else { 2_000 };

/// Runs a SELECT from several tables. Its parameters are filled in.
pub(super) fn run(
    db: &Database,
    select: &mut Select,
    joined: Joined,
    needed: Option<usize>,
    own: &OwnRows,
    reading: Reading,
) -> Result<Vec<PartResult>, SqlError> {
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

    join.note_places();
    let last = join.prepare(node, None)?;
    let select = &*select;
    // If any rows will do, one thread knows best when there are enough.
    let is_for_all = needed.is_none() || !select.order.is_empty();
    let new = || Ok(Part::new(select, needed, Some(db.join_memory.reserve(0)?)));
    let parts = join.perform(last, is_for_all, new, |part, row| {
        let progress = part.add(&JoinedRow { join: &join, row })?;
        if part.len() > MAX_ROWS {
            return Err(too_many_rows());
        }
        Ok(progress)
    })?;
    if parts.iter().map(Part::len).sum::<usize>() > MAX_ROWS {
        return Err(too_many_rows());
    }
    Ok(parts.into_iter().map(Part::finish).collect())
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
    /// All others.
    Outer {
        left: Box<Node>,
        right: Box<Node>,
        kind: Kind,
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
    /// Keeps all rows of the left side. Those without a partner get nulls.
    Left,
    /// The same for both sides.
    Full,
    /// Keeps the rows of the left side with a partner.
    Semi,
    /// Keeps those without one.
    Anti,
}

impl Kind {
    /// Whether the rows that come out have nothing of the right side.
    fn is_half(self) -> bool {
        matches!(self, Self::Semi | Self::Anti)
    }
}

struct Table {
    source: Relation,
    /// The position of its first column among those of all tables.
    first: usize,
    /// For each column its position in `rows`, if the query needs it.
    places: Vec<Option<usize>>,
    rows: List,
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
    /// The same, with the position of the column in the rows of its table. See [`Self::note_places`].
    places: Vec<(usize, usize)>,
    /// How many pairs of rows it has compared.
    pairs: AtomicU64,
}

/// A row of joined tables, for expressions.
struct JoinedRow<'a> {
    join: &'a Join<'a>,
    row: &'a [u32],
}

impl Columns for JoinedRow<'_> {
    fn value(&self, column: usize) -> Value {
        self.join.value(self.row, column).clone()
    }

    fn look(&self, column: usize) -> Option<&Value> {
        Some(self.join.value(self.row, column))
    }
}

/// Counts the pairs that a thread compares. All of a query together have a limit.
struct Pairs<'a> {
    all: &'a AtomicU64,
    count: u64,
    /// The most for all together.
    most: u64,
}

impl Pairs<'_> {
    fn next(&mut self) -> Result<(), SqlError> {
        self.count += 1;
        if self.count < 1_000 {
            return Ok(());
        }
        let count = std::mem::take(&mut self.count);
        if self.all.fetch_add(count, Ordering::Relaxed) + count > self.most {
            let message = format!("a join would compare more than {} pairs", self.most);
            return Err(SqlError::new(code::TOO_LARGE, message)
                .hint("Add a condition such as a.x = b.y between the tables."));
        }
        Ok(())
    }
}

impl Drop for Pairs<'_> {
    fn drop(&mut self) {
        self.all.fetch_add(self.count, Ordering::Relaxed);
    }
}

/// The values of one side that have to be the same as those of the other one.
enum Keys<'a> {
    /// For each its table and the place in the rows of that.
    Columns(Vec<(usize, usize)>),
    /// Others have to be computed first.
    Computed(Vec<&'a Expr>),
}

impl<'a> Keys<'a> {
    fn new(join: &Join, exprs: Vec<&'a Expr>) -> Self {
        let columns = exprs.iter().map(|e| match e {
            Expr::Column(column) => Some(join.place(*column)),
            _ => None,
        });
        match columns.collect() {
            Some(columns) => Self::Columns(columns),
            None => Self::Computed(exprs),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Columns(columns) => columns.len(),
            Self::Computed(exprs) => exprs.len(),
        }
    }

    /// Computes what has to be computed for a row, and adds that to `values`.
    fn compute(&self, join: &Join, row: &[u32], values: &mut Vec<Value>) -> Result<(), SqlError> {
        if let Self::Computed(exprs) = self {
            for e in exprs {
                values.push(e.eval(&JoinedRow { join, row })?);
            }
        }
        Ok(())
    }

    /// The values of a row. `computed` has those that were computed for it.
    fn of<'v>(
        &'v self,
        join: &'v Join,
        row: &'v [u32],
        computed: &'v [Value],
    ) -> impl Iterator<Item = &'v Value> {
        (0..self.len()).map(move |i| match self {
            Self::Columns(columns) => join.at(row, columns[i]),
            Self::Computed(_) => &computed[i],
        })
    }
}

/// Returns nothing if one of the values is null, because that equals nothing.
fn hash_of<'v>(hasher: &DefaultHashBuilder, key: impl Iterator<Item = &'v Value>) -> Option<u64> {
    let mut hasher = hasher.build_hasher();
    for value in key {
        if value.is_null() {
            return None;
        }
        value.hash(&mut hasher);
    }
    Some(hasher.finish())
}

/// Finds the rows of the right side by their keys.
struct Index<'a> {
    keys: Keys<'a>,
    /// See [`Keys::compute`].
    computed: Vec<Value>,
    /// The first row with each key, and the hash of that.
    first: HashTable<(u64, u32)>,
    /// For each row the next one with the same key, or [`NONE`].
    next: Vec<u32>,
    hasher: DefaultHashBuilder,
    _memory: Reserved,
}

impl<'a> Index<'a> {
    fn new(join: &Join, right: &Rows, keys: Keys<'a>) -> Result<Self, SqlError> {
        let entry = 2 * size_of::<(u64, u32)>() + size_of::<u32>();
        let mut memory = join.db.join_memory.reserve(right.len() * entry)?;
        let mut computed = Vec::new();
        let mut steps = Steps::new();
        if let Keys::Computed(_) = keys {
            for row in right.iter() {
                steps.next()?;
                let before = computed.len();
                keys.compute(join, row, &mut computed)?;
                memory.grow(2 * size_of_values(&computed[before..]))?;
            }
        }
        let mut index = Self {
            keys,
            computed,
            first: HashTable::new(),
            next: vec![NONE; right.len()],
            hasher: DefaultHashBuilder::default(),
            _memory: memory,
        };
        let mut first = HashTable::with_capacity(right.len());
        // From the end, so that rows with the same key are found in their order.
        for number in (0..right.len() as u32).rev() {
            steps.next()?;
            let Some(hash) = hash_of(&index.hasher, index.key(join, right, number)) else {
                continue;
            };
            let is_same = |(other_hash, other): &(u64, u32)| {
                let keys = || {
                    index
                        .key(join, right, *other)
                        .eq(index.key(join, right, number))
                };
                *other_hash == hash && keys()
            };
            match first.entry(hash, is_same, |(hash, _)| *hash) {
                Entry::Occupied(mut e) => {
                    let next = &mut e.get_mut().1;
                    index.next[number as usize] = std::mem::replace(next, number);
                }
                Entry::Vacant(e) => {
                    e.insert((hash, number));
                }
            }
        }
        index.first = first;
        Ok(index)
    }

    fn key<'v>(
        &'v self,
        join: &'v Join,
        right: &'v Rows,
        number: u32,
    ) -> impl Iterator<Item = &'v Value> {
        let computed = match self.computed.is_empty() {
            true => &[],
            false => &self.computed[number as usize * self.keys.len()..],
        };
        self.keys.of(join, right.get(number as usize), computed)
    }

    /// The rows with a key, in their order.
    fn find<'v, I: Iterator<Item = &'v Value>>(
        &'v self,
        join: &'v Join,
        right: &'v Rows,
        key: impl Fn() -> I,
    ) -> impl Iterator<Item = u32> {
        let first = hash_of(&self.hasher, key()).and_then(|hash| {
            let is_same = |(other_hash, other): &(u64, u32)| {
                *other_hash == hash && self.key(join, right, *other).eq(key())
            };
            self.first.find(hash, is_same)
        });
        let first = first.map(|(_, number)| *number);
        std::iter::successors(first, |number| {
            Some(self.next[*number as usize]).filter(|next| *next != NONE)
        })
    }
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
                rows: List::default(),
                memory: Vec::new(),
            });
        }
        Ok(Self {
            db,
            own,
            reading,
            tables,
            owners,
            places: Vec::new(),
            pairs: AtomicU64::new(0),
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
        let kind = match kind {
            JoinKind::Inner => Kind::Inner,
            JoinKind::Left | JoinKind::Right => Kind::Left,
            JoinKind::Full => Kind::Full,
            JoinKind::Semi => Kind::Semi,
            JoinKind::Anti => Kind::Anti,
        };
        let mut on_both = Vec::new();
        if let Some(on) = on {
            self.split(on, &mut on_both);
        }
        let (mut of_left, mut of_right) = (Vec::new(), Vec::new());
        if kind != Kind::Full {
            let tables = tables_in(&left);
            of_left = take(&mut conditions, |c| is_within(c.tables, tables));
            if kind == Kind::Semi {
                of_left.extend(take(&mut on_both, |c| {
                    c.tables != 0 && is_within(c.tables, tables)
                }));
            }
            let tables = tables_in(&right);
            of_right = take(&mut on_both, |c| is_within(c.tables, tables));
        }
        self.need_all(&mut on_both);
        self.need_all(&mut conditions);
        Node::Outer {
            left: Box::new(self.arrange(*left, of_left)),
            right: Box::new(self.arrange(*right, of_right)),
            kind,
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

    /// Must be called when it knows all columns that are [needed](Self::need), before it reads anything.
    fn note_places(&mut self) {
        let tables = self.tables.iter().enumerate();
        let places = tables.flat_map(|(index, table)| {
            let places = table.places.iter();
            places.map(move |place| (index, place.unwrap_or(usize::MAX)))
        });
        self.places = places.collect();
    }

    /// The table of a column, and where its rows have it.
    fn place(&self, column: usize) -> (usize, usize) {
        self.places[column]
    }

    fn at(&self, row: &[u32], (table, place): (usize, usize)) -> &Value {
        match row[table] {
            NONE => &Value::Null,
            number => &self.tables[table].rows.get(number)[place],
        }
    }

    /// The value of a column in a row.
    fn value(&self, row: &[u32], column: usize) -> &Value {
        self.at(row, self.place(column))
    }

    /// Does everything for a node but its last step.
    fn prepare(&mut self, node: Node, lookup: Option<Lookup>) -> Result<Step, SqlError> {
        match node {
            Node::Table { index, filter } => {
                self.load(index, filter, lookup)?;
                let numbers = self.tables[index].rows.numbers();
                let count = self.tables[index].rows.len();
                let mut rows = self.no_rows(1 << index)?;
                rows.reserve(count)?;
                rows.cells = vec![NONE; count * rows.width];
                for (number, row) in numbers.zip(rows.cells.chunks_exact_mut(rows.width)) {
                    row[index] = number;
                }
                Ok(Step::Done(rows))
            }
            Node::Inner { inputs, conditions } => self.prepare_inner(inputs, conditions),
            Node::Outer {
                left,
                right,
                kind,
                on,
                after,
            } => {
                let mut left = self.rows(*left, None)?;
                if kind.is_half()
                    && let Some(found) = self.look_alone(&left, &right, &on)?
                {
                    let mut found = found.into_iter();
                    let is_wanted = |has_partner| has_partner == (kind == Kind::Semi);
                    let cells = left.cells.chunks_exact(left.width);
                    let cells = cells.filter(|_| found.next().is_some_and(is_wanted));
                    left.cells = cells.flatten().copied().collect();
                    left.tables |= right.tables();
                    return Ok(Step::Done(left));
                }
                let of_right = right.tables();
                let right = match self.partners(&left, *right, &on, kind != Kind::Full)? {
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
                    kind,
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
                kind,
                on,
                after,
            } => {
                let tables = (left.tables(), right.tables());
                let columns = match kind {
                    Kind::Full => None,
                    _ => self.lookup_columns(tables.0, &right, &on),
                };
                let columns = columns.map(|c| c.0);
                let left = self.explain(*left, None, names)?;
                let right = self.explain(*right, columns, names)?;
                let kind = match kind {
                    Kind::Inner => "",
                    Kind::Left => "Left ",
                    Kind::Full => "Full ",
                    Kind::Semi => "Semi ",
                    Kind::Anti => "Anti ",
                };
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

    /// Whether each row of the left side has a partner, if there are so few that it is best to look for one after another.
    fn look_alone(
        &self,
        left: &Rows,
        node: &Node,
        on: &[Condition],
    ) -> Result<Option<Vec<bool>>, SqlError> {
        let Node::Table { index, filter } = node else {
            return Ok(None);
        };
        let table = &self.tables[*index];
        if !matches!(table.source, Relation::Table(_)) || left.len() > select::MAX_FINDING {
            return Ok(None);
        }
        let mut select = Select {
            tables: vec![table.source.clone()],
            filter: table.own_filter(filter.iter().map(|c| c.expr.clone())),
            output: vec![Expr::Const(Value::Null)],
            ..Select::nothing()
        };
        let mut of_left = Vec::new();
        for c in on {
            let mut e = c.expr.clone();
            e.visit(&mut |e| {
                let Expr::Column(column) = e else {
                    return;
                };
                if self.owners[*column] == *index {
                    *column -= table.first;
                    return;
                }
                let place = of_left.iter().position(|other| other == column);
                let place = place.unwrap_or_else(|| {
                    of_left.push(*column);
                    of_left.len() - 1
                });
                *e = Expr::Outer(place);
            });
            select.add_condition(e);
        }
        let of_row = |row| {
            let values = of_left.iter().map(|column| self.value(row, *column));
            values.cloned().collect::<Vec<_>>()
        };
        let args: Vec<_> = left.iter().map(of_row).collect();
        select::exist_alone(self.db, &select, &args, self.own, self.reading)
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
            Node::Outer { left, kind, .. } if *kind != Kind::Full => self.cost(left),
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
        let values = Keys::new(self, values);
        let mut keys = Vec::<Vec<Value>>::new();
        // Their hashes and places in the list.
        let mut found = HashTable::<(u64, usize)>::new();
        let hasher = DefaultHashBuilder::default();
        let mut memory = self.db.join_memory.reserve(0)?;
        let mut computed = Vec::new();
        let mut steps = Steps::new();
        for row in left.iter() {
            steps.next()?;
            computed.clear();
            values.compute(self, row, &mut computed)?;
            let key = || values.of(self, row, &computed);
            let Some(hash) = hash_of(&hasher, key()) else {
                continue;
            };
            let is_same =
                |(other, place): &(u64, usize)| *other == hash && keys[*place].iter().eq(key());
            if let Entry::Vacant(e) = found.entry(hash, is_same, |(hash, _)| *hash) {
                if keys.len() == MAX_KEYS {
                    return Ok(None);
                }
                e.insert((hash, keys.len()));
                let key: Vec<_> = key().cloned().collect();
                // Finding out where the rows are takes a few copies.
                memory.grow(4 * size_of_values(&key))?;
                keys.push(key);
            }
        }
        Ok(Some(Lookup {
            columns,
            keys,
            _memory: Some(memory),
        }))
    }

    /// Fetches the rows of a table.
    fn load(
        &mut self,
        index: usize,
        filter: Vec<Condition>,
        lookup: Option<Lookup>,
    ) -> Result<(), SqlError> {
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
            first_of_each: None,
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
            let (rows, memory) = part.into_list(&self.db.join_memory)?;
            table.rows.append(rows);
            table.memory.push(memory);
            if table.rows.len() > MAX_ROWS {
                let name = table.source.name();
                let message = format!("a join would read more than {MAX_ROWS} rows of \"{name}\"");
                return Err(SqlError::new(code::TOO_LARGE, message)
                    .hint("Add conditions on that table which leave out more rows."));
            }
        }
        Ok(())
    }

    fn rows(&mut self, node: Node, lookup: Option<Lookup>) -> Result<Rows, SqlError> {
        let step = self.prepare(node, lookup)?;
        self.collect(step)
    }

    fn collect(&self, step: Step) -> Result<Rows, SqlError> {
        let tables = match step {
            Step::Done(rows) => return Ok(rows),
            Step::Join {
                ref left,
                ref right,
                ..
            } => left.tables | right.tables,
        };
        let new = || self.no_rows(tables);
        let parts = self.perform(step, true, new, |rows, row| {
            if rows.len() == MAX_ROWS {
                return Err(too_many_rows());
            }
            rows.reserve(1)?;
            rows.cells.extend(row);
            Ok(Progress::More)
        })?;
        let mut parts = parts.into_iter();
        let mut all = parts.next().expect("there is at least one");
        for part in parts {
            all.memory.add(part.memory);
            all.cells.extend(part.cells);
        }
        if all.len() > MAX_ROWS {
            return Err(too_many_rows());
        }
        Ok(all)
    }

    /// Passes each row of the result to `add`, until that says it has enough. If the rows are `for_all`, several threads can do
    /// that, each with something of its own that `new` makes. What these have is in the order of the rows.
    fn perform<T: Send>(
        &self,
        step: Step,
        is_for_all: bool,
        new: impl Fn() -> Result<T, SqlError> + Sync,
        add: impl Fn(&mut T, &[u32]) -> Result<Progress, SqlError> + Sync,
    ) -> Result<Vec<T>, SqlError> {
        let (mut left, mut right, kind, on, after) = match step {
            Step::Done(rows) => {
                let mut result = new()?;
                for row in rows.iter() {
                    if add(&mut result, row)?.is_full() {
                        break;
                    }
                }
                return Ok(vec![result]);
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
        let (left, right) = (&left, &right);
        // Otherwise other clients of this thread would have to wait for long. That goes for the index too.
        let pairs = left.len().max(1).saturating_mul(right.len().max(1));
        let is_quick = pairs <= MAX_QUICK_PAIRS;
        let holds = |conditions: &[&Condition], row: &[u32]| -> Result<bool, SqlError> {
            for c in conditions {
                if !c.expr.holds(&JoinedRow { join: self, row })? {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        let after: Vec<&Condition> = after.iter().collect();
        let emit = |result: &mut T, row: &[u32]| match holds(&after, row)? {
            true => add(result, row),
            false => Ok(Progress::More),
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
        let least = if is_for_all {
            MIN_FOR_THREAD
        } else {
            usize::MAX
        };
        // Without anything to compare, all rows have the same empty key.
        let left_keys = Keys::new(self, left_keys);
        if kind.is_half() {
            let right_keys = Keys::new(self, right_keys);
            let join_all = || {
                let has_partner =
                    self.find_partners((left, left_keys), (right, right_keys), &others)?;
                let is_wanted = kind == Kind::Semi;
                helpers::split(left.len(), least, |range| {
                    let mut result = new()?;
                    let mut steps = Steps::new();
                    for number in range {
                        steps.next()?;
                        if has_partner[number].load(Ordering::Relaxed) == is_wanted
                            && emit(&mut result, left.get(number))?.is_full()
                        {
                            break;
                        }
                    }
                    Ok(result)
                })
            };
            return match is_quick {
                true => join_all(),
                false => block_in_place(join_all),
            };
        }
        let join_all = || {
            let index = Index::new(self, right, Keys::new(self, right_keys))?;
            let lonely = if kind == Kind::Full { right.len() } else { 0 };
            let has_partner: Vec<_> = (0..lonely).map(|_| AtomicBool::new(false)).collect();
            let join_some = |range: Range<usize>| {
                let mut result = new()?;
                let mut both = vec![NONE; left.width];
                let mut computed = Vec::new();
                let mut steps = Steps::new();
                let mut pairs = Pairs {
                    all: &self.pairs,
                    count: 0,
                    most: MAX_PAIRS,
                };
                for number in range {
                    steps.next()?;
                    let row = left.get(number);
                    computed.clear();
                    left_keys.compute(self, row, &mut computed)?;
                    let mut found = false;
                    for number in index.find(self, right, || left_keys.of(self, row, &computed)) {
                        steps.next()?;
                        pairs.next()?;
                        let partner = right.get(number as usize);
                        for ((both, a), b) in both.iter_mut().zip(row).zip(partner) {
                            *both = *a.min(b);
                        }
                        if holds(&others, &both)? {
                            found = true;
                            if let Some(has_partner) = has_partner.get(number as usize) {
                                has_partner.store(true, Ordering::Relaxed);
                            }
                            if emit(&mut result, &both)?.is_full() {
                                return Ok((result, true));
                            }
                        }
                    }
                    if !found && kind != Kind::Inner && emit(&mut result, row)?.is_full() {
                        return Ok((result, true));
                    }
                }
                Ok((result, false))
            };
            let results = helpers::split(left.len(), least, join_some)?;
            let (mut results, are_full): (Vec<_>, Vec<_>) = results.into_iter().unzip();
            if are_full.contains(&true) {
                // It hasn't looked at all rows, so nobody knows which of the right side have no partner.
                return Ok(results);
            }
            let last = results.last_mut().expect("there is at least one");
            for (row, has_partner) in right.iter().zip(has_partner) {
                if !has_partner.into_inner() && emit(last, row)?.is_full() {
                    break;
                }
            }
            Ok(results)
        };
        match is_quick {
            true => join_all(),
            false => block_in_place(join_all),
        }
    }

    /// Finds out which rows of the left side have a partner on the right side.
    fn find_partners(
        &self,
        (left, left_keys): (&Rows, Keys),
        (right, right_keys): (&Rows, Keys),
        others: &[&Condition],
    ) -> Result<Vec<AtomicBool>, SqlError> {
        let has_partner: Vec<_> = (0..left.len()).map(|_| AtomicBool::new(false)).collect();
        // The index is made for the smaller side.
        let is_left_first = left.len() <= right.len();
        let (first, second, first_keys, second_keys) = match is_left_first {
            true => (left, right, left_keys, right_keys),
            false => (right, left, right_keys, left_keys),
        };
        let index = Index::new(self, first, first_keys)?;
        let most = left.len().saturating_mul(MAX_PAIRS_FOR_ONE);
        let count = AtomicU64::new(0);
        let most = MAX_PAIRS.min(most.max(MAX_QUICK_PAIRS) as u64);
        let find_some = |range: Range<usize>| {
            let mut both = vec![NONE; left.width];
            let mut computed = Vec::new();
            let mut steps = Steps::new();
            // Without other conditions, each row has to look at one at most, or notes all that it finds.
            let mut pairs = (!others.is_empty()).then_some(Pairs {
                all: &count,
                count: 0,
                most,
            });
            for number in range {
                steps.next()?;
                let row = second.get(number);
                computed.clear();
                second_keys.compute(self, row, &mut computed)?;
                let key = || second_keys.of(self, row, &computed);
                for other in index.find(self, first, key) {
                    let of_left = if is_left_first {
                        other as usize
                    } else {
                        number
                    };
                    if let Some(pairs) = &mut pairs {
                        steps.next()?;
                        // Also those that are left out below take time, if many rows have the same key.
                        pairs.next()?;
                        if has_partner[of_left].load(Ordering::Relaxed) {
                            continue;
                        }
                        let partner = first.get(other as usize);
                        for ((both, a), b) in both.iter_mut().zip(row).zip(partner) {
                            *both = *a.min(b);
                        }
                        let mut holds = true;
                        for c in others {
                            holds = holds
                                && c.expr.holds(&JoinedRow {
                                    join: self,
                                    row: &both,
                                })?;
                        }
                        if !holds {
                            continue;
                        }
                    }
                    if is_left_first
                        && has_partner[of_left].swap(true, Ordering::Relaxed)
                        && pairs.is_none()
                    {
                        // Then all with this key have one.
                        break;
                    }
                    if !is_left_first {
                        has_partner[of_left].store(true, Ordering::Relaxed);
                        break;
                    }
                }
            }
            Ok(())
        };
        helpers::split(second.len(), MIN_FOR_THREAD, find_some)?;
        Ok(has_partner)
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
