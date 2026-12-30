//! Groups and sorts the rows of one shard, and puts the results of all shards together.

use super::*;
use crate::sql::float::{Double, Real};
use crate::sql::interrupt::{self, Steps};
use crate::sql::interval;
use hashbrown::hash_map::{Entry as GroupEntry, EntryRef};

/// An output row with the values that it is sorted by. If the output can't be computed, that only
/// matters if the row is in the result.
type Sortable = (Vec<Value>, Result<Vec<Value>, SqlError>);
/// With a hash function that is several times as fast as that of the standard library for short keys.
type Groups = hashbrown::HashMap<Vec<Value>, Vec<Total>>;

/// The result so far on one shard.
pub(in crate::sql) struct Part<S> {
    pub(super) select: S,
    pub(super) needed: Option<usize>,
    /// The rows come in the order of the result.
    pub(super) is_ordered: bool,
    /// The shard hasn't heard of the index that the scan asked for.
    pub(super) lacks_index: bool,
    /// The shard has an index that the node which asks doesn't know, because another node has made it.
    pub(super) has_new_index: bool,
    pub(super) rows: Vec<Sortable>,
    /// How many of the rows are from other shards, and so in no order with those of this one.
    others: usize,
    /// The first row for each value of `DISTINCT ON`, if the rows don't come in order.
    firsts: HashMap<Vec<Value>, Sortable>,
    groups: Groups,
    /// For joins, the size of the result.
    memory: Option<Reserved>,
    /// For each column of a stored row up to the last one that matters, whether it does.
    reads: Option<Reads>,
    /// The only group of a query without `GROUP BY`.
    whole: Option<Vec<Total>>,
    /// What the last one of the needed rows was sorted by, if there have been more. Those after it don't matter.
    last: Option<Vec<Value>>,
    /// The memory for the next key of a group.
    key: Vec<Value>,
    /// The memory for the next row.
    row: StoredRow,
    /// Of the rows that aren't from a shard.
    steps: Steps,
}

/// The columns that a query reads of a table, each list without what comes after its last one.
struct Reads {
    of_filter: Vec<bool>,
    /// What else is read of the rows for which the filter holds.
    others: Vec<bool>,
}

impl Reads {
    fn new(select: &Select, columns: usize) -> Self {
        let mark = |found: &mut dyn Iterator<Item = &Expr>| {
            let mut reads = vec![false; columns];
            for index in found.flat_map(Expr::columns) {
                // The one after the last is the posting time.
                if let Some(is_read) = reads.get_mut(index) {
                    *is_read = true;
                }
            }
            reads
        };
        let mut of_filter = mark(&mut select.filter.iter());
        let mut others = mark(&mut select.of_rows().into_iter());
        for (is_read, before) in others.iter_mut().zip(&of_filter) {
            *is_read &= !before;
        }
        for reads in [&mut of_filter, &mut others] {
            let last = reads.iter().rposition(|is_read| *is_read);
            reads.truncate(last.map_or(0, |last| last + 1));
        }
        Self { of_filter, others }
    }
}

/// A row of a table, as far as it was read.
#[derive(Default)]
struct StoredRow {
    values: Vec<Value>,
    /// How many the table has. The next one is the posting time.
    columns: usize,
    posted_at: Option<Time>,
}

impl Columns for StoredRow {
    fn value(&self, column: usize) -> Value {
        match self.values.get(column) {
            Some(value) => value.clone(),
            None if column < self.columns => unreachable!("column {column} wasn't read"),
            None => {
                let at = self.posted_at;
                at.map_or(Value::Null, |at| Value::Int(at.get() as i64))
            }
        }
    }

    fn look(&self, column: usize) -> Option<&Value> {
        self.values.get(column)
    }
}

#[derive(PartialEq)]
pub(in crate::sql) enum Progress {
    More,
    /// More rows can't change the result.
    Full,
}

impl Progress {
    pub fn is_full(&self) -> bool {
        *self == Self::Full
    }
}

impl<S: Deref<Target = Select>> Part<S> {
    pub fn new(select: S, needed: Option<usize>, memory: Option<Reserved>) -> Self {
        Self {
            select,
            needed,
            is_ordered: false,
            lacks_index: false,
            has_new_index: false,
            rows: Vec::new(),
            others: 0,
            firsts: HashMap::new(),
            groups: Groups::new(),
            memory,
            reads: None,
            whole: None,
            last: None,
            key: Vec::new(),
            row: StoredRow::default(),
            steps: Steps::new(),
        }
    }

    /// Adds the stored form of a row. The column after the last one is its posting time.
    pub(super) fn add_stored(
        &mut self,
        table: &Table,
        stored: &[u8],
        posted_at: Option<Time>,
    ) -> Result<Progress, SqlError> {
        // Rows have no column for their time, also if the table shows it as its last one.
        let columns = table.columns.len() - usize::from(table.shows_time);
        let reads = self
            .reads
            .get_or_insert_with(|| Reads::new(&self.select, columns));
        let damaged = || {
            let message = format!("a stored row of \"{}\" can't be read", table.name);
            SqlError::new(code::CORRUPT, message)
        };
        let row = &mut self.row;
        (row.columns, row.posted_at) = (columns, posted_at);
        let count = reads.of_filter.len().max(reads.others.len());
        row.values.resize(count, Value::Null);
        if let Some(filter) = &self.select.filter {
            table
                .decode_columns(stored, &reads.of_filter, &mut row.values)
                .ok_or_else(damaged)?;
            if !filter.holds(row)? {
                return Ok(Progress::More);
            }
        }
        table
            .decode_columns(stored, &reads.others, &mut row.values)
            .ok_or_else(damaged)?;
        let row = std::mem::take(&mut self.row);
        let progress = self.add_matching(&row);
        self.row = row;
        progress
    }

    /// Adds a row that isn't from a shard.
    pub fn add(&mut self, row: Row) -> Result<Progress, SqlError> {
        self.steps.next()?;
        if let Some(filter) = &self.select.filter
            && !filter.holds(row)?
        {
            return Ok(Progress::More);
        }
        self.add_matching(row)
    }

    /// Adds a row for which the filter holds.
    fn add_matching(&mut self, row: Row) -> Result<Progress, SqlError> {
        if let Some(grouping) = &self.select.grouping {
            let new = |key: &[Value], memory: &mut Option<Reserved>| {
                if let Some(memory) = memory {
                    memory.grow(size_of_group(key, grouping.aggregates.len()))?;
                }
                Ok::<_, SqlError>(grouping.aggregates.iter().map(Total::new).collect())
            };
            let totals = if grouping.keys.is_empty() {
                match &mut self.whole {
                    Some(totals) => totals,
                    whole => whole.insert(new(&[], &mut self.memory)?),
                }
            } else {
                // Most rows belong to a group that is there already, and then this copies nothing.
                compute_into(&grouping.keys, row, &mut self.key)?;
                match self.groups.entry_ref(&self.key[..]) {
                    EntryRef::Occupied(e) => e.into_mut(),
                    EntryRef::Vacant(e) => e.insert(new(&self.key, &mut self.memory)?),
                }
            };
            for (total, aggregate) in totals.iter_mut().zip(&grouping.aggregates) {
                match &aggregate.arg {
                    None => total.add(Value::Bool(true))?,
                    Some(arg) => {
                        let before = total.size_of_values();
                        match &aggregate.listing {
                            None if let Some(n) = total.integer_of(arg) => {
                                total.add(n.integer(row)?.map_or(Value::Null, Value::Int))?
                            }
                            None => match *arg.look(row)? {
                                Value::Int(n) => total.add(Value::Int(n))?,
                                ref value => total.add(value.clone())?,
                            },
                            Some(plan) => total.add_to_list(arg, plan, aggregate.distinct, row)?,
                        }
                        if let Some(memory) = &mut self.memory {
                            let after = total.size_of_values();
                            memory.grow(after.saturating_sub(before))?;
                            memory.reuse(before.saturating_sub(after));
                        }
                    }
                }
            }
            // Any of the groups will do, and there is nothing more to learn about those that are here.
            let is_any = self.select.order.is_empty()
                && self.select.having.is_none()
                && grouping.aggregates.is_empty();
            return Ok(match self.needed {
                Some(needed) if is_any && self.groups.len() >= needed => Progress::Full,
                _ => Progress::More,
            });
        }
        let sorted = !self.select.order.is_empty() && !self.is_ordered;
        let (needed, others) = (self.needed, self.others);
        let is_full = |rows: &Vec<_>| needed.is_some_and(|n| rows.len() - others >= n);
        if !sorted && is_full(&self.rows) {
            return Ok(Progress::Full); // For LIMIT 0
        }
        if let Some(last) = &self.last
            && !goes_before(&self.select, row, last)?
        {
            return Ok(match sorted {
                true => Progress::More,
                false => Progress::Full,
            });
        }
        let row = sortable(&self.select, row)?;
        let (order, distinct) = (&self.select.order, self.select.distinct_on);
        if distinct > 0 && sorted {
            self.keep_first(row)?;
            return Ok(Progress::More);
        }
        if distinct > 0
            && let Some(last) = self.rows.last()
            && compare_rows(&order[..distinct], last, &row).is_eq()
        {
            return Ok(Progress::More);
        }
        if let Some(memory) = &mut self.memory {
            memory.grow(size_of_row(&row))?;
        }
        self.rows.push(row);
        // Now and then, drop the rows that are too late in the order to be in the result.
        if sorted
            && self
                .needed
                .is_some_and(|n| self.rows.len() / 2 > n.max(100))
        {
            self.drop_late();
        }
        Ok(if !sorted && is_full(&self.rows) {
            Progress::Full
        } else {
            Progress::More
        })
    }

    /// Drops the rows that are too late in the order to be in the result. There must be enough of them.
    fn drop_late(&mut self) {
        sort(&self.select, &mut self.rows, self.needed);
        // Comparing with it stops at the first difference, but a value that can't be computed has to be noticed.
        // And a row that is let through is computed again, so what is random would have to be small twice.
        let mut keys = sort_keys(&self.select);
        let is_same = keys.next().is_some_and(|e| !e.has(Expr::is_random));
        if is_same && keys.all(|e| matches!(e, Expr::Column(_))) {
            self.last = self.rows.last().map(|(order, _)| order.clone());
        }
        if let Some(memory) = &mut self.memory {
            memory.shrink_to(self.rows.iter().map(size_of_row).sum());
        }
    }

    /// Makes it ready for the rows of another shard.
    pub fn end_shard(&mut self) {
        if self.select.order.is_empty() || self.select.grouping.is_some() {
            return;
        }
        if self.needed.is_some_and(|n| n > 0 && self.rows.len() >= n) {
            self.drop_late();
        }
        self.others = self.rows.len();
    }

    /// Keeps a row if none with the same values of `DISTINCT ON` goes before it.
    fn keep_first(&mut self, row: Sortable) -> Result<(), SqlError> {
        let entry = |row: &Sortable| size_of_row(row) + size_of_values(&row.0);
        let key = row.0[..self.select.distinct_on].to_vec();
        match self.firsts.entry(key) {
            Entry::Vacant(e) => {
                if let Some(memory) = &mut self.memory {
                    memory.grow(entry(&row))?;
                }
                e.insert(row);
            }
            Entry::Occupied(mut e) => {
                if compare_rows(&self.select.order, &row, e.get()).is_lt() {
                    if let Some(memory) = &mut self.memory {
                        memory.grow(entry(&row))?;
                        memory.reuse(entry(e.get()));
                    }
                    *e.get_mut() = row;
                }
            }
        }
        Ok(())
    }

    /// The number of rows that it holds.
    pub fn len(&self) -> usize {
        self.rows.len() + self.firsts.len()
    }

    /// The rows are in no order yet. [`merge`] sorts them, because a shard can't pause meanwhile.
    pub fn finish(mut self) -> PartResult {
        self.rows.extend(self.firsts.into_values());
        if let Some(totals) = self.whole {
            self.groups.insert(Vec::new(), totals);
        }
        if self.needed.is_some_and(|n| self.rows.len() > n) {
            sort(&self.select, &mut self.rows, self.needed);
        }
        PartResult {
            rows: self.rows,
            groups: self.groups,
            lacks_index: self.lacks_index,
            has_new_index: self.has_new_index,
            memory: self.memory,
        }
    }
}

/// What a shard sends back.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct PartResult {
    pub(super) rows: Vec<Sortable>,
    groups: Groups,
    /// See [`Part::lacks_index`].
    pub(super) lacks_index: bool,
    /// See [`Part::has_new_index`].
    pub(super) has_new_index: bool,
    /// Not set for what another node has sent.
    #[serde(skip)]
    pub(super) memory: Option<Reserved>,
}

impl PartResult {
    /// The number of rows and groups that it holds.
    pub fn len(&self) -> usize {
        self.rows.len() + self.groups.len()
    }

    /// The memory that it takes.
    fn size(&self) -> usize {
        let groups = self.groups.iter().map(|(key, totals)| {
            let values = totals.iter().map(Total::size_of_values).sum::<usize>();
            size_of_group(key, totals.len()) + values
        });
        self.rows.iter().map(size_of_row).sum::<usize>() + groups.sum::<usize>()
    }

    #[cfg(test)]
    pub fn into_values(self) -> Vec<Vec<Value>> {
        self.rows.into_iter().map(|(_, row)| row.unwrap()).collect()
    }

    /// Returns the rows, and the memory that they count for in a join.
    pub fn into_rows(self, meter: &Meter) -> Result<(Vec<Vec<Value>>, Reserved), SqlError> {
        let memory = match self.memory {
            Some(memory) => memory,
            None => meter.reserve(self.rows.iter().map(size_of_row).sum())?,
        };
        let rows = self.rows.into_iter().map(|(_, output)| output);
        Ok((rows.collect::<Result<_, _>>()?, memory))
    }
}

/// The most bytes of text in a computed row. A short query can name a long text in many columns.
const MAX_ROW: usize = 256 << 20;

fn compute(exprs: &[Expr], row: Row) -> Result<Vec<Value>, SqlError> {
    let mut values = Vec::with_capacity(exprs.len());
    compute_into(exprs, row, &mut values)?;
    Ok(values)
}

/// The same, with the memory of other values.
fn compute_into(exprs: &[Expr], row: Row, values: &mut Vec<Value>) -> Result<(), SqlError> {
    values.clear();
    let mut size = 0;
    for e in exprs {
        let value = e.eval(row)?;
        size += match &value {
            Value::Text(text) => text.len(),
            Value::Array(items) => size_of_values(items),
            _ => 0,
        };
        check_row_size(size)?;
        values.push(value);
    }
    Ok(())
}

fn sort_keys(select: &Select) -> impl Iterator<Item = &Expr> {
    select.order.iter().map(|order| match &order.by {
        SortKey::Expr(e) => e,
        SortKey::Output(index) => &select.output[*index],
    })
}

/// Whether a row goes before all that have these values of [`Select::order`].
fn goes_before(select: &Select, row: Row, others: &[Value]) -> Result<bool, SqlError> {
    for ((order, by), other) in select.order.iter().zip(sort_keys(select)).zip(others) {
        match compare(&*by.look(row)?, other, order.descending, order.nulls_first) {
            Ordering::Less => return Ok(true),
            Ordering::Equal => {}
            Ordering::Greater => return Ok(false),
        }
    }
    Ok(false)
}

/// Refuses a computed row with that many bytes of text if they are too many.
pub(super) fn check_row_size(size: usize) -> Result<(), SqlError> {
    if size <= MAX_ROW {
        return Ok(());
    }
    let message = format!("a row can't have more than {} MiB", MAX_ROW >> 20);
    Err(SqlError::new(code::TOO_LARGE, message))
}

fn sortable(select: &Select, row: Row) -> Result<Sortable, SqlError> {
    let output = compute(&select.output, row);
    let order = select.order.iter().map(|o| match (&o.by, &output) {
        (SortKey::Expr(e), _) => e.eval(row),
        (SortKey::Output(index), Ok(output)) => Ok(output[*index].clone()),
        // Another column may be the problem, and this one may still decide the row's place.
        (SortKey::Output(index), Err(_)) => select.output[*index].eval(row),
    });
    Ok((order.collect::<Result<_, _>>()?, output))
}

/// The memory of a group without the values of its aggregates. The table of groups can be half empty.
fn size_of_group(key: &[Value], aggregates: usize) -> usize {
    let entry = 2 * size_of::<(Vec<Value>, Vec<Total>)>();
    entry + size_of_values(key) + aggregates * size_of::<Total>()
}

/// The memory of a row in a list, which can be half empty.
fn size_of_row((order, output): &Sortable) -> usize {
    let output = output.as_ref().map_or(0, |values| size_of_values(values));
    2 * size_of::<Sortable>() + size_of_values(order) + output
}

/// Puts rows in order, and leaves out what isn't in the result because of `DISTINCT ON` or because there are enough.
fn sort(select: &Select, rows: &mut Vec<Sortable>, needed: Option<usize>) {
    sort_by(&select.order, select.distinct_on, rows, needed);
}

/// The same with these values of [`Select::order`] and [`Select::distinct_on`].
pub(super) fn sort_by(
    order: &[Order],
    distinct: usize,
    rows: &mut Vec<Sortable>,
    needed: Option<usize>,
) {
    if !order.is_empty() {
        rows.sort_by(|a, b| compare_rows(order, a, b));
    }
    if distinct > 0 {
        rows.dedup_by(|b, a| compare_rows(&order[..distinct], a, b).is_eq());
    }
    if let Some(needed) = needed {
        rows.truncate(needed);
    }
}

fn compare_rows(order: &[Order], (a, _): &Sortable, (b, _): &Sortable) -> Ordering {
    let mut values = a.iter().zip(b).zip(order);
    let differ = values.find_map(|((a, b), order)| {
        let compared = compare(a, b, order.descending, order.nulls_first);
        compared.is_ne().then_some(compared)
    });
    differ.unwrap_or(Ordering::Equal)
}

pub(super) fn compare(a: &Value, b: &Value, descending: bool, nulls_first: bool) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (false, false) if descending => b.order(a),
        (false, false) => a.order(b),
        (true, true) => Ordering::Equal,
        (a_is_null, _) if a_is_null == nulls_first => Ordering::Less,
        _ => Ordering::Greater,
    }
}

/// Puts the results of all shards together, up to `needed` rows.
pub(super) fn merge(
    select: &Select,
    parts: Vec<PartResult>,
    needed: Option<usize>,
) -> Result<Vec<Vec<Value>>, SqlError> {
    Ok(merge_counted(select, parts, needed, None)?.0)
}

/// The same, with the memory that the rows take. What came from another node counts only with a meter.
pub(super) fn merge_counted(
    select: &Select,
    parts: Vec<PartResult>,
    needed: Option<usize>,
    meter: Option<&Meter>,
) -> Result<(Vec<Vec<Value>>, Option<Reserved>), SqlError> {
    let mut rows = Vec::new();
    let mut groups = Groups::new();
    let mut memory: Option<Reserved> = None;
    // Putting many groups together and in order can take longer than finding them.
    let mut steps = Steps::new();
    for part in parts {
        let counted = match (part.memory.is_some(), meter) {
            (false, Some(meter)) => Some(meter.reserve(part.size())?),
            _ => part.memory,
        };
        match (&mut memory, counted) {
            (Some(memory), Some(more)) => memory.add(more),
            (memory, more) => *memory = memory.take().or(more),
        }
        rows.extend(part.rows);
        for (key, totals) in part.groups {
            steps.next()?;
            match groups.entry(key) {
                GroupEntry::Vacant(e) => {
                    e.insert(totals);
                }
                GroupEntry::Occupied(mut e) => {
                    for (total, other) in e.get_mut().iter_mut().zip(totals) {
                        total.merge(other)?;
                    }
                }
            }
        }
    }
    if let Some(grouping) = &select.grouping {
        if grouping.keys.is_empty() && groups.is_empty() {
            // Without GROUP BY there is always one result, even for no rows.
            let totals = grouping.aggregates.iter().map(Total::new);
            groups.insert(Vec::new(), totals.collect());
        }
        for (mut group, totals) in groups {
            steps.next()?;
            for (total, aggregate) in totals.into_iter().zip(&grouping.aggregates) {
                group.push(total.result(aggregate)?);
            }
            let row = |i: usize| group[i].clone();
            if let Some(having) = &select.having
                && !having.holds(&row)?
            {
                continue;
            }
            let row = sortable(select, &row)?;
            if let Some(memory) = &mut memory {
                memory.grow(size_of_row(&row))?;
            }
            rows.push(row);
        }
    }
    interrupt::check()?;
    sort(select, &mut rows, needed);
    interrupt::check()?;
    let rows = rows.into_iter().map(|(_, output)| output);
    Ok((rows.collect::<Result<_, _>>()?, memory))
}

/// An aggregate that is being computed.
#[derive(Debug, Serialize, Deserialize)]
struct Total {
    kind: AggregateKind,
    /// The number of values that were not null.
    count: u64,
    /// The sum of the integers.
    integer: i128,
    #[serde(with = "numeric")]
    numeric: BigDecimal,
    interval: interval::Sum,
    float: FloatSum,
    /// The smallest or largest value.
    best: Option<Value>,
    /// With `DISTINCT`, all values so far. They are only added up at the end.
    values: Option<HashSet<Value>>,
    /// What `array_agg` and `string_agg` put together, in no order yet.
    list: Vec<Listed>,
    /// The memory that these two take.
    size: usize,
}

/// A value for `array_agg` or `string_agg`.
#[derive(Debug, Serialize, Deserialize)]
struct Listed {
    value: Value,
    /// What it is sorted by. Empty with DISTINCT, because that is the value.
    order: Vec<Value>,
    /// What comes before it, for `string_agg`.
    delimiter: Value,
}

/// Puts the values of `array_agg` or `string_agg` together.
fn put_together(mut list: Vec<Listed>, aggregate: &Aggregate) -> Result<Value, SqlError> {
    let plan = aggregate.listing.as_ref().expect("it is one of these two");
    fn by(listed: &Listed, index: usize, distinct: bool) -> &Value {
        match distinct {
            true => &listed.value,
            false => &listed.order[index],
        }
    }
    list.sort_by(|a, b| {
        let by = |listed, index| by(listed, index, aggregate.distinct);
        let by_order = plan.order.iter().enumerate();
        let mut by_order = by_order.map(|(index, (_, descending, nulls_first))| {
            compare(by(a, index), by(b, index), *descending, *nulls_first)
        });
        let order = by_order.find(|order| order.is_ne());
        match order {
            Some(order) => order,
            // So that equal ones are next to each other.
            None if aggregate.distinct => a.delimiter.order(&b.delimiter),
            None => Ordering::Equal,
        }
    });
    if aggregate.distinct {
        // The order is that of the values.
        list.dedup_by(|b, a| a.value == b.value && a.delimiter == b.delimiter);
    }
    if list.is_empty() {
        return Ok(Value::Null);
    }
    if plan.delimiter.is_none() {
        return Value::array(list.into_iter().map(|listed| listed.value).collect());
    }
    let mut result = String::new();
    for (index, listed) in list.iter().enumerate() {
        if let Value::Text(delimiter) = &listed.delimiter
            && index > 0
        {
            result.push_str(delimiter);
        }
        if let Value::Text(text) = &listed.value {
            result.push_str(text);
        }
        check_text_len(result.len())?;
    }
    Ok(Value::Text(result))
}

/// A sum of floating point numbers.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) struct FloatSum {
    /// Of those that are finite. It is only infinite or NaN if it became too large.
    finite: f64,
    /// Of the others. They decide alone, or a sum that is too large on one shard could change what they give.
    special: f64,
}

impl FloatSum {
    /// Of nothing. A 0 would make 0 of -0.
    pub const EMPTY: Self = Self {
        finite: -0.0,
        special: 0.0,
    };

    pub fn add(&mut self, n: f64) {
        match n.is_finite() {
            true => self.finite += n,
            false => self.special += n,
        }
    }

    fn merge(&mut self, other: Self) {
        self.finite += other.finite;
        self.special += other.special;
    }

    /// The sum as a value of this type, or the average if there is a `count`.
    pub fn total(self, count: Option<u64>, ty: Type) -> Result<Value, SqlError> {
        let sum = match self.special {
            0.0 if !self.finite.is_finite() => Double::checked(f64::INFINITY, false, true)?.0,
            0.0 => self.finite,
            special => special,
        };
        let result = match count {
            Some(count) => (sum + 0.0) / count as f64, // An average is never -0.
            None => sum,
        };
        Ok(match ty {
            Type::Real => Value::Real(Real::checked(result as f32, sum.is_infinite(), true)?),
            _ => Value::Double(Double(result)),
        })
    }
}

/// Sends a [`BigDecimal`] as a [`Value`].
mod numeric {
    use super::{BigDecimal, Deserialize, Serialize, Value};

    pub fn serialize<S: serde::Serializer>(n: &BigDecimal, s: S) -> Result<S::Ok, S::Error> {
        Value::Numeric(n.clone()).serialize(s)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<BigDecimal, D::Error> {
        match Value::deserialize(d)? {
            Value::Numeric(n) => Ok(n),
            _ => Err(serde::de::Error::custom("not a numeric")),
        }
    }
}

impl Total {
    fn new(aggregate: &Aggregate) -> Self {
        Self {
            kind: aggregate.kind,
            count: 0,
            integer: 0,
            numeric: BigDecimal::default(),
            interval: interval::Sum::default(),
            float: FloatSum::EMPTY,
            best: None,
            values: (aggregate.distinct && aggregate.listing.is_none()).then(HashSet::new),
            list: Vec::new(),
            size: 0,
        }
    }

    /// Integers are added up as such, and only their sum becomes a numeric.
    fn integer_of<'a>(&self, arg: &'a Expr) -> Option<&'a Expr> {
        match (self.kind, arg) {
            (AggregateKind::Sum | AggregateKind::Avg, Expr::Cast(e, from, Type::Numeric))
                if from.is_integer() && self.values.is_none() =>
            {
                Some(e)
            }
            _ => None,
        }
    }

    /// The sum of the numerics and the integers.
    fn sum(&self) -> Result<BigDecimal, SqlError> {
        check_numeric(add(self.numeric.clone(), self.integer.into()))
    }

    fn add(&mut self, value: Value) -> Result<(), SqlError> {
        if value.is_null() {
            return Ok(());
        }
        if let Some(values) = &mut self.values {
            // The set can be half empty.
            let size = size_of::<Value>() + size_of_values(std::slice::from_ref(&value));
            if values.insert(value) {
                self.size += size;
            }
            return Ok(());
        }
        self.count += 1;
        match (self.kind, value) {
            (AggregateKind::Count, _) => {}
            // It would take 2^64 rows to overflow this.
            (AggregateKind::Sum | AggregateKind::Avg, Value::Int(n)) => {
                self.integer += i128::from(n)
            }
            (AggregateKind::Sum | AggregateKind::Avg, Value::Numeric(n)) => {
                self.numeric = check_numeric(add(std::mem::take(&mut self.numeric), n))?;
            }
            (AggregateKind::Min | AggregateKind::Max, value) => self.keep_best(value),
            (AggregateKind::Sum | AggregateKind::Avg, Value::Interval(span)) => {
                self.interval.add(span)
            }
            (AggregateKind::Sum | AggregateKind::Avg, Value::Real(n)) => {
                self.float.add(n.0.into());
            }
            (AggregateKind::Sum | AggregateKind::Avg, Value::Double(n)) => {
                self.float.add(n.0);
            }
            (kind, value) => unreachable!("{kind:?} of {value:?}"),
        }
        Ok(())
    }

    fn add_to_list(
        &mut self,
        arg: &Expr,
        plan: &ListPlan,
        distinct: bool,
        row: Row,
    ) -> Result<(), SqlError> {
        if let Some(filter) = &plan.filter
            && !filter.holds(row)?
        {
            return Ok(());
        }
        let value = arg.eval(row)?;
        if plan.delimiter.is_some() && value.is_null() {
            return Ok(());
        }
        let order = match distinct {
            true => &[][..],
            false => &plan.order[..],
        };
        let order = order.iter().map(|(e, _, _)| e.eval(row));
        let listed = Listed {
            order: order.collect::<Result<_, _>>()?,
            delimiter: match &plan.delimiter {
                Some(e) => e.eval(row)?,
                None => Value::Null,
            },
            value,
        };
        // The list can be half empty.
        self.size += size_of::<Listed>()
            + size_of_values(&listed.order)
            + size_of_values(std::slice::from_ref(&listed.value))
            + size_of_values(std::slice::from_ref(&listed.delimiter));
        self.list.push(listed);
        Ok(())
    }

    fn keep_best(&mut self, value: Value) {
        let better = match self.kind {
            AggregateKind::Min => Ordering::Less,
            _ => Ordering::Greater,
        };
        if self
            .best
            .as_ref()
            .is_none_or(|best| value.order(best) == better)
        {
            self.best = Some(value);
        }
    }

    /// The memory of the values that it holds, which can be long.
    fn size_of_values(&self) -> usize {
        let best = self.best.as_ref();
        let best = best.map_or(0, |v| size_of_values(std::slice::from_ref(v)));
        self.size + best + self.numeric.as_bigint_and_scale().0.bits() as usize / 8
    }

    fn merge(&mut self, other: Self) -> Result<(), SqlError> {
        for value in other.values.into_iter().flatten() {
            self.add(value)?;
        }
        if self.kind == AggregateKind::List {
            self.list.extend(other.list);
            self.size += other.size;
        }
        self.count += other.count;
        self.integer += other.integer;
        self.interval.merge(other.interval);
        self.float.merge(other.float);
        self.numeric = check_numeric(add(std::mem::take(&mut self.numeric), other.numeric))?;
        if let Some(value) = other.best {
            self.keep_best(value);
        }
        Ok(())
    }

    fn result(mut self, aggregate: &Aggregate) -> Result<Value, SqlError> {
        for value in self.values.take().into_iter().flatten() {
            self.add(value)?;
        }
        Ok(match self.kind {
            AggregateKind::Count => Value::Int(self.count as i64),
            AggregateKind::List => put_together(self.list, aggregate)?,
            _ if self.count == 0 => Value::Null,
            AggregateKind::Sum if aggregate.ty == Type::Int8 => {
                let sum = i64::try_from(self.integer);
                integer(sum.map_err(|_| out_of_range(Type::Int8))?, Type::Int8)?
            }
            AggregateKind::Sum | AggregateKind::Avg if aggregate.ty.is_float() => {
                let count = (self.kind == AggregateKind::Avg).then_some(self.count);
                self.float.total(count, aggregate.ty)?
            }
            AggregateKind::Sum | AggregateKind::Avg if aggregate.ty == Type::Interval => {
                let count = (self.kind == AggregateKind::Avg).then_some(self.count);
                self.interval.result(count)?
            }
            AggregateKind::Sum => Value::Numeric(self.sum()?),
            AggregateKind::Avg => Value::Numeric(divide(&self.sum()?, &self.count.into())),
            AggregateKind::Min | AggregateKind::Max => self.best.unwrap_or(Value::Null),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The sum of what two shards have.
    fn sum(a: &[f64], b: &[f64]) -> Option<String> {
        let [mut a, b] = [a, b].map(|list| {
            let mut sum = FloatSum::EMPTY;
            list.iter().for_each(|n| sum.add(*n));
            sum
        });
        a.merge(b);
        Some(a.total(None, Type::Double).ok()?.to_string())
    }

    #[test]
    fn too_large_sums_of_two_shards_are_errors() {
        const INF: f64 = f64::INFINITY;
        assert_eq!(sum(&[1e308, 1e308], &[-1e308, -1e308]), None);
        assert_eq!(sum(&[1e308], &[1e308]), None);
        assert_eq!(sum(&[1e308, 1e308], &[-INF]).unwrap(), "-Infinity");
        assert_eq!(sum(&[INF], &[-INF]).unwrap(), "NaN");
        assert_eq!(sum(&[f64::NAN, 1e308], &[1e308]).unwrap(), "NaN");
        assert_eq!(sum(&[-0.0], &[-0.0]).unwrap(), "-0");
        assert_eq!(sum(&[1.5], &[]).unwrap(), "1.5");
    }
}
