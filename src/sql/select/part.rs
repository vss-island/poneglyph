//! Groups and sorts the rows of one shard, and puts the results of all shards together.

use super::*;

/// An output row with the values that it is sorted by. If the output can't be computed, that only
/// matters if the row is in the result.
type Sortable = (Vec<Value>, Result<Vec<Value>, SqlError>);
type Groups = HashMap<Vec<Value>, Vec<Total>>;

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
    groups: Groups,
    /// For joins, the size of the result.
    memory: Option<Reserved>,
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
            groups: HashMap::new(),
            memory,
        }
    }

    /// Adds the stored form of a row. The column after the last one is its posting time.
    pub(super) fn add_stored(
        &mut self,
        table: &Table,
        stored: &[u8],
        posted_at: Option<Time>,
    ) -> Result<Progress, SqlError> {
        let row = table.decode_row(stored).ok_or_else(|| {
            let message = format!("a stored row of \"{}\" can't be read", table.name);
            SqlError::new(code::CORRUPT, message)
        })?;
        self.add(&|i| match row.get(i) {
            Some(value) => value.clone(),
            None => posted_at.map_or(Value::Null, |at| Value::Int(at.get() as i64)),
        })
    }

    pub fn add(&mut self, row: Row) -> Result<Progress, SqlError> {
        if let Some(filter) = &self.select.filter
            && !filter.holds(row)?
        {
            return Ok(Progress::More);
        }
        if let Some(grouping) = &self.select.grouping {
            let key = compute(&grouping.keys, row)?;
            let totals = match self.groups.entry(key) {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => {
                    if let Some(memory) = &mut self.memory {
                        memory.grow(size_of_group(e.key(), grouping.aggregates.len()))?;
                    }
                    e.insert(grouping.aggregates.iter().map(Total::new).collect())
                }
            };
            for (total, aggregate) in totals.iter_mut().zip(&grouping.aggregates) {
                match &aggregate.arg {
                    None => total.add(Value::Bool(true))?,
                    Some(arg) => {
                        let before = total.size_of_values();
                        total.add(arg.eval(row)?)?;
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
        let is_full = |rows: &Vec<_>| self.needed.is_some_and(|n| rows.len() >= n);
        if !sorted && is_full(&self.rows) {
            return Ok(Progress::Full); // For LIMIT 0
        }
        let row = sortable(&self.select, row)?;
        if let Some(memory) = &mut self.memory {
            memory.grow(size_of_row(&row))?;
        }
        self.rows.push(row);
        // Now and then, drop the rows that are too late in the order to be in the result.
        if sorted
            && self
                .needed
                .is_some_and(|n| self.rows.len() / 2 > n.max(1_000))
        {
            sort(&self.select.order, &mut self.rows, self.needed);
            if let Some(memory) = &mut self.memory {
                memory.shrink_to(self.rows.iter().map(size_of_row).sum());
            }
        }
        Ok(if !sorted && is_full(&self.rows) {
            Progress::Full
        } else {
            Progress::More
        })
    }

    /// The number of rows that it holds.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// The rows are in no order yet. [`merge`] sorts them, because a shard can't pause meanwhile.
    pub fn finish(mut self) -> PartResult {
        if self.needed.is_some_and(|n| self.rows.len() > n) {
            sort(&self.select.order, &mut self.rows, self.needed);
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
    let mut size = 0;
    let values = exprs.iter().map(|e| {
        let value = e.eval(row)?;
        if let Value::Text(text) = &value {
            size += text.len();
        }
        check_row_size(size)?;
        Ok(value)
    });
    values.collect()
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

pub(super) fn sort(order: &[Order], rows: &mut Vec<Sortable>, needed: Option<usize>) {
    if !order.is_empty() {
        rows.sort_by(|(a, _), (b, _)| {
            let values = a.iter().zip(b).zip(order);
            let compared = values.map(|((a, b), order)| compare(a, b, order));
            compared.fold(Ordering::Equal, Ordering::then)
        });
    }
    if let Some(needed) = needed {
        rows.truncate(needed);
    }
}

fn compare(a: &Value, b: &Value, order: &Order) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (false, false) if order.descending => b.order(a),
        (false, false) => a.order(b),
        (true, true) => Ordering::Equal,
        (a_is_null, _) if a_is_null == order.nulls_first => Ordering::Less,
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
            match groups.entry(key) {
                Entry::Vacant(e) => {
                    e.insert(totals);
                }
                Entry::Occupied(mut e) => {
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
    sort(&select.order, &mut rows, needed);
    let rows = rows.into_iter().map(|(_, output)| output);
    Ok((rows.collect::<Result<_, _>>()?, memory))
}

/// An aggregate that is being computed.
#[derive(Debug, Serialize, Deserialize)]
struct Total {
    kind: AggregateKind,
    /// The number of values that were not null.
    count: u64,
    /// For sums of integers.
    integer: i128,
    #[serde(with = "numeric")]
    numeric: BigDecimal,
    /// The smallest or largest value.
    best: Option<Value>,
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
            best: None,
        }
    }

    fn add(&mut self, value: Value) -> Result<(), SqlError> {
        if value.is_null() {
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
            (kind, value) => unreachable!("{kind:?} of {value:?}"),
        }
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
        best + self.numeric.as_bigint_and_scale().0.bits() as usize / 8
    }

    fn merge(&mut self, other: Self) -> Result<(), SqlError> {
        self.count += other.count;
        self.integer += other.integer;
        self.numeric = check_numeric(add(std::mem::take(&mut self.numeric), other.numeric))?;
        if let Some(value) = other.best {
            self.keep_best(value);
        }
        Ok(())
    }

    fn result(self, aggregate: &Aggregate) -> Result<Value, SqlError> {
        Ok(match self.kind {
            AggregateKind::Count => Value::Int(self.count as i64),
            _ if self.count == 0 => Value::Null,
            AggregateKind::Sum if aggregate.ty == Type::Int8 => {
                let sum = i64::try_from(self.integer);
                integer(sum.map_err(|_| out_of_range(Type::Int8))?, Type::Int8)?
            }
            AggregateKind::Sum => Value::Numeric(self.numeric),
            AggregateKind::Avg => Value::Numeric(divide(&self.numeric, &self.count.into())),
            AggregateKind::Min | AggregateKind::Max => self.best.unwrap_or(Value::Null),
        })
    }
}
