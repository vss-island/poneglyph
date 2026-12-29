//! Finds out from the filter of a query where the rows that can match are.

use super::*;

/// Where the rows that can match are.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(super) enum Access {
    Row(RowKey),
    /// The rows with these keys, on the shard of `place` if that is known.
    Rows {
        place: Option<RowPlace>,
        range: RowRange,
    },
    Everything,
}

impl Access {
    /// The only shard with these rows, or `None` if they are on all.
    pub(super) fn shard(&self, count: ShardCount) -> Option<ShardId> {
        Some(match self {
            Self::Row(key) => key.shard(count),
            Self::Rows { place, .. } => count.shard_of((*place)?),
            Self::Everything => return None,
        })
    }

    /// Whether it can be more than one row.
    pub(super) fn is_large(&self) -> bool {
        matches!(self, Self::Rows { .. } | Self::Everything)
    }
}

/// Asks only for rows whose `columns` have the values of one of the `keys`. Others can come too.
pub(in crate::sql) struct Lookup {
    pub columns: Vec<usize>,
    pub keys: Vec<Vec<Value>>,
    /// For those of a join.
    pub _memory: Option<Reserved>,
}

/// Finds the smallest places to look, from conditions such as `id = …` and from what a join looks
/// up. The conditions are still checked for every row, so this only has to include all rows that
/// can match.
pub(super) fn choose_accesses(
    table: &Table,
    filter: Option<&Expr>,
    lookup: Option<&Lookup>,
) -> Vec<Access> {
    let mut known = Known::new(table, filter);
    let own = known.accesses(table);
    let lookup = lookup.filter(|_| own.iter().any(Access::is_large));
    let Some(Lookup { columns, keys, .. }) = lookup else {
        return own;
    };
    let mut accesses = Vec::new();
    let mut seen = HashSet::new();
    // Different keys can lead to the same places, and finding those takes time as well.
    let mut found = 0;
    for key in keys {
        for (column, value) in columns.iter().zip(key) {
            known.choices[*column] = Some(vec![value.clone()]);
        }
        for access in known.accesses(table) {
            found += 1;
            if access == Access::Everything || found > MAX_ACCESSES {
                return own;
            }
            if seen.insert(access.clone()) {
                accesses.push(access);
            }
        }
    }
    accesses
}

/// How many rows of a table a query has to read, as far as one can tell without looking. Lower is
/// better.
pub(in crate::sql) fn cost(relation: &Relation, filter: Option<&Expr>) -> usize {
    let of_one = |access| match access {
        Access::Row(_) => 0,
        Access::Rows { place: Some(_), .. } => 1,
        Access::Rows { place: None, .. } => 2,
        Access::Everything if filter.is_some() => 3,
        Access::Everything => 4,
    };
    match relation {
        Relation::Table(table) => {
            let accesses = Known::new(table, filter).accesses(table);
            accesses.into_iter().map(of_one).max().unwrap_or(0)
        }
        Relation::Schema(_) => of_one(Access::Everything),
    }
}

/// Whether rows can be found by the values of these columns, and those that the filter gives.
pub(in crate::sql) fn can_look_up(
    relation: &Relation,
    filter: Option<&Expr>,
    columns: &[usize],
) -> bool {
    match relation {
        Relation::Table(table) => {
            let known = Known::new(table, filter);
            let is_known = |i: &usize| columns.contains(i) || known.choices[*i].is_some();
            match &table.placed_by {
                None => table.key.iter().all(is_known),
                // Otherwise every shard would have to look for every value.
                Some(placed_by) => {
                    let mut found = table.key.iter().take_while(|i| is_known(i));
                    placed_by.iter().all(is_known) && found.any(|i| columns.contains(i))
                }
            }
        }
        Relation::Schema(_) => false,
    }
}

/// How many values it takes to write down the keys that [`choose_accesses`] looks for, with one for each
/// column of the table.
pub(super) fn key_cells(table: &Table, filter: Option<&Expr>) -> usize {
    let known = Known::new(table, filter);
    let choices = table.key.iter().map_while(|i| known.choices[*i].as_ref());
    let keys = choices.fold(1, |keys: usize, c| keys.saturating_mul(c.len()));
    keys.saturating_mul(table.columns.len())
}

/// The most places where a query looks up something. With more, it reads the whole table.
pub(super) const MAX_ACCESSES: usize = 10_000;
/// The most values that finding these places can keep in memory.
const MAX_CELLS: usize = 1_000_000;

/// What a filter says about the columns of all rows that can match.
struct Known {
    /// The only values that a column can have. None of them is null.
    choices: Vec<Option<Vec<Value>>>,
    /// The lowest and highest value of a column, and whether it can have that value itself.
    low: Vec<Option<(Value, bool)>>,
    high: Vec<Option<(Value, bool)>>,
}

impl Known {
    fn new(table: &Table, filter: Option<&Expr>) -> Self {
        let count = table.columns.len();
        let mut known = Self {
            choices: vec![None; count],
            low: vec![None; count],
            high: vec![None; count],
        };
        let mut conditions: Vec<&Expr> = filter.into_iter().collect();
        while let Some(condition) = conditions.pop() {
            match condition {
                Expr::And(a, b) => conditions.extend([&**a, &**b]),
                Expr::Compare(op, a, b) => {
                    known.compare(a, *op, b);
                    known.compare(b, op.swapped(), a);
                }
                Expr::Between(value, low, high) => {
                    known.compare(value, CompareOp::GreaterOrEqual, low);
                    known.compare(value, CompareOp::LessOrEqual, high);
                }
                Expr::In(value, list) => {
                    let list = list.iter().map(|e| e.constant()?.ok());
                    if let (Some(column), Some(mut list)) =
                        (column_of(value), list.collect::<Option<Vec<_>>>())
                    {
                        list.retain(|value| !value.is_null());
                        known.choose(column, list);
                    }
                }
                _ => {}
            }
        }
        known
    }

    fn choose(&mut self, column: usize, values: Vec<Value>) {
        let choices = &mut self.choices[column];
        if choices.as_ref().is_none_or(|c| values.len() < c.len()) {
            *choices = Some(values);
        }
    }

    fn compare(&mut self, column: &Expr, op: CompareOp, value: &Expr) {
        let Some(index) = column_of(column) else {
            return;
        };
        let Some(Ok(value)) = value.constant() else {
            return;
        };
        if value.is_null() {
            return;
        }
        // The first one is as good as any other. Whatever it lets through is checked again.
        let bound = |bound: &mut Option<_>, includes| {
            bound.get_or_insert((value.clone(), includes));
        };
        match op {
            CompareOp::Equal => self.choose(index, vec![value]),
            CompareOp::NotEqual => {}
            CompareOp::Greater => bound(&mut self.low[index], false),
            CompareOp::GreaterOrEqual => bound(&mut self.low[index], true),
            CompareOp::Less => bound(&mut self.high[index], false),
            CompareOp::LessOrEqual => bound(&mut self.high[index], true),
        }
    }

    /// No row is in two of them.
    fn accesses(&self, table: &Table) -> Vec<Access> {
        self.row_accesses(table)
            .filter(|accesses| accesses.len() <= MAX_ACCESSES)
            .unwrap_or_else(|| vec![Access::Everything])
    }

    fn row_accesses(&self, table: &Table) -> Option<Vec<Access>> {
        // Every combination of values for the first columns of the key.
        let mut rows = vec![vec![Value::Null; table.columns.len()]];
        let mut found = 0;
        for column in &table.key {
            let Some(choices) = &self.choices[*column] else {
                break;
            };
            let count = rows.len() * choices.len();
            if count > MAX_ACCESSES || count * table.columns.len() > MAX_CELLS {
                break;
            }
            let more = rows.iter().flat_map(|row| {
                choices.iter().map(|value| {
                    let mut row = row.clone();
                    row[*column] = value.clone();
                    row
                })
            });
            rows = more.collect();
            found += 1;
        }
        let accesses: HashSet<_> = if found == table.key.len() {
            let keys = rows.iter().map(|row| table.row_key(row));
            keys.map(Access::Row).collect()
        } else {
            let placed_by = table.placed_by.as_ref()?;
            let (known, rest) = table.key.split_at(found);
            let (low, high) = (&self.low[rest[0]], &self.high[rest[0]]);
            if known.is_empty() && low.is_none() && high.is_none() {
                return None;
            }
            let has_place = placed_by.iter().all(|i| known.contains(i));
            let ranges = rows.iter().map(|row| Access::Rows {
                place: has_place.then(|| place_of(placed_by.iter().map(|i| &row[*i]))),
                range: range_of(known.iter().map(|i| &row[*i]), low, high),
            });
            ranges.collect()
        };
        let is_empty = |access: &Access| match access {
            Access::Rows { range, .. } => range.end.as_ref().is_some_and(|e| *e <= range.start),
            _ => false,
        };
        Some(accesses.into_iter().filter(|a| !is_empty(a)).collect())
    }
}

/// The keys that begin with these values, and go on with one from `low` to `high`.
fn range_of<'a>(
    values: impl Iterator<Item = &'a Value>,
    low: &Option<(Value, bool)>,
    high: &Option<(Value, bool)>,
) -> RowRange {
    let mut prefix = Vec::new();
    values.for_each(|value| value.store_sorted(&mut prefix));
    let with = |value: &Value| {
        let mut key = prefix.clone();
        value.store_sorted(&mut key);
        key
    };
    let start = match low {
        None => Some(prefix.clone()),
        Some((value, true)) => Some(with(value)),
        Some((value, false)) => after_all(with(value)),
    };
    let end = match high {
        None => after_all(prefix.clone()),
        Some((value, true)) => after_all(with(value)),
        Some((value, false)) => Some(with(value)),
    };
    match start {
        Some(start) => RowRange { start, end },
        // No key is that high.
        None => RowRange {
            start: Vec::new(),
            end: Some(Vec::new()),
        },
    }
}

/// The first key after all those that begin with `prefix`.
pub(super) fn after_all(mut prefix: Vec<u8>) -> Option<Vec<u8>> {
    while prefix.pop_if(|b| *b == u8::MAX).is_some() {}
    *prefix.last_mut()? += 1;
    Some(prefix)
}

/// The column that an expression has the value of.
pub(super) fn column_of(e: &Expr) -> Option<usize> {
    match e {
        Expr::Column(index) => Some(*index),
        // A number stays the same if its type has room for all numbers of the other one.
        Expr::Cast(e, Type::Int2 | Type::Int4, Type::Int8)
        | Expr::Cast(e, Type::Int2, Type::Int4) => column_of(e),
        _ => None,
    }
}

/// See [`Scan::direction`].
pub(super) fn key_direction(select: &Select) -> Option<Direction> {
    let [Relation::Table(table)] = &*select.tables else {
        return None;
    };
    if select.grouping.is_some() || select.order.is_empty() || table.placed_by.is_none() {
        return None;
    }
    let known = Known::new(table, select.filter.as_ref());
    let is_fixed = |i: &usize| known.choices[*i].as_ref().is_some_and(|c| c.len() == 1);
    let mut key = table.key.iter().filter(|i| !is_fixed(i)).peekable();
    let mut direction = None;
    for order in &select.order {
        let by = match &order.by {
            SortKey::Expr(e) => e,
            SortKey::Output(index) => &select.output[*index],
        };
        let column = column_of(by)?;
        if is_fixed(&column) {
            continue;
        }
        // No two rows have the same key, so nothing after it matters.
        let Some(next) = key.next() else { break };
        let this = if order.descending {
            Direction::Descending
        } else {
            Direction::Ascending
        };
        if *next != column || *direction.get_or_insert(this) != this {
            return None;
        }
    }
    Some(direction.unwrap_or(Direction::Ascending))
}
