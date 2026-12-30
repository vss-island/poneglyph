//! Finds out from the filter of a query where the rows that can match are.

use super::explain::show_value;
use super::*;
use crate::sql::plan::Source;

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
    /// The rows with these entries in an index. If a shard can't use the index yet, it looks at
    /// everything instead.
    Index {
        index: TableNumber,
        place: Option<RowPlace>,
        range: RowRange,
    },
}

/// Where to look for the rows of a query, and in which direction so that they come in the order of the result.
/// Without a direction they have to be sorted.
pub(super) struct Choice {
    pub accesses: Vec<Access>,
    pub direction: Option<Direction>,
}

impl Access {
    /// The only shard with these rows, or `None` if they are on all.
    pub(super) fn shard(&self, count: ShardCount) -> Option<ShardId> {
        Some(match self {
            Self::Row(key) => key.shard(count),
            Self::Rows { place, .. } | Self::Index { place, .. } => count.shard_of((*place)?),
            Self::Everything => return None,
        })
    }

    /// Whether it can be more than one row.
    pub(super) fn is_large(&self) -> bool {
        !matches!(self, Self::Row(_))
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
///
/// `needed` is the number of rows that the whole result needs.
pub(super) fn choose_places(
    table: &Table,
    select: &Select,
    needed: Option<usize>,
    lookup: Option<&Lookup>,
) -> Choice {
    let known = KnownValues::new(table, select.filter.as_ref());
    let direction = |index: Option<&TableIndex>| known.direction(table, select, index);
    // Otherwise, reading the rows in their order is no better than sorting them.
    let has_order = |index: Option<&TableIndex>| needed.is_some() && direction(index).is_some();
    let own_index = known.choose_index(table, has_order);
    let own = known.accesses(table, own_index);
    if let Some(lookup) = lookup.filter(|_| own.iter().any(Access::is_large))
        && let Some((accesses, index)) = known.look_up(table, lookup, has_order)
    {
        return Choice {
            accesses,
            direction: direction(index),
        };
    }
    if own == [Access::Everything]
        && lookup.is_none()
        && select.filter.is_none()
        && !has_order(None)
        && let Some(index) = table.indexes.iter().find(|i| has_order(Some(i)))
    {
        return Choice {
            accesses: vec![Access::Index {
                index: index.number,
                place: None,
                range: RowRange::default(),
            }],
            direction: direction(Some(index)),
        };
    }
    let index = own_index.filter(|_| own != [Access::Everything]);
    Choice {
        accesses: own,
        direction: direction(index),
    }
}

/// Where a query looks for the rows of a table, for `EXPLAIN`.
pub(super) struct Described {
    pub is_everything: bool,
    /// `None` for the primary key.
    pub index: Option<TableNumber>,
    /// What decides about the places.
    pub conditions: Vec<String>,
    /// The columns in these.
    pub columns: Vec<usize>,
    /// How many shards have such places, if that is known.
    pub shards: Option<usize>,
    pub has_order: bool,
}

/// `looked_up` are the columns whose values come from other rows, which aren't known yet.
pub(super) fn describe(
    table: &Table,
    select: &Select,
    needed: Option<usize>,
    looked_up: Option<&[usize]>,
    count: ShardCount,
) -> Described {
    // Which values these are makes no difference for what is chosen.
    let lookup = looked_up.map(|columns| Lookup {
        columns: columns.to_vec(),
        keys: vec![vec![Value::Bool(false); columns.len()]],
        _memory: None,
    });
    let choice = choose_places(table, select, needed, lookup.as_ref());
    let first = choice.accesses.first();
    let index = match first {
        Some(Access::Index { index, .. }) => Some(*index),
        _ => None,
    };
    let is_everything = first == Some(&Access::Everything);
    let known = KnownValues::new(table, select.filter.as_ref());
    let columns = match index {
        Some(number) => table.indexes.iter().find(|i| i.number == number),
        None => None,
    };
    let columns = columns.map_or(&table.key, |index| &index.columns);
    // The accesses only show this if the filter alone led to them.
    let is_looked_up = |column: &usize| looked_up.is_some_and(|all| all.contains(column));
    let mut conditions = Vec::new();
    let mut used = Vec::new();
    let mut uses_other_rows = false;
    for column in columns.iter().filter(|_| !is_everything) {
        used.push(*column);
        let name = &table.columns[*column].name;
        match &known.choices[*column] {
            _ if is_looked_up(column) => {
                uses_other_rows = true;
                conditions.push(format!("{name} = (each value that is needed)"));
                continue;
            }
            Some(choices) => {
                conditions.push(match &choices[..] {
                    [value] => format!("{name} = {}", show_value(value)),
                    values => format!("{name} IN ({} values)", values.len()),
                });
                continue;
            }
            None => {}
        }
        for (bound, op) in [(&known.low[*column], '>'), (&known.high[*column], '<')] {
            if let Some((value, includes)) = bound {
                let equal = if *includes { "=" } else { "" };
                conditions.push(format!("{name} {op}{equal} {}", show_value(value)));
            }
        }
        break;
    }
    let shards = (!uses_other_rows).then(|| {
        let shards = choice.accesses.iter().map(|access| access.shard(count));
        let shards: Option<HashSet<_>> = shards.collect();
        shards.map_or(count.shards().count(), |shards| shards.len())
    });
    Described {
        is_everything,
        index,
        conditions,
        columns: used,
        shards,
        has_order: choice.direction.is_some(),
    }
}

/// A join starts with rows that are in memory if there are no more than these.
const FEW_ROWS: usize = 1_000;

/// How many rows of a table a query has to read, as far as one can tell without looking. Lower is
/// better.
pub(in crate::sql) fn cost(relation: &Relation, filter: Option<&Expr>) -> usize {
    let of_one = |access| match access {
        Access::Row(_) => 0,
        Access::Rows { place: Some(_), .. } | Access::Index { place: Some(_), .. } => 1,
        Access::Rows { place: None, .. } | Access::Index { place: None, .. } => 2,
        Access::Everything if filter.is_some() => 3,
        Access::Everything => 4,
    };
    match relation {
        Relation::Table(table) => {
            let known = KnownValues::new(table, filter);
            let index = known.choose_index(table, |_| false);
            let accesses = known.accesses(table, index);
            accesses.into_iter().map(of_one).max().unwrap_or(0)
        }
        // These are here already, and others can be found by the values of a few rows.
        Relation::With(reader) => match reader.rows.as_ref().map(|kept| &kept.rows) {
            Some(Ok(rows)) if rows.len() <= FEW_ROWS => 1,
            _ => of_one(Access::Everything),
        },
        Relation::Computed(computed) => {
            let count = match &computed.source {
                Source::Values(rows) => Some(rows.len()),
                Source::Function { function, args, .. } => super::computed::count(*function, args),
            };
            match count {
                Some(count) if count > FEW_ROWS => of_one(Access::Everything),
                _ => 1,
            }
        }
        _ => of_one(Access::Everything),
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
            let known = KnownValues::new(table, filter);
            let is_known = |i: &usize| columns.contains(i) || known.choices[*i].is_some();
            let leads_there = |key: &[usize]| {
                let mut found = key.iter().take_while(|i| is_known(i));
                found.any(|i| columns.contains(i))
            };
            if table.indexes.iter().any(|i| leads_there(&i.columns)) {
                return true;
            }
            match &table.placed_by {
                None => table.key.iter().all(is_known),
                // Otherwise every shard would have to look for every value.
                Some(placed_by) => placed_by.iter().all(is_known) && leads_there(&table.key),
            }
        }
        Relation::Schema(_)
        | Relation::With(_)
        | Relation::Operation(_)
        | Relation::Windowed(_)
        | Relation::Computed(_) => false,
        Relation::Query(query) => columns.iter().any(|i| query.select.origin(*i).is_some()),
    }
}

/// How many values it takes at most to write down the keys that [`choose_places`] looks for, with one for
/// each column of the table.
pub(super) fn key_cells(table: &Table, filter: Option<&Expr>) -> usize {
    let known = KnownValues::new(table, filter);
    let keys = |columns: &[usize]| {
        let choices = columns.iter().map_while(|i| known.choices[*i].as_ref());
        choices.fold(1, |keys: usize, c| keys.saturating_mul(c.len()))
    };
    let of_indexes = table.indexes.iter().map(|i| keys(&i.columns));
    let most = of_indexes.fold(keys(&table.key), usize::max);
    most.saturating_mul(table.columns.len())
}

/// The keys of all rows that can match, each with a row that has only the values of its primary key. `None` if the filter
/// doesn't give all of their values, or if there are more than `most`.
pub(in crate::sql) fn complete_keys(
    table: &Table,
    filter: Option<&Expr>,
    most: usize,
) -> Option<BTreeMap<RowKey, Vec<Value>>> {
    let known = KnownValues::new(table, filter);
    let choices = table.key.iter().map(|i| known.choices[*i].as_ref());
    let count = choices
        .map(|c| c.map(Vec::len))
        .try_fold(1, |count: usize, c| {
            let count = count.saturating_mul(c?);
            (count <= most).then_some(count)
        });
    count?;
    let (rows, found) = known.combinations(table, &table.key);
    let rows = rows.into_iter().map(|row| (table.row_key(&row), row));
    (found == table.key.len()).then(|| rows.collect())
}

/// The most places where a query looks up something. With more, it reads the whole table.
pub(super) const MAX_ACCESSES: usize = 10_000;
/// The most values that finding these places can keep in memory.
const MAX_CELLS: usize = 1_000_000;

/// What a filter says about the columns of all rows that can match.
#[derive(Clone)]
struct KnownValues {
    /// The only values that a column can have. None of them is null.
    choices: Vec<Option<Vec<Value>>>,
    /// The lowest and highest value of a column, and whether it can have that value itself.
    low: Vec<Option<(Value, bool)>>,
    high: Vec<Option<(Value, bool)>>,
}

impl KnownValues {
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
                Expr::InSet(value, set) => {
                    let values = set.values();
                    if let Some(column) = column_of(value)
                        && values.len() <= MAX_ACCESSES
                    {
                        known.choose(column, values.iter().cloned().collect());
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

    /// The index that leaves out the most rows, as far as one can tell without looking, or `None` if the
    /// primary key is as good.
    fn choose_index<'t>(
        &self,
        table: &'t Table,
        has_order: impl Fn(Option<&TableIndex>) -> bool,
    ) -> Option<&'t TableIndex> {
        // The number of columns with known values, and then whether the next one has a range.
        let reach = |columns: &[usize]| {
            let is_known = |i: &&usize| self.choices[**i].is_some();
            let found = columns.iter().take_while(is_known).count();
            let next = columns.get(found);
            let has_range = next.is_some_and(|i| self.low[*i].is_some() || self.high[*i].is_some());
            (found, has_range)
        };
        let own = reach(&table.key);
        if own.0 == table.key.len() {
            return None;
        }
        // An old table can only find complete keys.
        let own = match table.placed_by {
            Some(_) => own,
            None => (0, false),
        };
        let mut best = (own, has_order(None));
        let mut chosen = None;
        for index in &table.indexes {
            let reach = reach(&index.columns);
            let this = (reach, has_order(Some(index)));
            if reach != (0, false) && this > best {
                best = this;
                chosen = Some(index);
            }
        }
        chosen
    }

    /// Where rows are that have one of these keys and match the filter. `None` if those are too many places.
    fn look_up<'t>(
        &self,
        table: &'t Table,
        lookup: &Lookup,
        has_order: impl Fn(Option<&TableIndex>) -> bool,
    ) -> Option<(Vec<Access>, Option<&'t TableIndex>)> {
        let Lookup { columns, keys, .. } = lookup;
        let mut known = self.clone();
        let mut accesses = Vec::new();
        let mut seen = HashSet::new();
        // Different keys can lead to the same places, and finding those takes time as well.
        let mut found = 0;
        // Every key is about the same columns, so all of them have the same index.
        let mut chosen = None;
        for key in keys {
            for (column, value) in columns.iter().zip(key) {
                known.choices[*column] = Some(vec![value.clone()]);
            }
            let index = *chosen.get_or_insert_with(|| known.choose_index(table, &has_order));
            for access in known.accesses(table, index) {
                found += 1;
                if access == Access::Everything || found > MAX_ACCESSES {
                    return None;
                }
                if seen.insert(access.clone()) {
                    accesses.push(access);
                }
            }
        }
        Some((accesses, chosen.flatten()))
    }

    /// No row is in two of them. All of them are in the index if there is one, and otherwise in the primary
    /// key. If the index can't be used after all, this is [`Access::Everything`].
    fn accesses(&self, table: &Table, index: Option<&TableIndex>) -> Vec<Access> {
        let found = match index {
            Some(index) => self.index_accesses(table, index),
            None => self.row_accesses(table),
        };
        found
            .filter(|accesses| accesses.len() <= MAX_ACCESSES)
            .unwrap_or_else(|| vec![Access::Everything])
    }

    /// Every combination of values for the first of these columns, as rows that have no others. Also returns
    /// how many columns that are.
    fn combinations(&self, table: &Table, columns: &[usize]) -> (Vec<Vec<Value>>, usize) {
        let mut rows = vec![vec![Value::Null; table.columns.len()]];
        let mut found = 0;
        for column in columns {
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
        (rows, found)
    }

    fn index_accesses(&self, table: &Table, index: &TableIndex) -> Option<Vec<Access>> {
        let (rows, found) = self.combinations(table, &index.columns);
        let (known, rest) = index.columns.split_at(found);
        let none = (&None, &None);
        let (low, high) = match rest.first() {
            Some(next) => (&self.low[*next], &self.high[*next]),
            None => none,
        };
        if known.is_empty() && (low, high) == none {
            return None;
        }
        // The columns that decide about the shard can also be known without being in the index.
        let place = |row: &[Value]| {
            let values = table.placed_by.as_ref()?.iter().map(|column| {
                if known.contains(column) {
                    return Some(&row[*column]);
                }
                match self.choices[*column].as_deref()? {
                    [value] => Some(value),
                    _ => None,
                }
            });
            Some(place_of(values.collect::<Option<Vec<_>>>()?.into_iter()))
        };
        let accesses: HashSet<_> = rows
            .iter()
            .map(|row| Access::Index {
                index: index.number,
                place: place(row),
                range: shortened(range_of(
                    known.iter().map(|i| &row[*i]),
                    low,
                    high,
                    |value, out| put_value(Some(value), out),
                )),
            })
            .collect();
        Some(without_empty(accesses))
    }

    fn row_accesses(&self, table: &Table) -> Option<Vec<Access>> {
        let (rows, found) = self.combinations(table, &table.key);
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
                range: range_of(
                    known.iter().map(|i| &row[*i]),
                    low,
                    high,
                    Value::store_sorted,
                ),
            });
            ranges.collect()
        };
        Some(without_empty(accesses))
    }

    /// The direction in which an index, or without one the primary key, has to be read so that the rows come
    /// in the order of the result, or `None` if they have to be sorted.
    fn direction(
        &self,
        table: &Table,
        select: &Select,
        index: Option<&TableIndex>,
    ) -> Option<Direction> {
        if select.grouping.is_some() || select.order.is_empty() {
            return None;
        }
        // The entries of an index with the same values are in the order of the primary key.
        let key = table.placed_by.is_some().then_some(&table.key);
        if index.is_none() && key.is_none() {
            return None;
        }
        let is_complete = key.is_some();
        let columns = index.map(|i| &i.columns).into_iter().chain(key).flatten();
        let is_fixed = |i: &usize| self.choices[*i].as_ref().is_some_and(|c| c.len() == 1);
        let mut key = columns.filter(|i| !is_fixed(i));
        let mut passed = Vec::new();
        let mut direction = None;
        for order in &select.order {
            let by = match &order.by {
                SortKey::Expr(e) => e,
                SortKey::Output(index) => &select.output[*index],
            };
            let column = column_of(without_conversion(by))?;
            if is_fixed(&column) || passed.contains(&column) {
                continue;
            }
            let Some(next) = key.find(|i| !passed.contains(*i)) else {
                // No two rows have the same key, so nothing after it matters.
                if is_complete {
                    break;
                }
                return None;
            };
            let this = if order.descending {
                Direction::Descending
            } else {
                Direction::Ascending
            };
            // Null is the last in an index, and the primary key has none.
            let has_nulls_there =
                table.columns[column].never_null() || order.nulls_first == order.descending;
            if *next != column || *direction.get_or_insert(this) != this || !has_nulls_there {
                return None;
            }
            passed.push(column);
        }
        Some(direction.unwrap_or(Direction::Ascending))
    }
}

/// What is converted, if the values keep their order and stay different. `UNION` does this to columns of different
/// types.
fn without_conversion(e: &Expr) -> &Expr {
    match e {
        Expr::Cast(e, Type::Int2 | Type::Int4 | Type::Int8, Type::Numeric)
        | Expr::Cast(e, Type::Real, Type::Double)
        | Expr::Cast(e, Type::Date, Type::Timestamp | Type::Timestamptz)
        | Expr::Cast(e, Type::Timestamp, Type::Timestamptz) => e,
        _ => e,
    }
}

fn without_empty(accesses: HashSet<Access>) -> Vec<Access> {
    let is_empty = |access: &Access| match access {
        Access::Rows { range, .. } | Access::Index { range, .. } => {
            range.end.as_ref().is_some_and(|e| *e <= range.start)
        }
        _ => false,
    };
    accesses.into_iter().filter(|a| !is_empty(a)).collect()
}

/// The keys that begin with these values, and go on with one from `low` to `high`. `put` adds the form that a
/// value has in the keys.
fn range_of<'a>(
    values: impl Iterator<Item = &'a Value>,
    low: &Option<(Value, bool)>,
    high: &Option<(Value, bool)>,
    put: impl Fn(&Value, &mut Vec<u8>),
) -> RowRange {
    let mut prefix = Vec::new();
    values.for_each(|value| put(value, &mut prefix));
    let with = |value: &Value| {
        let mut key = prefix.clone();
        put(value, &mut key);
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
