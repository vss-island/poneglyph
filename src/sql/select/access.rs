//! Finds out from the filter of a query where the rows that can match are.

use super::explain::show_value;
use super::*;
use crate::looks::Look;
use crate::sql::plan::{FirstOfEach, Source};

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
    /// The columns whose values the filter gives together, and how many such keys there are.
    together: Option<(Vec<usize>, usize)>,
    /// See [`Scan::first_of_each`].
    pub first_of_each: Option<(usize, Direction)>,
}

impl Access {
    /// What a commit has to check so that this would find the same rows again.
    pub(super) fn look(&self, table: TableNumber) -> Look {
        match self {
            Self::Row(key) => Look::Row(key.clone()),
            Self::Rows { range, .. } => Look::Rows {
                table,
                range: range.clone(),
            },
            Self::Everything => Look::Rows {
                table,
                range: RowRange::default(),
            },
            Self::Index { index, range, .. } => Look::Index {
                table,
                index: *index,
                range: range.clone(),
            },
        }
    }

    /// The only shard with these rows, or `None` if they are on all.
    pub(super) fn shard(&self, count: ShardCount) -> Option<ShardId> {
        Some(match self {
            Self::Row(key) => key.shard(count),
            Self::Rows { place, .. } | Self::Index { place, .. } => count.shard_of((*place)?),
            Self::Everything => return None,
        })
    }

    /// What decides about the order in which places are read: where they are in the primary key or the index.
    fn position(&self) -> (&[u8], Option<&[u8]>, Option<RowPlace>) {
        match self {
            Self::Row(key) => (&key.key, None, Some(key.place)),
            Self::Rows { place, range } | Self::Index { place, range, .. } => {
                (&range.start, range.end.as_deref(), *place)
            }
            Self::Everything => (&[], None, None),
        }
    }

    /// Takes a range in that begins where this one ends. Returns whether that was so.
    fn goes_on_with(&mut self, next: &mut Self) -> bool {
        let (range, next) = match (self, next) {
            (Self::Rows { place, range }, Self::Rows { place: p, range: r }) if place == p => {
                (range, r)
            }
            // With a place, others can have the same entries, and that shows only while the ranges are the same.
            (
                Self::Index {
                    index,
                    place: None,
                    range,
                },
                Self::Index {
                    index: i,
                    place: None,
                    range: r,
                },
            ) if index == i => (range, r),
            _ => return false,
        };
        let touches = range.end.as_ref() == Some(&next.start);
        if touches {
            range.end = next.end.take();
        }
        touches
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

impl Lookup {
    /// What the filter itself asks for by several columns together, as in `(a, b) IN ((1, 2), (3, 4))`.
    fn of(filter: Option<&Expr>) -> Option<Self> {
        let mut conditions: Vec<&Expr> = filter.into_iter().collect();
        while let Some(condition) = conditions.pop() {
            let (row, keys) = match condition {
                Expr::And(a, b) => {
                    conditions.extend([&**a, &**b]);
                    continue;
                }
                Expr::In(e, list) if let Expr::Row(row) = &**e => {
                    let keys = list.iter().map(|e| e.constant()?.ok());
                    (row, keys.collect::<Option<Vec<_>>>())
                }
                Expr::InSet(e, set) if let Expr::Row(row) = &**e => {
                    let values = set.values();
                    let few = values.len() <= MAX_ACCESSES;
                    (row, few.then(|| values.iter().cloned().collect()))
                }
                _ => continue,
            };
            let places = row.iter().map(column_of).enumerate();
            let places: Vec<_> = places.filter_map(|(i, c)| Some((i, c?))).collect();
            let Some(keys) = keys.filter(|_| !places.is_empty()) else {
                continue;
            };
            let keys = keys.into_iter().filter_map(|row| {
                let Value::Array(items) = row else {
                    return None;
                };
                let items = places.iter().map(|(i, _)| items[*i].clone());
                // Nothing equals null.
                items.map(|v| (!v.is_null()).then_some(v)).collect()
            });
            return Some(Self {
                keys: keys.collect(),
                columns: places.into_iter().map(|(_, column)| column).collect(),
                _memory: None,
            });
        }
        None
    }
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
    if let Some(first) = &select.first_of_each
        && lookup.is_none()
        && let Some(choice) = known.first_of_each(table, first)
    {
        return choice;
    }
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
            together: None,
            first_of_each: None,
        };
    }
    if own.iter().any(Access::is_large)
        && let Some(lookup) = Lookup::of(select.filter.as_ref())
        && let Some((accesses, index)) = known.look_up(table, &lookup, has_order)
    {
        return Choice {
            accesses,
            direction: direction(index),
            together: Some((lookup.columns, lookup.keys.len())),
            first_of_each: None,
        };
    }
    if own == [Access::Everything]
        && lookup.is_none()
        && !has_order(None)
        && let Some(index) = known
            .indexes(table)
            .find(|index| has_order(Some(index)) && known.is_all_of(index, select.filter.as_ref()))
    {
        let everything = || Access::Index {
            index: index.number,
            place: None,
            range: RowRange::default(),
        };
        let accesses = known.index_accesses(table, index);
        return Choice {
            accesses: accesses.unwrap_or_else(|| vec![everything()]),
            direction: direction(Some(index)),
            together: None,
            first_of_each: None,
        };
    }
    let index = own_index.filter(|_| own != [Access::Everything]);
    Choice {
        accesses: own,
        direction: direction(index),
        together: None,
        first_of_each: None,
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
    let mut is_given = false;
    for column in columns.iter().filter(|_| !is_everything) {
        used.push(*column);
        let name = table.columns[*column].shown();
        if let Some((given, count)) = &choice.together
            && given.contains(column)
        {
            if !is_given {
                let names = given.iter().map(|i| table.columns[*i].shown());
                let names = names.collect::<Vec<_>>().join(", ");
                conditions.push(format!("({names}) IN ({count} values)"));
            }
            is_given = true;
            continue;
        }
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
        // A place has the same values for the columns before, so one shows what is used.
        let mut row = vec![Value::Null; table.columns.len()];
        for passed in &used {
            if let Some([value]) = known.choices[*passed].as_deref() {
                row[*passed] = value.clone();
            }
        }
        let found = used.len() - 1;
        let rows = known.bounds_of(columns, found, &row);
        // With one value, it can be the same as what is known about the column anyway.
        let is_known = known.low[*column].is_some() || known.high[*column].is_some();
        let rows = rows.into_iter().filter(|(_, v)| v.len() > 1 || !is_known);
        let rows: Vec<_> = rows.collect();
        for (op, values) in &rows {
            let compared = &columns[found..][..values.len()];
            used.extend(
                compared
                    .iter()
                    .filter(|column| !used.contains(column))
                    .copied()
                    .collect::<Vec<_>>(),
            );
            let names = compared.iter().map(|i| table.columns[*i].shown());
            let names = names.collect::<Vec<_>>().join(", ");
            let values = values.iter().map(show_value).collect::<Vec<_>>().join(", ");
            conditions.push(match compared {
                [_] => format!("{names} {} {values}", op.sign()),
                _ => format!("({names}) {} ({values})", op.sign()),
            });
        }
        for (bound, op) in [(&known.low[*column], '>'), (&known.high[*column], '<')] {
            // It follows from the comparison of rows.
            let is_shown = |value: &Value| {
                rows.iter()
                    .any(|(by, values)| by.sign().starts_with(op) && values[0] == *value)
            };
            if let Some((value, includes)) = bound.as_ref().filter(|(value, _)| !is_shown(value)) {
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
            let mut accesses = known.accesses(table, index);
            if accesses.iter().any(Access::is_large)
                && let Some(lookup) = Lookup::of(filter)
                && let Some((found, _)) = known.look_up(table, &lookup, |_| false)
            {
                accesses = found;
            }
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
            if known.indexes(table).any(|i| leads_there(&i.columns)) {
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
    let together = rows_asked_for(filter);
    let of_indexes = known.indexes(table).map(|i| keys(&i.columns));
    let most = of_indexes.fold(keys(&table.key), usize::max);
    most.max(together).saturating_mul(table.columns.len())
}

/// The most keys that [`Lookup::of`] can find in this filter.
fn rows_asked_for(filter: Option<&Expr>) -> usize {
    match filter {
        Some(Expr::And(a, b)) => rows_asked_for(Some(a)).max(rows_asked_for(Some(b))),
        Some(Expr::In(e, list)) if matches!(**e, Expr::Row(_)) => list.len(),
        Some(Expr::InSet(e, set)) if matches!(**e, Expr::Row(_)) => set.values().len(),
        _ => 0,
    }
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
    /// The columns that must not be null.
    not_null: Vec<usize>,
    rows: Vec<RowBound>,
    /// The indexes with `WHERE` that don't have all rows that can match.
    lacking: Vec<TableNumber>,
    /// Whether places next to each other must not become one.
    stays_apart: bool,
}

/// A comparison such as `(a, b) > (1, 2)`.
#[derive(Clone)]
struct RowBound {
    columns: Vec<usize>,
    op: CompareOp,
    values: Vec<Value>,
}

impl KnownValues {
    fn new(table: &Table, filter: Option<&Expr>) -> Self {
        let count = table.columns.len();
        let mut known = Self {
            choices: vec![None; count],
            low: vec![None; count],
            high: vec![None; count],
            not_null: Vec::new(),
            rows: Vec::new(),
            lacking: Vec::new(),
            stays_apart: false,
        };
        let lacking = table.indexes.iter().filter(|i| !i.has_all(table, filter));
        known.lacking.extend(lacking.map(|index| index.number));
        let mut conditions: Vec<&Expr> = filter.into_iter().collect();
        while let Some(condition) = conditions.pop() {
            match condition {
                Expr::And(a, b) => conditions.extend([&**a, &**b]),
                Expr::Compare(op, a, b) if let (Expr::Row(a), Expr::Row(b)) = (&**a, &**b) => {
                    known.compare_rows(a, *op, b);
                    known.compare_rows(b, op.swapped(), a);
                }
                Expr::Compare(op, a, b) => {
                    known.compare(a, *op, b);
                    known.compare(b, op.swapped(), a);
                }
                Expr::Between(value, low, high) => {
                    known.compare(value, CompareOp::GreaterOrEqual, low);
                    known.compare(value, CompareOp::LessOrEqual, high);
                }
                Expr::Not(e) if let Expr::IsNull(e) = &**e => {
                    known.not_null.extend(column_of(e));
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

    /// The indexes that have all rows that can match.
    fn indexes<'t>(&self, table: &'t Table) -> impl Iterator<Item = &'t TableIndex> {
        let indexes = table.indexes.iter();
        indexes.filter(|index| !self.lacking.contains(&index.number))
    }

    /// Whether nearly all rows match the filter, as far as an index can tell: if it only leaves out the null values of its
    /// first column.
    fn is_all_of(&self, index: &TableIndex, filter: Option<&Expr>) -> bool {
        match filter {
            None => true,
            Some(Expr::Not(e)) if matches!(**e, Expr::IsNull(_)) => index
                .columns
                .first()
                .is_some_and(|i| self.not_null.contains(i)),
            Some(_) => false,
        }
    }

    fn choose(&mut self, column: usize, values: Vec<Value>) {
        let choices = &mut self.choices[column];
        if choices.as_ref().is_none_or(|c| values.len() < c.len()) {
            *choices = Some(values);
        }
    }

    /// Notes a comparison with `<`, `<=`, `>` or `>=`.
    fn compare_rows(&mut self, row: &[Expr], op: CompareOp, values: &[Expr]) {
        // Without the items at the end, equal rows can match too.
        let known = row.iter().zip(values).map_while(|(e, value)| {
            let value = value.constant()?.ok().filter(|value| !value.is_null());
            Some((column_of(e)?, value?))
        });
        let (columns, values): (Vec<_>, Vec<_>) = known.unzip();
        let is_whole = columns.len() == row.len();
        let or_equal = match op {
            CompareOp::Less => CompareOp::LessOrEqual,
            CompareOp::Greater => CompareOp::GreaterOrEqual,
            op => op,
        };
        let (Some(first), Some(value)) = (columns.first(), values.first()) else {
            return;
        };
        let first = Expr::Column(*first);
        self.compare(&first, or_equal, &Expr::Const(value.clone()));
        self.rows.push(RowBound {
            op: if is_whole { op } else { or_equal },
            columns,
            values,
        });
    }

    /// The comparisons of rows that say more about a key with these columns, whose first ones have the values in
    /// `row`. Each has the values that come next in the key.
    fn bounds_of<'a>(
        &'a self,
        columns: &[usize],
        found: usize,
        row: &[Value],
    ) -> Vec<(CompareOp, &'a [Value])> {
        let (known, rest) = columns.split_at(found);
        let bounds = self.rows.iter().filter_map(|bound| {
            // Those that are equal anyway leave the decision to the others.
            let passed = bound.columns.iter().zip(&bound.values);
            let passed = passed.take_while(|(i, value)| known.contains(i) && row[**i] == **value);
            let passed = passed.count();
            let compared = bound.columns[passed..].iter().zip(rest);
            let count = compared.take_while(|(a, b)| a == b).count();
            let values = &bound.values[passed..][..count];
            let is_whole = passed + count == bound.columns.len();
            let op = match bound.op {
                CompareOp::Less if !is_whole => CompareOp::LessOrEqual,
                CompareOp::Greater if !is_whole => CompareOp::GreaterOrEqual,
                op => op,
            };
            (count > 0).then_some((op, values))
        });
        bounds.collect()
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
        for index in self.indexes(table) {
            let mut reach = reach(&index.columns);
            // One with WHERE leaves out rows by itself.
            reach.1 |= index.only.is_some();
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
                accesses.push(access);
            }
        }
        Some((in_order(accesses, true), chosen.flatten()))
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

    /// A place for each list of values that [`FirstOfEach::columns`] can have, in which its first rows are the first ones that
    /// are read. `None` if there are no such places.
    fn first_of_each(&self, table: &Table, first: &FirstOfEach) -> Option<Choice> {
        // Within one of them, these columns always have the same values.
        let mut one = self.clone();
        for column in &first.columns {
            one.choices[*column].as_mut()?.truncate(1);
        }
        let ordered = Select {
            order: first.order.clone(),
            ..Select::nothing()
        };
        let direction = |index: Option<&TableIndex>| match first.order.is_empty() {
            true => Some(Direction::Ascending),
            false => one.direction(table, &ordered, index),
        };
        let index = one.choose_index(table, |index| direction(index).is_some());
        let direction = direction(index)?;
        let key = index.map_or(&table.key, |index| &index.columns);
        let (_, found) = self.combinations(table, key);
        if !first.columns.iter().all(|i| key[..found].contains(i)) {
            return None;
        }
        let apart = Self {
            stays_apart: true,
            ..self.clone()
        };
        let mut accesses = apart.accesses(table, index);
        let is_range = |a: &Access| matches!(a, Access::Rows { .. } | Access::Index { .. });
        if !accesses.iter().all(is_range) {
            return None;
        }
        // What is next to each other is also read one after the other.
        if direction == Direction::Descending {
            accesses.reverse();
        }
        Some(Choice {
            accesses,
            direction: None,
            together: None,
            first_of_each: Some((first.most, direction)),
        })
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
        let not_null = (rest.first()).is_some_and(|next| self.not_null.contains(next));
        let leaves_out = not_null || index.only.is_some();
        if known.is_empty() && (low, high) == none && !leaves_out {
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
        let accesses = rows.iter().map(|row| {
            let values = known.iter().map(|i| &row[*i]);
            let mut range = range_of(
                values.clone(),
                (low, high),
                &self.bounds_of(&index.columns, found, row),
                |value, out| put_value(Some(value), out),
            );
            if not_null {
                // Null is the last.
                let mut null = Vec::new();
                values.for_each(|value| put_value(Some(value), &mut null));
                put_value(None, &mut null);
                range.end = Some(range.end.map_or(null.clone(), |end| end.min(null)));
            }
            Access::Index {
                index: index.number,
                place: place(row),
                range: shortened(range),
            }
        });
        Some(in_order(accesses.collect(), !self.stays_apart))
    }

    fn row_accesses(&self, table: &Table) -> Option<Vec<Access>> {
        let (rows, found) = self.combinations(table, &table.key);
        let accesses: Vec<_> = if found == table.key.len() {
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
                    (low, high),
                    &self.bounds_of(&table.key, found, row),
                    Value::store_sorted,
                ),
            });
            ranges.collect()
        };
        Some(in_order(accesses, !self.stays_apart))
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

/// Each of these places once, without those that are empty. All are of the same kind. What is next to each other in the store
/// also is here, so that a shard finds it quickly. Ranges without anything between them become one, such as those of the numbers
/// 7 and 8, if it `joins` them.
fn in_order(mut accesses: Vec<Access>, joins: bool) -> Vec<Access> {
    let is_empty = |access: &Access| match access {
        Access::Rows { range, .. } | Access::Index { range, .. } => {
            range.end.as_ref().is_some_and(|e| *e <= range.start)
        }
        _ => false,
    };
    accesses.retain(|access| !is_empty(access));
    accesses.sort_unstable_by(|a, b| a.position().cmp(&b.position()));
    // This has to be done before, because a range that was joined to another isn't equal to its copy any more.
    accesses.dedup();
    // `dedup_by` gives the later one first.
    if joins {
        accesses.dedup_by(|next, last| last.goes_on_with(next));
    }
    accesses
}

/// The lowest and highest value of a column, and whether it can have that value itself.
type Ends<'a> = (&'a Option<(Value, bool)>, &'a Option<(Value, bool)>);

/// The keys that begin with these values, and go on with one from `low` to `high`, and also with values as in `rows`.
/// `put` adds the form that a value has in the keys.
fn range_of<'a>(
    values: impl Iterator<Item = &'a Value>,
    (low, high): Ends,
    rows: &[(CompareOp, &[Value])],
    put: impl Fn(&Value, &mut Vec<u8>),
) -> RowRange {
    let mut prefix = Vec::new();
    values.for_each(|value| put(value, &mut prefix));
    let with_all = |values: &[Value]| {
        let mut key = prefix.clone();
        values.iter().for_each(|value| put(value, &mut key));
        key
    };
    let with = |value: &Value| with_all(std::slice::from_ref(value));
    let mut start = match low {
        None => Some(prefix.clone()),
        Some((value, true)) => Some(with(value)),
        Some((value, false)) => after_all(with(value)),
    };
    let mut end = match high {
        None => after_all(prefix.clone()),
        Some((value, true)) => after_all(with(value)),
        Some((value, false)) => Some(with(value)),
    };
    for (op, values) in rows {
        let key = with_all(values);
        match op {
            CompareOp::Greater => start = start.zip(after_all(key)).map(|(a, b)| a.max(b)),
            CompareOp::GreaterOrEqual => start = start.map(|start| start.max(key)),
            CompareOp::Less | CompareOp::LessOrEqual => {
                let this = match op {
                    CompareOp::Less => Some(key),
                    _ => after_all(key),
                };
                // Without one, there is no limit.
                end = match (end, this) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
            }
            CompareOp::Equal | CompareOp::NotEqual => {}
        }
    }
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
