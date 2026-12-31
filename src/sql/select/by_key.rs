//! A SELECT of the row with a complete primary key, or of a few rows with a value in an index. That is what most small
//! statements ask for, and nothing of what other queries need has to be worked out for it. UPDATE and DELETE find their
//! rows in the same way.

use super::*;
use crate::looks::Look;

/// The most bytes of a result. A larger one is left to the general way, which has limits for that.
const MAX_BYTES: usize = 64 << 10;

/// The most entries of an index to read. If there are more, the general way begins again, so it must not be much.
const MAX_ENTRIES: usize = 100;

/// How long that can take, in case the rows aren't in memory.
const MAX_TIME: Duration = Duration::from_millis(1);

/// Whether it is about nothing but the row, and quickly computed.
fn is_simple(e: &Expr) -> bool {
    let is_other =
        |e: &Expr| matches!(e, Expr::Outer(_) | Expr::Subquery(_) | Expr::InSubquery(..));
    !e.looks_up() && !e.can_take_long() && !e.has(is_other)
}

/// What a query asks for, apart from which rows it reads.
struct Wanted {
    /// The columns that have to have a value, as a row in which the others are null.
    values: Vec<Value>,
    /// Whether the filter says more than that.
    has_more: bool,
    /// Whether the output is columns of the table, each only once.
    is_plain: bool,
    /// The most rows.
    limit: Option<usize>,
    /// Whether the rows have to be compared with each other.
    is_distinct: bool,
}

/// `None` if it is another kind of query.
fn wanted(select: &Select, table: &Table, params: &[Value]) -> Option<Wanted> {
    let Select {
        with,
        tables: _,
        joined: _, // There is only one table.
        filter: Some(filter),
        grouping: None,
        having: None,
        output,
        columns: _,
        order,
        distinct_on,
        limit,
        offset: None,
        subqueries,
        first_of_each: None,
    } = select
    else {
        return None;
    };
    let limit = match limit {
        None => None,
        Some(Expr::Const(Value::Int(n))) => Some(*n),
        Some(Expr::Param(number)) => match params[*number] {
            Value::Int(n) => Some(n),
            _ => return None,
        },
        Some(_) => return None,
    };
    if limit.is_some_and(|n| n <= 0) || !with.is_empty() || !subqueries.is_empty() {
        return None;
    }
    // A value that can't be computed has to be noticed, even if there is only one row to sort.
    let is_plain = |by: &SortKey| matches!(by, SortKey::Output(_) | SortKey::Expr(Expr::Column(_)));
    if !order.iter().all(|o| is_plain(&o.by)) {
        return None;
    }
    let mut values = vec![Value::Null; table.columns.len()];
    let mut has_more = false;
    let mut rest = vec![filter];
    while let Some(condition) = rest.pop() {
        if let Expr::And(a, b) = condition {
            rest.extend([&**a, b]);
            continue;
        }
        match known_value(condition, table, params) {
            Some((column, value)) if values[column].is_null() => values[column] = value.clone(),
            _ if is_simple(condition) => has_more = true,
            _ => return None,
        }
    }
    let mut is_there = vec![false; table.columns.len()];
    // The one after the columns is the posting time.
    let is_plain = output.iter().all(|e| match e {
        Expr::Column(i) => {
            (is_there.get_mut(*i)).is_some_and(|there| !std::mem::replace(there, true))
        }
        _ => false,
    });
    (is_plain || output.iter().all(is_simple)).then(|| Wanted {
        values,
        has_more,
        is_plain,
        limit: limit.map(|n| usize::try_from(n).unwrap_or(usize::MAX)),
        is_distinct: *distinct_on > 0,
    })
}

/// The column and its value, if a condition only says that they are equal.
fn known_value<'a>(
    condition: &'a Expr,
    table: &Table,
    params: &'a [Value],
) -> Option<(usize, &'a Value)> {
    let Expr::Compare(CompareOp::Equal, a, b) = condition else {
        return None;
    };
    let (column, value) = match (&**a, &**b) {
        (Expr::Column(column), value) | (value, Expr::Column(column)) => (*column, value),
        _ => return None,
    };
    // Many clients send a small number as a small type. It is the same value in a larger one.
    let mut value = value;
    while let Expr::Cast(e, from, to) = value
        && from.is_integer()
        && to.is_integer()
        && value.cannot_fail()
    {
        value = e;
    }
    let value = match value {
        Expr::Const(value) => value,
        Expr::Param(number) => &params[*number],
        _ => return None,
    };
    // Values of other types can be equal without being the same.
    let is_exact = Value::is_whole_in_keys(table.columns.get(column)?.ty);
    let is_useful =
        || table.key.contains(&column) || table.indexes.iter().any(|i| i.columns.contains(&column));
    (is_exact && !value.is_null() && is_useful()).then_some((column, value))
}

/// Does the same as [`run`] for such a query, if the shards of the rows can be looked at now. Otherwise it returns nothing,
/// and somebody else has to find out what is in the way. That includes mistakes, such as a division by zero.
pub(super) fn look(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Option<Vec<Vec<Value>>> {
    let [Relation::Table(table)] = &select.tables[..] else {
        return None;
    };
    if table.is_new {
        return None;
    }
    let wanted = wanted(select, table, params)?;
    if own.has_altered(table) {
        return None;
    }
    let is_known = |i: &usize| !wanted.values[*i].is_null();
    if table.key.iter().all(is_known) {
        return look_by_key(db, select, table, &wanted, (params, now), own);
    }
    // This looks at what is there now.
    if own.as_of.is_some() {
        return None;
    }
    let newest = with_newest_indexes(&db.catalog(), table, || false)?;
    // With another definition, its columns aren't those that the query was planned for. A transaction that has made a table
    // keeps the others as they were, so that isn't rare.
    if newest.version != table.version {
        return None;
    }
    look_by_index(db, select, &newest, &wanted, (params, now), own)
}

/// Finds the row with a complete key for a statement that lets its shard make a change of it at the commit, whatever is in the row
/// then. For that, a copy on this node is good enough, although it can be behind.
///
/// Returns nothing if it doesn't have the row either.
pub(super) fn guess(
    db: &Database,
    select: &Select,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Option<Vec<Vec<Value>>> {
    let [Relation::Table(table)] = &select.tables[..] else {
        return None;
    };
    if table.is_new || own.as_of.is_some() || own.has_altered(table) {
        return None;
    }
    let wanted = wanted(select, table, params)?;
    // With other conditions, a client could hear of a row that doesn't meet them any more.
    let is_known = |i: &usize| !wanted.values[*i].is_null();
    if wanted.has_more || !table.key.iter().all(is_known) {
        return None;
    }
    let is_of_key = |(i, value): (usize, &Value)| value.is_null() || table.key.contains(&i);
    if !wanted.values.iter().enumerate().all(is_of_key) {
        return None;
    }
    let key = table.row_key(&wanted.values);
    if own.get(&key).is_some() {
        return None;
    }
    let shard = db.ledger.shard_count().shard_of(key.place);
    let read = |state: &State| {
        let is_current = !state.is_dropped(table.number)
            && state.version(table.number) == table.version
            && !state.has_other_indexes(table.number, &table.indexes);
        is_current.then(|| state.row(&key).ok()).flatten()?
    };
    let found = db.ledger.look_behind(shard, &key, read)?;
    let mut output = Output::new(select, table, &wanted, &table.key, (params, now));
    let row = output.of_stored(&found.value, found.posted_at)??;
    Some(vec![row])
}

fn look_by_key(
    db: &Database,
    select: &Select,
    table: &Table,
    wanted: &Wanted,
    (params, now): (&[Value], &Value),
    own: &OwnRows,
) -> Option<Vec<Vec<Value>>> {
    let key = table.row_key(&wanted.values);
    if own.get(&key).is_some() {
        return None;
    }
    let shard = db.ledger.shard_count().shard_of(key.place);
    let scope = match own.as_of.as_deref() {
        Some(pin) if own.catalog(db).is_later(table, pin.time()) => return None,
        Some(pin) => Scope::RowAt(key.clone(), pin.time()),
        None => Scope::Row(key.clone()),
    };
    let read = |state: &State, confirmed: Option<Time>| {
        let at = confirmed.unwrap_or_else(|| state.latest_time(Some(&key)));
        if !is_current(state, table, at) {
            return None;
        }
        state.row_at(&key, at).ok()
    };
    let found = db.ledger.look_at(shard, &scope, read).ok()??;
    if let Some(looks) = &own.looks {
        looks.add(shard, [Look::Row(key.clone())]);
    }
    let Some(found) = found else {
        return Some(Vec::new());
    };
    let mut output = Output::new(select, table, wanted, &table.key, (params, now));
    let row = output.of_stored(&found.value, found.posted_at)?;
    Some(row.into_iter().collect())
}

/// Whether a shard knows a table and its indexes as this node does, and still has its rows of this time.
fn is_current(state: &State, table: &Table, at: Time) -> bool {
    !state.is_dropped(table.number)
        && state.version(table.number) <= table.version
        // The node may have to learn of an index.
        && !state.has_other_indexes(table.number, &table.indexes)
        && state.has_rows_at(at)
}

/// Makes the rows of the result.
struct Output<'a> {
    select: &'a Select,
    table: &'a Table,
    /// `None` if all rows that are read fit.
    filter: Option<Expr>,
    /// `None` if the output is only columns.
    computed: Option<Vec<Expr>>,
    /// Which columns are needed.
    reads: Vec<bool>,
    /// How many more bytes there may be.
    left: usize,
}

impl<'a> Output<'a> {
    /// The rows will have the values that are known of the columns in `found_by`.
    fn new(
        select: &'a Select,
        table: &'a Table,
        wanted: &Wanted,
        found_by: &[usize],
        (params, now): (&[Value], &Value),
    ) -> Self {
        let filled = |e: &Expr| {
            let mut e = e.clone();
            e.fill(params, now);
            e
        };
        let mut known = wanted.values.iter().enumerate();
        let has_more =
            wanted.has_more || known.any(|(i, value)| !value.is_null() && !found_by.contains(&i));
        let filter = has_more.then(|| select.filter.as_ref().map(filled));
        let filter = filter.flatten();
        let computed = (!wanted.is_plain).then(|| select.output.iter().map(filled).collect());
        let mut reads = vec![false; table.columns.len()];
        let exprs = select.output.iter().chain(&filter);
        for column in exprs.flat_map(Expr::columns) {
            // The one after them is the posting time.
            if let Some(read) = reads.get_mut(column) {
                *read = true;
            }
        }
        table.mark_needed(&mut reads);
        Self {
            select,
            table,
            filter,
            computed,
            reads,
            left: MAX_BYTES,
        }
    }

    /// The row of the result for one of the table, or `Some(None)` if it doesn't fit the filter.
    fn of_stored(&mut self, stored: &[u8], posted_at: Time) -> Option<Option<Vec<Value>>> {
        let mut row = vec![Value::Null; self.table.columns.len()];
        self.table.decode_columns(stored, &self.reads, &mut row)?;
        self.of_row(&mut row, posted_at)
    }

    /// Counts a row of columns, if there can be many. Computed ones are counted before, because they can be larger than what
    /// they are made of.
    fn count(&mut self, row: &[Value]) -> Option<()> {
        if self.computed.is_none() {
            let bytes = row.iter().map(length).sum();
            self.left = self.left.checked_sub(bytes)?;
        }
        Some(())
    }

    /// Takes what it needs out of the row.
    fn of_row(&mut self, row: &mut [Value], posted_at: Time) -> Option<Option<Vec<Value>>> {
        let value = |index: usize| match row.get(index) {
            Some(value) => value.clone(),
            None => Value::Int(posted_at.get() as i64),
        };
        if let Some(filter) = &self.filter
            && !filter.holds(&value).ok()?
        {
            return Some(None);
        }
        let Some(computed) = &self.computed else {
            let column = |e: &Expr| match e {
                Expr::Column(column) => std::mem::replace(&mut row[*column], Value::Null),
                _ => unreachable!("it was one before"),
            };
            return Some(Some(self.select.output.iter().map(column).collect()));
        };
        let mut output = Vec::with_capacity(computed.len());
        for e in computed {
            let value = e.eval(&value).ok()?;
            self.left = self.left.checked_sub(length(&value))?;
            output.push(value);
        }
        Some(Some(output))
    }
}

/// The entries of an index that begin with the known values.
struct Place<'a> {
    index: &'a TableIndex,
    /// How many of its columns are known.
    known: usize,
    /// `None` if the rows can come in any order.
    direction: Option<Direction>,
}

impl<'a> Place<'a> {
    fn choose(select: &Select, table: &'a Table, wanted: &Wanted) -> Option<Self> {
        let is_known = |i: &&usize| !wanted.values[**i].is_null();
        let known = |index: &TableIndex| index.columns.iter().take_while(is_known).count();
        let mut indexes = table.indexes.iter();
        let filter = select.filter.as_ref();
        let known = indexes
            .by_ref()
            .filter(|index| index.has_all(table, filter))
            .map(|index| (index, known(index)));
        // If more is known, there is less to read.
        let mut best: Option<Self> = None;
        for (index, known) in known.filter(|(_, known)| *known > 0) {
            if best.as_ref().is_some_and(|best| best.known >= known) {
                continue;
            }
            let direction = match &select.order[..] {
                [] => None,
                _ => match direction(select, table, wanted, (index, known)) {
                    None => continue,
                    direction => direction,
                },
            };
            best = Some(Self {
                index,
                known,
                direction,
            });
        }
        // The rest of the filter may say where to go on in the index, which the general way can use.
        best.filter(|best| best.known == best.index.columns.len() || !wanted.has_more)
    }

    /// The entries, and the shard if there is only one that can have them.
    fn find(
        &self,
        table: &Table,
        wanted: &Wanted,
    ) -> Option<(Vec<u8>, RowRange, Option<RowPlace>)> {
        let mut prefix = Vec::new();
        for column in &self.index.columns[..self.known] {
            put_value(Some(&wanted.values[*column]), &mut prefix);
        }
        let range = shortened(RowRange {
            start: prefix.clone(),
            end: after_all(prefix.clone()),
        });
        let placed_by = table.placed_by.as_ref();
        let is_placed =
            placed_by.is_some_and(|all| all.iter().all(|i| !wanted.values[*i].is_null()));
        let values = placed_by.into_iter().flatten().map(|i| &wanted.values[*i]);
        let place = is_placed.then(|| place_of(values));
        Some((prefix, range, place))
    }
}

/// In which direction to read an index of which this many columns are known, so that the rows come in the order of the
/// result.
fn direction(
    select: &Select,
    table: &Table,
    wanted: &Wanted,
    (index, known): (&TableIndex, usize),
) -> Option<Direction> {
    let of_key = table.placed_by.is_some().then_some(&table.key);
    let rest = index.columns[known..].iter();
    let mut rest = rest.chain(of_key.into_iter().flatten());
    let mut passed = Vec::new();
    let mut direction = None;
    for order in &select.order {
        let by = match &order.by {
            SortKey::Expr(e) => e,
            SortKey::Output(index) => &select.output[*index],
        };
        let Expr::Column(column) = by else {
            return None;
        };
        let known = wanted.values.get(*column)?;
        if !known.is_null() || passed.contains(column) {
            continue;
        }
        let is_new = |i: &&usize| wanted.values[**i].is_null() && !passed.contains(*i);
        let Some(next) = rest.find(is_new) else {
            // No two rows have the same key, so nothing after it matters.
            of_key?;
            break;
        };
        let this = match order.descending {
            true => Direction::Descending,
            false => Direction::Ascending,
        };
        // Null is the last in an index, and the primary key has none.
        let has_nulls_there =
            table.columns[*column].never_null() || order.nulls_first == order.descending;
        if next != column || *direction.get_or_insert(this) != this || !has_nulls_there {
            return None;
        }
        passed.push(*column);
    }
    Some(direction.unwrap_or(Direction::Ascending))
}

/// All shards can have rows with a value in an index. They are looked at in the same moment.
fn look_by_index(
    db: &Database,
    select: &Select,
    table: &Table,
    wanted: &Wanted,
    (params, now): (&[Value], &Value),
    own: &OwnRows,
) -> Option<Vec<Vec<Value>>> {
    if own.len() > 0 || wanted.is_distinct {
        return None;
    }
    let place = Place::choose(select, table, wanted)?;
    let (prefix, range, only) = place.find(table, wanted)?;
    let count = db.ledger.shard_count();
    let shards: Vec<_> = match only {
        Some(place) => vec![(count.shard_of(place), Scope::All)],
        None => count.shards().map(|shard| (shard, Scope::All)).collect(),
    };
    let number = place.index.number;
    let found_by = &place.index.columns[..place.known];
    let mut output = Output::new(select, table, wanted, found_by, (params, now));
    let mut covering = Covering::new(table, select, number);
    let limit = wanted.limit.unwrap_or(usize::MAX);
    let order = place.direction.unwrap_or(Direction::Ascending);
    let pace = Pace::strict_time(MAX_TIME);
    let read = |states: &[(&State, Option<Time>)]| {
        let mut left = MAX_ENTRIES;
        // Each with the end of its entry, if they have to be sorted.
        let mut rows: Vec<(Vec<u8>, Vec<Value>)> = Vec::new();
        for (state, confirmed) in states {
            let at = confirmed.unwrap_or_else(|| state.latest_time(None));
            // Old rows are found in another way.
            let is_now = state.is_same_since(at) && state.usable(number, at) == Usable::Yes;
            if !is_now || !is_current(state, table, at) {
                return None;
            }
            let mut of_shard = 0;
            let mut entries = state.entries_now(number, &range, order).ok()?;
            while let Some(found) = entries.next().ok()? {
                if left == 0 || pace.is_over() || found.is_cut {
                    return None;
                }
                left -= 1;
                let row = match &mut covering {
                    Some(covering) => {
                        covering.read(found.entry)?;
                        output.of_row(&mut covering.row, Time::ZERO)?
                    }
                    None => {
                        let row = state.row_with_key(table.number, found.row_key, at).ok()??;
                        output.of_stored(&row.value, row.posted_at)?
                    }
                };
                let Some(row) = row else {
                    continue;
                };
                output.count(&row)?;
                let end = match place.direction {
                    Some(_) if states.len() > 1 => found.entry.get(prefix.len()..)?.to_vec(),
                    _ => Vec::new(),
                };
                rows.push((end, row));
                of_shard += 1;
                let is_enough = match place.direction {
                    Some(_) => of_shard >= limit,
                    None => rows.len() >= limit,
                };
                if is_enough {
                    break;
                }
            }
            if place.direction.is_none() && rows.len() >= limit {
                break;
            }
        }
        Some(rows)
    };
    let mut rows = db.ledger.look_at_all(&shards, read).ok()??;
    if place.direction.is_some() && shards.len() > 1 {
        rows.sort_unstable_by(|(a, _), (b, _)| match order {
            Direction::Ascending => a.cmp(b),
            Direction::Descending => b.cmp(a),
        });
        rows.truncate(limit);
    }
    Some(rows.into_iter().map(|(_, row)| row).collect())
}

#[cfg(test)]
mod tests {
    use super::super::super::testing::{select, shop};
    use super::*;

    /// psycopg sends 5 as a smallint, for example.
    #[test]
    fn a_key_of_a_smaller_type_is_known() {
        let params = [Value::Int(5)];
        for (key, is_known) in [
            ("$1", true),
            ("$1::smallint", true),
            ("$1::smallint::int", true),
            ("5::smallint", true),
            // It can fail, or be another value.
            ("$1::bigint::smallint", false),
            ("$1::numeric", false),
            ("$1::smallint + 1", false),
        ] {
            let sql = format!("SELECT day FROM sales WHERE shop = {key}");
            let select = select(&sql, &shop());
            let Relation::Table(table) = &select.tables[0] else {
                panic!("{select:?}");
            };
            let wanted = wanted(&select, table, &params);
            let values = wanted.filter(|w| !w.has_more).map(|w| w.values);
            let found = values.is_some_and(|values| values.contains(&params[0]));
            assert_eq!(found, is_known, "{sql}");
        }
    }
}
