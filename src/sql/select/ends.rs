//! `min` and `max` of columns whose first or last value an index or the primary key finds at once.

use super::*;

/// The queries that find the values of all aggregates, if the result needs nothing else and none of them has to look at all
/// rows. Each returns at most one row. The parameters and subqueries must be filled in.
pub(super) fn of(select: &Select) -> Option<Vec<Select>> {
    let grouping = select.grouping.as_ref()?;
    let [Relation::Table(table)] = &select.tables[..] else {
        return None;
    };
    // Two queries would get other rows.
    let is_random = |filter: &Expr| filter.has(Expr::is_random);
    if !grouping.keys.is_empty()
        || grouping.aggregates.is_empty()
        || !select.subqueries.is_empty()
        || select.filter.as_ref().is_some_and(is_random)
    {
        return None;
    }
    let end = |aggregate: &Aggregate| {
        let descending = match aggregate.kind {
            AggregateKind::Min => false,
            AggregateKind::Max => true,
            _ => return None,
        };
        let Some(column @ Expr::Column(index)) = &aggregate.arg else {
            return None;
        };
        // The time of a row, for example, isn't one of them.
        let never_null = table.columns.get(*index)?.never_null();
        if aggregate.listing.is_some() {
            return None;
        }
        let mut query = Select {
            filter: select.filter.clone(),
            order: vec![Order {
                by: SortKey::Output(0),
                descending,
                nulls_first: descending,
            }],
            limit: Some(Expr::Const(Value::Int(1))),
            ..Select::simple(table, vec![column.clone()])
        };
        if !never_null {
            query.add_condition(Expr::Not(Expr::IsNull(column.clone().into()).into()));
        }
        finds_at_once(table, &query).then_some(query)
    };
    grouping.aggregates.iter().map(end).collect()
}

/// Whether the query can read the rows in the order that it needs, without looking at many others first.
fn finds_at_once(table: &Table, query: &Select) -> bool {
    let choice = choose_places(table, query, Some(1), None);
    if choice.direction.is_none() {
        return false;
    }
    let Some(filter) = &query.filter else {
        return true;
    };
    choice.accesses.iter().all(|access| match access {
        // For each entry it has to find the row, so going through many of them takes longer than reading the whole table.
        Access::Index { index, .. } => {
            let index = table.indexes.iter().find(|i| i.number == *index);
            // An entry also has the primary key.
            let known = |index: &TableIndex| {
                let mut columns = filter.columns().into_iter();
                columns.all(|i| index.columns.contains(&i) || table.key.contains(&i))
            };
            index.is_some_and(known)
        }
        _ => true,
    })
}

/// Runs a query for which [`of`] has found these. The result is the only group.
pub(super) fn run(
    db: &Database,
    select: &mut Select,
    ends: Vec<Select>,
    memory: Option<&Meter>,
    own: &OwnRows,
    mut reading: Reading,
) -> Result<PartResult, SqlError> {
    if ends.len() > 1 {
        reading = reading.at_one_time(db)?;
    }
    let found = ends.into_iter().map(|end| {
        let output = run_filled(db, end, None, None, own, reading)?;
        Ok(output.rows)
    });
    let found = found.collect::<Result<_, SqlError>>()?;
    group_of(select, found, memory)
}

/// The only group of the query, from what each of the others has found. Then `select` is about the groups.
pub(super) fn group_of(
    select: &mut Select,
    found: Vec<Vec<Vec<Value>>>,
    memory: Option<&Meter>,
) -> Result<PartResult, SqlError> {
    let values = found.into_iter().map(|rows| {
        let value = rows.into_iter().flatten().next();
        value.unwrap_or(Value::Null)
    });
    let values: Vec<_> = values.collect();
    select.tables.clear();
    select.grouping = None;
    select.filter = select.having.take();
    let reserved = memory.map(|m| m.reserve(0)).transpose()?;
    let mut part = Part::new(&*select, None, reserved);
    part.add(&|i: usize| values[i].clone())?;
    Ok(part.finish())
}
