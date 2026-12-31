//! Runs `UNION`, `INTERSECT` and `EXCEPT`.

use super::*;
use crate::sql::plan::{Operation, OperationKind};

type Values = Vec<Value>;

/// Runs the queries of an operation one after another, and adds their rows to `part`.
pub(super) fn run(
    db: &Database,
    operation: &Operation,
    mut part: Part<&Select>,
    own: &OwnRows,
    reading: Reading,
) -> Result<PartResult, SqlError> {
    let reading = reading.at_one_time(db)?;
    let inputs = operation.inputs.iter();
    let mut inputs = inputs.map(|input| input_for(operation, input, part.select.filter.as_ref()));
    let read = |input: Select, most: Option<usize>| {
        let output = run_filled(db, input, most, Some(&db.join_memory), own, reading)?;
        Ok::<_, SqlError>((output.rows, output.memory))
    };
    if operation.kind == OperationKind::Union {
        let inputs: Vec<_> = inputs.collect();
        for mut input in inputs {
            let most = most_of(&part, &mut input);
            if has_loose_rows(&part, &input) {
                let Some(_) = Bounds::of(db, &mut input)? else {
                    continue;
                };
                let meter = Some(&db.join_memory);
                for rows in fetch(db, &Arc::new(input), most, None, meter, own, reading)? {
                    if part.add_part(rows)?.is_full() {
                        return Ok(part.finish());
                    }
                }
                continue;
            }
            let (rows, _memory) = read(input, most)?;
            for row in rows {
                if part.add(&&row[..])?.is_full() {
                    return Ok(part.finish());
                }
            }
        }
        return Ok(part.finish());
    }

    let first = inputs.next().expect("there are at least two");
    let (mut rows, _memory) = read(first, None)?;
    for input in inputs {
        if rows.is_empty() {
            break;
        }
        let (others, _of_others) = read(input, None)?;
        // How often each row is there. The table can be half empty.
        let entry = 2 * size_of::<(Values, usize)>();
        let _of_table = db.join_memory.reserve(others.len() * entry)?;
        let mut counts = HashMap::<Values, usize>::new();
        for row in others {
            *counts.entry(row).or_default() += 1;
        }
        let keeps_found = operation.kind == OperationKind::Intersect;
        rows.retain(|row| {
            let is_found = match counts.get_mut(row) {
                None | Some(0) => false,
                Some(count) => {
                    if operation.is_all {
                        *count -= 1;
                    }
                    true
                }
            };
            is_found == keeps_found
        });
    }
    for row in rows {
        if part.add(&&row[..])?.is_full() {
            break;
        }
    }
    Ok(part.finish())
}

/// Whether the rows of this query of a `UNION` can be added as each shard returns them, without putting those of all
/// shards together before.
fn has_loose_rows(part: &Part<&Select>, input: &Select) -> bool {
    matches!(input.tables[..], [Relation::Table(_)])
        && input.with.is_empty()
        && input.subqueries.is_empty()
        // Only the rows of all shards together show which errors are in one that is needed.
                && input.order.is_empty()
        && input.limit.is_none()
        && input.offset.is_none()
        && input.distinct_on == 0
        && (input.grouping.is_none() || input.is_only_distinct() && part.select.is_only_distinct())
}

/// What to run for one of the queries, if only the rows that meet `filter` are needed.
pub(super) fn input_for(operation: &Operation, input: &Select, filter: Option<&Expr>) -> Select {
    let mut input = input.clone();
    match operation.kind {
        OperationKind::Union => input.add_conditions(filter),
        // The other query can leave out the row.
        _ => input.add_conditions_if(filter, false),
    }
    // So the shards already leave out equal rows, which would only cost time if there can't be any.
    if !operation.is_all && input.can_have_equal_rows() {
        input.order.clear();
        input.make_distinct();
    }
    input
}

/// How many rows of this query of a `UNION` are enough, if that is known. Then it also gets the order that decides
/// which ones.
pub(super) fn most_of(part: &Part<&Select>, input: &mut Select) -> Option<usize> {
    let (select, needed) = (part.select, part.needed?);
    if select.filter.is_some() || select.grouping.is_some() {
        return None;
    }
    if select.order.is_empty() {
        return Some(needed - part.len().min(needed));
    }
    if input.limit.is_some() || input.offset.is_some() || input.distinct_on > 0 {
        return None; // It has an order already, which decides what its rows are.
    }
    let order = select.order.iter().map(|o| {
        let by = match &o.by {
            SortKey::Output(index) => &select.output[*index],
            SortKey::Expr(e) => e,
        };
        let Expr::Column(index) = by else {
            return None;
        };
        Some(Order {
            by: SortKey::Output(*index),
            ..o.clone()
        })
    });
    input.order = order.collect::<Option<_>>()?;
    Some(needed)
}

impl Select {
    /// Whether the shards could leave out equal rows of this. Without a table there is only one row.
    pub(super) fn can_have_equal_rows(&self) -> bool {
        !self.tables.is_empty()
            && self.grouping.is_none()
            && self.subqueries.is_empty()
            && self.limit.is_none()
            && self.offset.is_none()
            && self.distinct_on == 0
            && !self.has_key()
    }

    /// Whether this shows the whole primary key of its only table, so that all of its rows differ.
    fn has_key(&self) -> bool {
        let [Relation::Table(table)] = &self.tables[..] else {
            return false;
        };
        let shows = |column| {
            let mut output = self.output.iter();
            output.any(|e| matches!(e, Expr::Column(index) if index == column))
        };
        table.key.iter().all(shows)
    }
}
