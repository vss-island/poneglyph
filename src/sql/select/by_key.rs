//! A SELECT of columns of the row with a complete primary key. That is what most small statements ask for, and nothing of
//! what other queries need has to be worked out for it.

use super::*;

/// The key of the row that a query is about, and its shard. `None` if it is another kind of query.
fn key_of(select: &Select, table: &Table, params: &[Value]) -> Option<RowKey> {
    let Select {
        with,
        tables: _,
        joined: _, // There is only one table.
        filter: Some(filter),
        grouping: None,
        having: None,
        output,
        columns: _,
        order: _, // There is only one row.
        distinct_on: _,
        limit: None,
        offset: None,
        subqueries,
    } = select
    else {
        return None;
    };
    // The one after the columns is the posting time.
    let is_column = |e: &Expr| matches!(e, Expr::Column(i) if *i < table.columns.len());
    if !with.is_empty() || !subqueries.is_empty() || !output.iter().all(is_column) {
        return None;
    }
    let mut row = vec![Value::Null; table.columns.len()];
    let mut missing = table.key.len();
    let mut rest = vec![filter];
    while let Some(condition) = rest.pop() {
        match condition {
            Expr::And(a, b) => rest.extend([&**a, b]),
            Expr::Compare(CompareOp::Equal, a, b) => {
                let (column, value) = match (&**a, &**b) {
                    (Expr::Column(column), value) | (value, Expr::Column(column)) => {
                        (*column, value)
                    }
                    _ => return None,
                };
                let value = match value {
                    Expr::Const(value) => value,
                    Expr::Param(number) => &params[*number],
                    _ => return None,
                };
                // Values of other types can be equal without being the same.
                let is_exact = Value::is_whole_in_keys(table.columns.get(column)?.ty);
                let is_new = table.key.contains(&column) && row[column].is_null();
                if !is_exact || !is_new || value.is_null() {
                    return None;
                }
                row[column] = value.clone();
                missing -= 1;
            }
            _ => return None,
        }
    }
    (missing == 0).then(|| table.row_key(&row))
}

/// Does the same as [`run`] for such a query, if the shard of the row can be looked at now. Otherwise it returns nothing,
/// and somebody else has to find out what is in the way.
pub(super) fn look(
    db: &Database,
    select: &Select,
    params: &[Value],
    own: &OwnRows,
) -> Option<Vec<Vec<Value>>> {
    let [Relation::Table(table)] = &select.tables[..] else {
        return None;
    };
    let key = key_of(select, table, params)?;
    if table.is_new || own.has_altered(table) || own.get(&key).is_some() {
        return None;
    }
    let shard = db.ledger.shard_count().shard_of(key.place);
    let scope = Scope::Row(key.clone());
    let read = |state: &State, confirmed: Option<Time>| {
        let is_known = !state.is_dropped(table.number)
            && state.version(table.number) <= table.version
            // The node may have to learn of an index.
            && !state.has_other_indexes(table.number, &table.indexes);
        let at = confirmed.unwrap_or_else(|| state.latest_time(Some(&key)));
        if !is_known || !state.has_rows_at(at) {
            return None;
        }
        state.row_at(&key, at).ok()
    };
    let found = db.ledger.look_at(shard, &scope, read).ok()??;
    let Some(found) = found else {
        return Some(Vec::new());
    };
    let mut reads = vec![false; table.columns.len()];
    let columns = select.output.iter().map(|e| match e {
        Expr::Column(column) => *column,
        _ => unreachable!("it was one before"),
    });
    columns.clone().for_each(|column| reads[column] = true);
    let mut row = vec![Value::Null; table.columns.len()];
    table.decode_columns(&found.value, &reads, &mut row)?;
    let mut output = Vec::with_capacity(select.output.len());
    for column in columns {
        output.push(match std::mem::take(&mut reads[column]) {
            true => std::mem::replace(&mut row[column], Value::Null),
            // It is there twice, which is rare.
            false => {
                let first = select
                    .output
                    .iter()
                    .position(|e| matches!(e, Expr::Column(i) if *i == column));
                Value::clone(&output[first?])
            }
        });
    }
    Some(vec![output])
}
