//! A SELECT of the row with a complete primary key. That is what most small statements ask for, and nothing of what other
//! queries need has to be worked out for it. UPDATE and DELETE find their row in the same way.

use super::*;

/// The most bytes of a result. A larger one is left to the general way, which has limits for that.
const MAX_BYTES: usize = 64 << 10;

/// Whether it is about nothing but the row, and quickly computed.
fn is_simple(e: &Expr) -> bool {
    let is_other =
        |e: &Expr| matches!(e, Expr::Outer(_) | Expr::Subquery(_) | Expr::InSubquery(..));
    !e.looks_up() && !e.can_take_long() && !e.has(is_other)
}

/// The row that a query is about.
struct Wanted {
    key: RowKey,
    /// Whether the filter says more than that.
    has_more: bool,
    /// Whether the output is columns of the table, each only once.
    is_plain: bool,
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
        distinct_on: _,
        limit,
        offset: None,
        subqueries,
    } = select
    else {
        return None;
    };
    let allows_a_row = match limit {
        None => true,
        Some(Expr::Const(Value::Int(n))) => *n > 0,
        Some(Expr::Param(number)) => matches!(params[*number], Value::Int(n) if n > 0),
        Some(_) => false,
    };
    if !allows_a_row || !with.is_empty() || !subqueries.is_empty() {
        return None;
    }
    // There is only one row to sort, but a value that can't be computed has to be noticed.
    let is_plain = |by: &SortKey| matches!(by, SortKey::Output(_) | SortKey::Expr(Expr::Column(_)));
    if !order.iter().all(|o| is_plain(&o.by)) {
        return None;
    }
    let mut row = vec![Value::Null; table.columns.len()];
    let mut missing = table.key.len();
    let mut has_more = false;
    let mut rest = vec![filter];
    while let Some(condition) = rest.pop() {
        if let Expr::And(a, b) = condition {
            rest.extend([&**a, b]);
            continue;
        }
        match key_part(condition, table, params) {
            Some((column, value)) if row[column].is_null() => {
                row[column] = value.clone();
                missing -= 1;
            }
            _ if is_simple(condition) => has_more = true,
            _ => return None,
        }
    }
    if missing > 0 {
        return None;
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
        key: table.row_key(&row),
        has_more,
        is_plain,
    })
}

/// The column of the key and its value, if a condition only says that they are equal.
fn key_part<'a>(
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
    let value = match value {
        Expr::Const(value) => value,
        Expr::Param(number) => &params[*number],
        _ => return None,
    };
    // Values of other types can be equal without being the same.
    let is_exact = Value::is_whole_in_keys(table.columns.get(column)?.ty);
    (is_exact && table.key.contains(&column) && !value.is_null()).then_some((column, value))
}

/// Does the same as [`run`] for such a query, if the shard of the row can be looked at now. Otherwise it returns nothing,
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
    let wanted = wanted(select, table, params)?;
    let key = wanted.key;
    // This looks at what is there now.
    if own.as_of.is_some() {
        return None;
    }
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
    let filled = |e: &Expr| {
        let mut e = e.clone();
        e.fill(params, now);
        e
    };
    let filter = wanted.has_more.then(|| select.filter.as_ref().map(filled));
    let filter = filter.flatten();
    let computed: Vec<_> = match wanted.is_plain {
        true => Vec::new(),
        false => select.output.iter().map(filled).collect(),
    };

    let mut reads = vec![false; table.columns.len()];
    let exprs = select.output.iter().chain(&filter);
    for column in exprs.flat_map(Expr::columns) {
        // The one after them is the posting time.
        if let Some(read) = reads.get_mut(column) {
            *read = true;
        }
    }
    let mut row = vec![Value::Null; table.columns.len()];
    table.decode_columns(&found.value, &reads, &mut row)?;
    let value = |index: usize| match row.get(index) {
        Some(value) => value.clone(),
        None => Value::Int(found.posted_at.get() as i64),
    };
    if let Some(filter) = filter
        && !filter.holds(&value).ok()?
    {
        return Some(Vec::new());
    }
    if wanted.is_plain {
        let column = |e: &Expr| match e {
            Expr::Column(column) => std::mem::replace(&mut row[*column], Value::Null),
            _ => unreachable!("it was one before"),
        };
        return Some(vec![select.output.iter().map(column).collect()]);
    }
    let mut left = MAX_BYTES;
    let mut output = Vec::with_capacity(computed.len());
    for e in computed {
        let value = e.eval(&value).ok()?;
        left = left.checked_sub(length(&value))?;
        output.push(value);
    }
    Some(vec![output])
}
