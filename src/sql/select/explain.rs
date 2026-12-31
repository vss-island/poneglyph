//! `EXPLAIN`: says how a query would run. It makes the same choices, without reading any rows.

use super::access::describe;
use super::*;
use crate::sql::plan::{Insert, OnConflict, Operation, OperationKind, Plan, SubqueryKind};

/// A part of a plan, and those that it gets its rows from.
#[derive(Default)]
pub(crate) struct Explained {
    pub title: String,
    /// More about it.
    pub details: Vec<String>,
    pub inputs: Vec<Explained>,
    /// The title is the name of the one input, and doesn't do anything itself.
    is_name: bool,
}

/// What a value in a condition looks like. Longer ones are cut.
const MAX_VALUE: usize = 40;

impl Explained {
    pub fn new(title: impl Into<String>, inputs: Vec<Self>) -> Self {
        Self {
            title: title.into(),
            inputs,
            ..Self::default()
        }
    }

    fn named(name: impl Into<String>, plan: Self) -> Self {
        Self {
            is_name: true,
            ..Self::new(name, vec![plan])
        }
    }

    /// In the layout of Postgres.
    pub fn lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        self.write(0, true, &mut lines);
        // Such a character marks the names that nobody wrote. A client could stop reading there.
        lines.iter().map(|line| line.replace('\0', "")).collect()
    }

    fn write(&self, indent: usize, is_first: bool, lines: &mut Vec<String>) {
        let space = " ".repeat(indent);
        let (title, inner) = match is_first || self.is_name {
            true => (format!("{space}{}", self.title), indent + 2),
            false => (format!("{space}->  {}", self.title), indent + 6),
        };
        lines.push(title);
        let space = " ".repeat(inner);
        lines.extend(self.details.iter().map(|line| format!("{space}{line}")));
        for input in &self.inputs {
            input.write(inner, false, lines);
        }
    }
}

/// Explains a statement that reads or changes rows. `None` if it is another one.
pub(crate) fn explain(
    db: &Database,
    plan: &Plan,
    params: &[Value],
    now: &Value,
    own: &OwnRows,
) -> Result<Option<Explained>, SqlError> {
    let explain_select = |select: &Select| {
        let mut select = select.clone();
        if !matches!(plan, Plan::Select(_)) {
            // A change has a limit of its own, which nobody wrote.
            select.limit = None;
        }
        select.fill(params, now, &|function| know(db, Some(own), function));
        of_select(db, select, None)
    };
    Ok(Some(match plan {
        Plan::Select(select) => explain_select(select)?,
        Plan::SelectForUpdate(select) => {
            Explained::new("LockRows", vec![explain_select(&select.rows)?])
        }
        Plan::Insert(insert) => of_insert(insert, explain_select(&insert.query)?),
        Plan::Change(change) => {
            let verb = if change.set.is_some() {
                "Update"
            } else {
                "Delete"
            };
            let title = format!("{verb} on {}", change.table.name);
            Explained::new(title, vec![explain_select(&change.rows)?])
        }
        Plan::WithChanges(all) => {
            let mut whole = explain(db, &all.last, params, now, own)?.unwrap_or_default();
            if all.is_merge {
                whole = Explained::new("Merge", vec![whole]);
            }
            for (index, (named, part)) in all.parts.iter().enumerate() {
                if let Some(part) = explain(db, part, params, now, own)? {
                    let name = format!("CTE {}", named.name);
                    whole.inputs.insert(index, Explained::named(name, part));
                }
            }
            whole
        }
        _ => return Ok(None),
    }))
}

fn of_insert(insert: &Insert, query: Explained) -> Explained {
    let rows = match &insert.values {
        Some(rows) => {
            let title = match rows.len() {
                1 => "Result".into(),
                count => format!("Values Scan ({count} rows)"),
            };
            // The query then only has the subqueries of the values.
            Explained::new(title, query.inputs)
        }
        None => query,
    };
    let mut found = Explained::new(format!("Insert on {}", insert.table.name), vec![rows]);
    match insert.on_conflict {
        OnConflict::Fail => {}
        OnConflict::Skip(_) => found.details.push("Conflict Resolution: NOTHING".into()),
        OnConflict::Update { .. } => found.details.push("Conflict Resolution: UPDATE".into()),
    }
    found
}

/// Explains a query whose parameters are filled in. `most` is how many of its rows are needed.
fn of_select(
    db: &Database,
    mut select: Select,
    most: Option<usize>,
) -> Result<Explained, SqlError> {
    let mut before = Vec::new();
    for with in std::mem::take(&mut select.with) {
        let mut plan = of_select(db, with.select, None)?;
        if let Some(step) = with.step {
            let step = of_select(db, step.select, None)?;
            plan = Explained::new("Recursive Union", vec![plan, step]);
        }
        before.push(Explained::named(format!("CTE {}", with.result.name), plan));
    }
    if db.ledger.places().are_all_here()
        && let Some(joined) = partners::joined(&select)
    {
        select = joined;
    }
    for (index, query) in std::mem::take(&mut select.subqueries)
        .into_iter()
        .enumerate()
    {
        let (is_dependent, kind) = (query.is_dependent(), query.kind);
        // One row is enough to know whether there is any.
        let most = (kind == SubqueryKind::Exists).then_some(1);
        let mut plan = of_select(db, query.select, most)?;
        if is_dependent {
            plan.details.push("Runs for each outer row".into());
        }
        // The names of Postgres.
        let name = if is_dependent { "SubPlan" } else { "InitPlan" };
        before.push(Explained::named(format!("{name} {}", index + 1), plan));
    }
    // What is only known while it runs counts as a limit, but not which one it is.
    let is_open = |bound: &Option<Expr>| bound.as_ref().is_some_and(|e| e.constant().is_none());
    let (has_open_limit, has_open_offset) = (is_open(&select.limit), is_open(&select.offset));
    if has_open_limit {
        select.limit = Some(Expr::Const(Value::Int(i64::MAX)));
    }
    if has_open_offset {
        select.offset = None;
    }
    let Some(mut bounds) = Bounds::of(db, &mut select)? else {
        return Ok(Explained {
            details: vec!["One-Time Filter: false".into()],
            ..Explained::new("Result", before)
        });
    };
    bounds.need_at_most(most);
    let needed = bounds.needed();
    let mut is_sorted = select.order.is_empty();
    let mut plan = match select.joined.clone() {
        Some(joined) if select.tables.len() > 1 => join::explain(db, &select, joined)?,
        _ => match select.tables.first() {
            Some(_) => {
                let given = given_columns(select.filter.as_ref());
                let given = Some(&given[..]).filter(|given| !given.is_empty());
                let (plan, has_order) = of_relation(db, &select, needed, given)?;
                is_sorted |= has_order;
                plan
            }
            None => Explained::new("Result", Vec::new()),
        },
    };
    let names = Names::of(&select.tables);
    if let Some(grouping) = &select.grouping {
        let title = if grouping.keys.is_empty() {
            "Aggregate"
        } else {
            "HashAggregate"
        };
        let inputs = match ends::of(&select) {
            Some(ends) => {
                let ends = ends.into_iter().map(|end| of_select(db, end, None));
                ends.collect::<Result<_, _>>()?
            }
            None => vec![plan],
        };
        plan = Explained::new(title, inputs);
        let keys = |keys: &mut dyn Iterator<Item = &Expr>| {
            let keys: Vec<_> = keys.map(|key| names.show(key)).collect();
            keys.join(", ")
        };
        if grouping.sets.is_empty() && !grouping.keys.is_empty() {
            let keys = keys(&mut grouping.keys.iter());
            plan.details.push(format!("Group Key: {keys}"));
        }
        for set in &grouping.sets {
            let keys = match set.is_empty() {
                true => "()".into(),
                false => keys(&mut set.iter().map(|key| &grouping.keys[*key])),
            };
            plan.details.push(format!("Group Key: {keys}"));
        }
        if select.having.is_some() {
            plan.details.push("Filter: HAVING".into());
        }
    }
    if !is_sorted {
        plan = Explained::new("Sort", vec![plan]);
        let keys = select.order.iter().map(|order| {
            let key = match &order.by {
                SortKey::Output(index) => select.columns.get(*index).map(|c| c.name.clone()),
                SortKey::Expr(_) if select.grouping.is_some() => None,
                SortKey::Expr(e) => Some(names.show(e)),
            };
            let key = key.unwrap_or_else(|| UNKNOWN.into());
            match order.descending {
                true => format!("{key} DESC"),
                false => key,
            }
        });
        let keys = keys.collect::<Vec<_>>().join(", ");
        plan.details.push(format!("Sort Key: {keys}"));
    }
    if select.distinct_on > 0 {
        plan = Explained::new("Unique", vec![plan]);
    }
    if bounds.limit.is_some() || bounds.offset > 0 || has_open_offset {
        plan = Explained::new("Limit", vec![plan]);
        if let Some(limit) = bounds.limit {
            plan.details.push(match has_open_limit {
                true => format!("Rows: {UNKNOWN}"),
                false => format!("Rows: {limit}"),
            });
        }
        if has_open_offset {
            plan.details.push(format!("Offset: {UNKNOWN}"));
        } else if bounds.offset > 0 {
            plan.details.push(format!("Offset: {}", bounds.offset));
        }
    }
    before.append(&mut plan.inputs);
    plan.inputs = before;
    Ok(plan)
}

/// The columns that must have a value of the row around the query.
fn given_columns(filter: Option<&Expr>) -> Vec<usize> {
    let mut conditions: Vec<_> = filter.into_iter().collect();
    let mut columns = Vec::new();
    while let Some(condition) = conditions.pop() {
        match condition {
            Expr::And(a, b) => conditions.extend([&**a, &**b]),
            Expr::Compare(CompareOp::Equal, a, b) => match (&**a, &**b) {
                (Expr::Column(column), Expr::Outer(_)) | (Expr::Outer(_), Expr::Column(column)) => {
                    columns.push(*column);
                }
                _ => {}
            },
            _ => {}
        }
    }
    columns
}

/// Explains how a query gets the rows of the only relation that it reads, and says whether they come in its order.
pub(in crate::sql) fn of_relation(
    db: &Database,
    select: &Select,
    needed: Option<usize>,
    looked_up: Option<&[usize]>,
) -> Result<(Explained, bool), SqlError> {
    let relation = &select.tables[0];
    let name = relation.name();
    let filter = select.filter.as_ref();
    let mut has_order = false;
    let mut used = Vec::new();
    let mut plan = match relation {
        Relation::Table(table) => {
            let newest = db.catalog();
            let table = newest.newest(table).filter(|_| !table.is_new);
            let table = table.unwrap_or(match relation {
                Relation::Table(table) => table,
                _ => unreachable!("it is a table"),
            });
            let mut select = select.clone();
            select.tables = vec![Relation::Table(table.clone())];
            let count = db.ledger.shard_count();
            let found = describe(table, &select, needed, looked_up, count);
            has_order = found.has_order;
            used = found.columns;
            let mut plan = match found.index {
                _ if found.is_everything => Explained::new(format!("Seq Scan on {name}"), vec![]),
                Some(index) => {
                    let names = newest.names_of_indexes();
                    let index = names.get(&index).map_or(UNKNOWN, |name| name.plain());
                    Explained::new(format!("Index Scan using {index} on {name}"), vec![])
                }
                None => {
                    let title = format!("Index Scan using {}_pkey on {name}", table.name);
                    Explained::new(title, vec![])
                }
            };
            if !found.conditions.is_empty() {
                let conditions = found.conditions.join(" AND ");
                plan.details.push(format!("Index Cond: {conditions}"));
            }
            if let Some(shards) = found.shards {
                plan.details
                    .push(format!("Shards: {shards} of {}", count.get()));
            }
            plan
        }
        Relation::Schema(_) => Explained::new(format!("Seq Scan on {name}"), Vec::new()),
        Relation::Query(query) => {
            let mut inner = query.select.clone();
            inner.add_conditions(filter);
            let plan = of_select(db, inner, None)?;
            return Ok((
                Explained::new(format!("Subquery Scan on {name}"), vec![plan]),
                false,
            ));
        }
        Relation::With(_) => Explained::new(format!("CTE Scan on {name}"), Vec::new()),
        Relation::Operation(operation) => {
            let Operation {
                kind,
                is_all,
                inputs,
                ..
            } = &**operation;
            let all = if *is_all { " All" } else { "" };
            let title = match kind {
                OperationKind::Union => "Append".into(),
                OperationKind::Intersect => format!("HashSetOp Intersect{all}"),
                OperationKind::Except => format!("HashSetOp Except{all}"),
            };
            let inputs = inputs
                .iter()
                .map(|input| of_select(db, input.clone(), None));
            Explained::new(title, inputs.collect::<Result<_, _>>()?)
        }
        Relation::Windowed(windowed) => {
            let title = match (windowed.calls.is_empty(), windowed.sets.is_empty()) {
                (true, false) => "ProjectSet",
                _ => "WindowAgg",
            };
            let rows = of_select(db, windowed.rows_for(filter), None)?;
            Explained::new(title, vec![rows])
        }
        Relation::Computed(computed) => match &computed.source {
            crate::sql::plan::Source::Values(rows) => {
                Explained::new(format!("Values Scan ({} rows)", rows.len()), Vec::new())
            }
            crate::sql::plan::Source::Function { .. } => {
                Explained::new(format!("Function Scan on {name}"), Vec::new())
            }
        },
    };
    if let Some(filter) = filter {
        let names = Names::of(&select.tables);
        let mut columns = filter.columns();
        columns.sort_unstable();
        columns.dedup();
        let is_constant = columns.is_empty();
        // What the places leave out needn't be looked at again.
        columns.retain(|column| !used.contains(column));
        let columns: Vec<_> = columns.iter().map(|i| names.column(*i)).collect();
        if is_constant {
            plan.details
                .push("Filter: a condition without columns".into());
        } else if !columns.is_empty() {
            let columns = columns.join(", ");
            plan.details
                .push(format!("Filter: conditions on {columns}"));
        }
    }
    Ok((plan, has_order))
}

/// Stands for an expression that has no short text.
const UNKNOWN: &str = "(expression)";

/// The names of the columns of a query, and of its tables. A table that is there again has a number behind its name.
pub(in crate::sql) struct Names {
    columns: Vec<String>,
    tables: Vec<(String, bool)>,
}

impl Names {
    pub fn of(relations: &[Relation]) -> Self {
        let has_several = relations.len() > 1;
        let mut tables: Vec<(String, bool)> = Vec::new();
        for (index, relation) in relations.iter().enumerate() {
            let before = relations[..index].iter();
            let same = before.filter(|other| other.name() == relation.name());
            tables.push(match same.count() {
                0 => (relation.name().into(), false),
                n => (format!("{}_{n}", relation.name()), true),
            });
        }
        let names = relations.iter().zip(&tables);
        let columns = names.flat_map(|(relation, (name, _))| {
            let columns = relation.columns().iter();
            columns.map(
                move |column| match has_several && !relation.name().is_empty() {
                    true => format!("{name}.{}", column.shown()),
                    false => column.shown().to_string(),
                },
            )
        });
        let columns = columns.collect();
        Self { columns, tables }
    }

    /// What a table is called here, if that isn't its name.
    pub fn other_name(&self, table: usize) -> Option<&str> {
        let (name, is_other) = self.tables.get(table)?;
        is_other.then_some(name)
    }

    pub fn column(&self, index: usize) -> &str {
        self.columns.get(index).map_or(UNKNOWN, |name| name)
    }

    pub fn show(&self, e: &Expr) -> String {
        match e {
            Expr::Column(index) => self.column(*index).into(),
            Expr::Const(value) => show_value(value),
            _ => UNKNOWN.into(),
        }
    }
}

pub(super) fn show_value(value: &Value) -> String {
    let text = value.to_string();
    let mut short: String = text.chars().take(MAX_VALUE).collect();
    if short.len() < text.len() {
        short.push('…');
    }
    match value {
        Value::Null => "NULL".into(),
        Value::Int(_) | Value::Numeric(_) | Value::Bool(_) => short,
        _ => format!("'{}'", short.replace('\'', "''").replace(['\n', '\r'], " ")),
    }
}
