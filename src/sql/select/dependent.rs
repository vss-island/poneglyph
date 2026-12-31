//! Runs subqueries that depend on the row around them.
//!
//! The rows of the query around them come here first, with what doesn't need these subqueries done before. Then
//! each subquery gets its results for all of these rows at once, one for every different list of values that it
//! needs from them ([`Subquery::args`]). For more than a few of these lists, it reads what it needs of its tables
//! only once, if it compares something with a value of the row around it by `=`. That is a [`Batch`].

use std::time::{Duration, Instant};

use super::subquery::{Answer, answer_alone, answer_one, is_of_values, to_answer};
use super::*;
use crate::sql::catalog::encode_row;
use crate::sql::plan::{FirstOfEach, Joined, Subquery, SubqueryKind};

/// Up to this many lists of values, a subquery runs for each by itself. So it can use indexes for all of its
/// conditions, and reads no more than it needs.
const MAX_ALONE: usize = 3;
/// With more values than this, a [`Batch`] doesn't tell the shards which ones it looks for.
const MAX_KEYS: usize = if cfg!(test) { 20 } else { 10_000 };
/// Up to this many lists of values, a subquery also runs for each by itself if that finds its rows faster than
/// a [`Batch`] could, see [`finds_faster_alone`].
pub(in crate::sql) const MAX_FINDING: usize = if cfg!(test) { 5 } else { 100 };
/// If that is so for more lists, each of them can still have this many rows in a [`Batch`]. To look at more takes
/// longer than to find the right ones in the table.
const MAX_LOOKED_AT: usize = if cfg!(test) { 20 } else { 2_000 };
/// A [`Batch`] that stops after the first rows may look at so many places for each list of values. With more, it is faster to
/// run for each.
const MAX_PLACES: usize = 4;
/// Nobody can stop a query that takes for ever.
const MAX_TIME: Duration = Duration::from_secs(300);

type Values = Vec<Value>;

/// Runs a SELECT whose subqueries all depend on its rows.
pub(super) fn run(
    db: &Database,
    mut select: Select,
    mut bounds: Bounds,
    memory: Option<&Meter>,
    own: &OwnRows,
    reading: Reading,
) -> Result<(Vec<Values>, Option<Reserved>), SqlError> {
    let mut run = Run::new(db, std::mem::take(&mut select.subqueries), own, reading)?;
    let depends = |e: &Expr| !e.subqueries().is_empty();
    let split = |e: Option<Expr>| -> (Vec<_>, Vec<_>) {
        let conditions = e.into_iter().flat_map(Expr::conditions);
        conditions.partition(|e| !depends(e))
    };

    let (alone, mut conditions) = split(select.filter.take());
    if let Some(joined) = &mut select.joined {
        hoist(joined, &mut conditions);
    }
    let mut base = Select {
        filter: Expr::all(alone),
        tables: std::mem::take(&mut select.tables),
        joined: select.joined.take(),
        ..Select::nothing()
    };
    // The groups are made here only if they depend on the subqueries.
    let mut grouping = select.grouping.take();
    let by_row = |g: &mut GroupPlan| !conditions.is_empty() || exprs_of(g).any(|e| depends(e));
    if grouping.as_mut().is_some_and(by_row) {
        let mut plan = grouping.take().expect("it was just there");
        let mut exprs: Vec<_> = conditions.iter_mut().chain(exprs_of(&mut plan)).collect();
        let columns = run.renumber(&mut exprs);
        base.output = columns;
        let mut rows = run.fetch(base)?;
        run.keep(&conditions, &mut rows)?;
        // An error in a row that a FILTER leaves out doesn't count.
        for aggregate in &mut plan.aggregates {
            let Some(mut filter) = aggregate.listing.as_mut().and_then(|l| l.filter.take()) else {
                continue;
            };
            if depends(&filter) {
                run.append(&mut filter, &mut rows)?;
            }
            for e in aggregate.exprs().filter(|e| depends(e)) {
                let value = std::mem::replace(e, Expr::Const(Value::Null));
                *e = Expr::Case(vec![(filter.clone(), value)], Box::new(e.clone()));
            }
            if let Some(list) = &mut aggregate.listing {
                list.filter = Some(filter);
            }
        }
        for e in exprs_of(&mut plan).filter(|e| depends(e)) {
            run.append(e, &mut rows)?;
        }
        let (mut rows, of_groups) = group(db, plan, rows)?;
        run.memory.add(of_groups);
        let having: Vec<_> = select.having.into_iter().collect();
        let having = having.into_iter().flat_map(Expr::conditions);
        run.keep(&having.collect::<Vec<_>>(), &mut rows)?;
        return run.finish(
            (select.output, select.order, select.distinct_on),
            rows,
            &bounds,
            memory,
        );
    }
    if grouping.is_some() {
        base.grouping = grouping;
        // These see the groups.
        let (alone, dependent) = split(select.having.take());
        base.having = Expr::all(alone);
        conditions = dependent;
    }

    let (mut output, mut order) = (select.output, select.order);
    let mut distinct = select.distinct_on;
    let can_sort = |o: &Order| match &o.by {
        SortKey::Output(index) => !depends(&output[*index]),
        SortKey::Expr(e) => !depends(e),
    };
    // Where the output has the values that it is sorted by.
    let mut sorted_by = HashMap::new();
    if conditions.is_empty() && order.iter().all(can_sort) {
        // So only the rows of the result come here.
        for mut o in std::mem::take(&mut order) {
            if let SortKey::Output(index) = o.by {
                let place = *sorted_by.entry(index).or_insert_with(|| {
                    let e = std::mem::replace(&mut output[index], Expr::Const(Value::Null));
                    base.output.push(e);
                    base.output.len() - 1
                });
                o.by = SortKey::Output(place);
            }
            base.order.push(o);
        }
        base.distinct_on = std::mem::take(&mut distinct);
        let count = |n: usize| Expr::Const(Value::Int(i64::try_from(n).unwrap_or(i64::MAX)));
        base.limit = bounds.limit.take().map(count);
        base.offset = Some(count(std::mem::take(&mut bounds.offset)));
    }
    let by = order.iter_mut().filter_map(|o| match &mut o.by {
        SortKey::Output(_) => None,
        SortKey::Expr(e) => Some(e),
    });
    let mut exprs: Vec<_> = conditions.iter_mut().chain(&mut output).chain(by).collect();
    let first = base.output.len();
    let columns = run.renumber_from(first, &mut exprs);
    base.output.extend(columns);
    for (index, place) in sorted_by {
        output[index] = Expr::Column(place);
    }
    let mut rows = run.fetch(base)?;
    run.keep(&conditions, &mut rows)?;
    run.finish((output, order, distinct), rows, &bounds, memory)
}

/// Takes the conditions with subqueries out of joins where they can as well be checked afterwards. There are no
/// others, see `plan_from`.
fn hoist(joined: &mut Joined, conditions: &mut Vec<Expr>) {
    let Joined::Join {
        left, right, on, ..
    } = joined
    else {
        return;
    };
    let on_both = on.take().into_iter().flat_map(Expr::conditions);
    let (dependent, alone): (Vec<_>, Vec<_>) = on_both.partition(|e| !e.subqueries().is_empty());
    *on = Expr::all(alone);
    conditions.extend(dependent);
    hoist(left, conditions);
    // With `FROM a, b JOIN c`, this is the second join.
    hoist(right, conditions);
}

/// What a grouping computes for every row.
fn exprs_of(plan: &mut GroupPlan) -> impl Iterator<Item = &mut Expr> {
    let args = plan.aggregates.iter_mut().flat_map(Aggregate::exprs);
    plan.keys.iter_mut().chain(args)
}

/// Groups these rows. What comes out are the keys and then the aggregates.
fn group(
    db: &Database,
    plan: GroupPlan,
    rows: Vec<Values>,
) -> Result<(Vec<Values>, Reserved), SqlError> {
    let count = plan.keys.len() + plan.aggregates.len();
    let select = Select {
        grouping: Some(plan),
        output: (0..count).map(Expr::Column).collect(),
        ..Select::nothing()
    };
    let mut part = Part::new(&select, None, Some(db.join_memory.reserve(0)?));
    for row in rows {
        part.add(&&row[..])?;
    }
    let (rows, memory) = merge_counted(&select, vec![part.finish()], None, None)?;
    Ok((rows, memory.expect("the part had some")))
}

/// Puts in the values of the row around a subquery. Returns the memory that they take, because a long text can
/// be in there many times.
fn fill(db: &Database, select: &mut Select, args: &[Value]) -> Result<Reserved, SqlError> {
    let sizes: Vec<_> = args
        .iter()
        .map(|arg| size_of_values(std::slice::from_ref(arg)))
        .collect();
    let memory = db.join_memory.reserve(size_of_outer(select, &sizes))?;
    select.fill_outer(args);
    Ok(memory)
}

/// What the values of the row around it take in a query, if they have these sizes.
fn size_of_outer(select: &mut Select, sizes: &[usize]) -> usize {
    let mut size = 0;
    select.visit(|e| {
        e.visit(&mut |e| {
            if let Expr::Outer(index) = e {
                size += sizes[*index];
            }
        });
    });
    select.visit_sources(|select| size += size_of_outer(select, sizes));
    size
}

struct Run<'a> {
    db: &'a Database,
    own: &'a OwnRows,
    reading: Reading,
    subqueries: Vec<Dependent>,
    /// Of the rows and the results that are here.
    memory: Reserved,
    started: Instant,
    /// Those that don't depend on the row, whose memory counts until the end.
    answers: Vec<Answers>,
}

/// The number of a subquery's result for each row, and its results.
type OfRows<'a> = (&'a [usize], &'a [Answer]);

/// A row with the results of subqueries as further columns.
struct AnsweredRow<'a> {
    row: &'a [Value],
    answers: &'a [OfRows<'a>],
    number: usize,
}

impl crate::sql::expr::Columns for AnsweredRow<'_> {
    fn value(&self, column: usize) -> Value {
        self.look(column).cloned().expect("all of them are known")
    }

    fn look(&self, column: usize) -> Option<&Value> {
        if let Some(value) = self.row.get(column) {
            return Some(value);
        }
        let (numbers, results) = self.answers[column - self.row.len()];
        match &results[numbers[self.number]] {
            Answer::Value(value) => Some(value),
            _ => None,
        }
    }
}

/// The same expression with a column for each subquery, after those of a row with this width. Also returns
/// the results for these columns. `None` if one of them isn't a value.
fn with_columns<'r>(
    subqueries: &'r [Dependent],
    e: &Expr,
    width: usize,
    results: &'r HashMap<usize, Vec<usize>>,
) -> Option<(Expr, Vec<OfRows<'r>>)> {
    let mut e = e.clone();
    let (mut columns, mut is_simple) = (Vec::new(), true);
    e.visit(&mut |e| match e {
        Expr::Subquery(index) => {
            columns.push((&results[index][..], &subqueries[*index].results[..]));
            *e = Expr::Column(width + columns.len() - 1);
        }
        Expr::InSubquery(..) => is_simple = false,
        _ => {}
    });
    let is_value = |of: &usize, all: &[Answer]| matches!(all[*of], Answer::Value(_));
    let are_values =
        |(numbers, all): &(&[usize], &[Answer])| numbers.iter().all(|of| is_value(of, all));
    (is_simple && columns.iter().all(are_values)).then_some((e, columns))
}

/// A subquery with its results so far.
struct Dependent {
    query: Subquery,
    /// Whether everything in it that doesn't depend on the row was done.
    is_ready: bool,
    /// Has a new result every time, also for the same values.
    is_random: bool,
    /// The number of the result for these values. Their stored form also tells 1 from 1.0.
    known: hashbrown::HashMap<Arc<[u8]>, usize>,
    results: Vec<Answer>,
}

impl<'a> Run<'a> {
    fn new(
        db: &'a Database,
        subqueries: Vec<Subquery>,
        own: &'a OwnRows,
        reading: Reading,
    ) -> Result<Self, SqlError> {
        let subqueries = subqueries.into_iter().map(|mut query| Dependent {
            is_ready: false,
            is_random: query.select.is_random(),
            query,
            known: hashbrown::HashMap::new(),
            results: Vec::new(),
        });
        Ok(Self {
            db,
            own,
            reading,
            subqueries: subqueries.collect(),
            memory: db.join_memory.reserve(0)?,
            started: Instant::now(),
            answers: Vec::new(),
        })
    }

    /// Changes the columns in these expressions, and in what their subqueries need, to those of a query that
    /// returns only these. Returns its output.
    fn renumber(&mut self, exprs: &mut [&mut Expr]) -> Vec<Expr> {
        self.renumber_from(0, exprs)
    }

    /// The same, if there are already so many other columns.
    fn renumber_from(&mut self, first: usize, exprs: &mut [&mut Expr]) -> Vec<Expr> {
        let mut columns = Columns {
            first,
            found: Vec::new(),
        };
        // One can stand in several expressions.
        let mut seen = HashSet::new();
        for e in exprs {
            columns.renumber(e);
            for index in e
                .subqueries()
                .into_iter()
                .filter(|index| seen.insert(*index))
            {
                let args = &mut self.subqueries[index].query.args;
                args.iter_mut().for_each(|e| columns.renumber(e));
            }
        }
        columns.output()
    }

    fn fetch(&mut self, select: Select) -> Result<Vec<Values>, SqlError> {
        let meter = Some(&self.db.join_memory);
        let output = run_filled(self.db, select, None, meter, self.own, self.reading)?;
        if let Some(memory) = output.memory {
            self.memory.add(memory);
        }
        Ok(output.rows)
    }

    /// Leaves out the rows that don't meet these conditions.
    fn keep(&mut self, conditions: &[Expr], rows: &mut Vec<Values>) -> Result<(), SqlError> {
        for condition in conditions {
            let values = self.values(condition, rows)?;
            let mut values = values.into_iter();
            rows.retain(|_| values.next() == Some(Value::Bool(true)));
        }
        Ok(())
    }

    /// Adds a column with the values of an expression, which then stands for that column.
    fn append(&mut self, e: &mut Expr, rows: &mut [Values]) -> Result<(), SqlError> {
        let values = self.values(e, rows)?;
        // Without rows, nobody looks at the column.
        *e = Expr::Column(rows.first().map_or(0, Vec::len));
        for (row, value) in rows.iter_mut().zip(values) {
            row.push(value);
        }
        Ok(())
    }

    /// Computes an expression for each of these rows.
    fn values(&mut self, e: &Expr, rows: &[Values]) -> Result<Values, SqlError> {
        let subqueries = e.subqueries();
        let mut results = HashMap::new();
        for index in subqueries {
            results.insert(index, self.results(index, rows)?);
        }
        let mut values = Vec::with_capacity(rows.len());
        if !results.is_empty()
            && let Some(width) = rows.first().map(Vec::len)
            && let Some((e, answers)) = with_columns(&self.subqueries, e, width, &results)
        {
            for (number, row) in rows.iter().enumerate() {
                let row = AnsweredRow {
                    row,
                    answers: &answers,
                    number,
                };
                let value = e.eval(&row)?;
                self.memory
                    .grow(size_of_values(std::slice::from_ref(&value)))?;
                values.push(value);
            }
            return Ok(values);
        }
        for (number, row) in rows.iter().enumerate() {
            let row = &row[..];
            let value = if results.is_empty() {
                e.eval(&row)?
            } else {
                let mut e = e.clone();
                e.answer_with(|index| {
                    let result = results.get(&index)?[number];
                    Some(&self.subqueries[index].results[result])
                });
                e.eval(&row)?
            };
            self.memory
                .grow(size_of_values(std::slice::from_ref(&value)))?;
            values.push(value);
        }
        Ok(values)
    }

    /// Runs a subquery for each of these rows. Returns the numbers of the results.
    fn results(&mut self, index: usize, rows: &[Values]) -> Result<Vec<usize>, SqlError> {
        let dependent = &mut self.subqueries[index];
        let mut numbers = Vec::with_capacity(rows.len());
        let mut new = Vec::new();
        for row in rows {
            let args = dependent.query.args.iter();
            let args = args.map(|e| e.eval(&&row[..]));
            let args = args.collect::<Result<Values, _>>()?;
            let next = dependent.results.len() + new.len();
            if dependent.is_random {
                self.memory.grow(size_of_values(&args))?;
                numbers.push(next);
                new.push(args);
                continue;
            }
            let number = match dependent.known.entry(encode_row(&args)) {
                hashbrown::hash_map::Entry::Occupied(e) => *e.get(),
                hashbrown::hash_map::Entry::Vacant(e) => {
                    let entry = 2 * size_of::<(Arc<[u8]>, usize)>() + size_of::<Answer>();
                    let size = entry + e.key().len() + size_of_values(&args);
                    self.memory.grow(size)?;
                    new.push(args);
                    *e.insert(next)
                }
            };
            numbers.push(number);
        }
        let results = self.run(index, &new)?;
        // What the result depends on isn't only the rows that the statement itself has found.
        self.own.keep_looked_at();
        self.subqueries[index].results.extend(results);
        Ok(numbers)
    }

    /// Runs a subquery for each of these lists of values.
    fn run(&mut self, index: usize, args: &[Values]) -> Result<Vec<Answer>, SqlError> {
        if args.is_empty() {
            return Ok(Vec::new());
        }
        let dependent = &mut self.subqueries[index];
        if !std::mem::replace(&mut dependent.is_ready, true) && !dependent.is_random {
            let select = &mut dependent.query.select;
            run_with(self.db, select, self.own, self.reading)?;
            let answers = answer_alone(self.db, select, self.own, self.reading)?;
            self.answers.push(answers);
        }
        let Subquery { select, kind, .. } = &dependent.query;
        if args.len() > MAX_ALONE
            && !dependent.is_random
            && let Some(mut batch) = Batch::of(select, *kind)
            && {
                batch.is_slow_to_find =
                    !batch.stops_early(args) && finds_faster_alone(self.db, select, args)?;
                !batch.is_slow_to_find || args.len() > MAX_FINDING
            }
        {
            match batch.run(self.db, args, (self.own, self.reading, self.started)) {
                Ok(Some((answers, memory))) => {
                    self.memory.add(memory);
                    return Ok(answers);
                }
                Ok(None) => {}
                // It fails for more values than the rows need, or needs too much memory at once.
                Err(e)
                    if is_of_values(&e)
                        || [code::OUT_OF_MEMORY, code::TOO_LARGE].contains(&&*e.code) => {}
                Err(e) => return Err(e),
            }
        }
        let mut answers = Vec::with_capacity(args.len());
        for args in args {
            check_time(self.started, "a subquery for each row")?;
            let mut select = select.clone();
            let _filled = fill(self.db, &mut select, args)?;
            let (answer, memory) = answer_one(self.db, select, *kind, self.own, self.reading)?;
            if let Some(mut memory) = memory {
                // It has reserved more than it uses, and there can be many of them.
                memory.shrink_to(usize::MAX);
                self.memory.add(memory);
            }
            if let Answer::Failed(_) = answer {
                self.memory.grow(answer.size())?;
            }
            answers.push(answer);
        }
        Ok(answers)
    }

    /// Sorts the rows, and computes the output for those that are in the result.
    fn finish(
        mut self,
        (mut output, order, distinct): (Vec<Expr>, Vec<Order>, usize),
        mut rows: Vec<Values>,
        bounds: &Bounds,
        meter: Option<&Meter>,
    ) -> Result<(Vec<Values>, Option<Reserved>), SqlError> {
        if !order.is_empty() {
            let mut keys = vec![Vec::with_capacity(order.len()); rows.len()];
            for o in &order {
                let values = match &o.by {
                    SortKey::Output(index) => {
                        let e = &mut output[*index];
                        self.append(e, &mut rows)?;
                        self.values(e, &rows)?
                    }
                    SortKey::Expr(e) => self.values(e, &rows)?,
                };
                for (key, value) in keys.iter_mut().zip(values) {
                    key.push(value);
                }
            }
            let mut sorted = keys.into_iter().zip(rows.into_iter().map(Ok)).collect();
            sort_by(&order, distinct, &mut sorted, bounds.needed());
            let sorted = sorted.into_iter().map(|(_, row)| row);
            rows = sorted.collect::<Result<_, _>>()?;
        }
        rows.drain(..bounds.offset.min(rows.len()));
        rows.truncate(bounds.limit.unwrap_or(usize::MAX));
        let mut result = vec![Vec::with_capacity(output.len()); rows.len()];
        let mut sizes = vec![0; rows.len()];
        for e in &output {
            let values = self.values(e, &rows)?;
            for ((row, size), value) in result.iter_mut().zip(&mut sizes).zip(values) {
                if let Value::Text(text) = &value {
                    *size += text.len();
                }
                check_row_size(*size)?;
                row.push(value);
            }
        }
        // What is only needed here counts until now, but the result may have to count for longer.
        let size = || result.iter().map(|row| size_of_values(row)).sum();
        let memory = meter.map(|m| m.reserve(size())).transpose()?;
        Ok((result, memory))
    }
}

pub(super) fn check_time(started: Instant, what: &str) -> Result<(), SqlError> {
    interrupt::check()?;
    if started.elapsed() < MAX_TIME {
        return Ok(());
    }
    let minutes = MAX_TIME.as_secs() / 60;
    let message = format!("{what} took more than {minutes} minutes");
    Err(SqlError::new(code::CANCELED, message)
        .hint("Add conditions that leave out more rows, or compare the columns with `=`."))
}

/// Whether there is a row for each of these lists of values, if they are so few that it is best to look for one after another.
/// Each of these stops at the first row, and can use indexes for all conditions.
pub(in crate::sql) fn exist_alone(
    db: &Database,
    select: &Select,
    args: &[Values],
    own: &OwnRows,
    reading: Reading,
) -> Result<Option<Vec<bool>>, SqlError> {
    let is_best = args.len() <= MAX_ALONE
        || args.len() <= MAX_FINDING && finds_faster_alone(db, select, args)?;
    if !is_best {
        return Ok(None);
    }
    let mut found = Vec::with_capacity(args.len());
    for args in args {
        let mut select = select.clone();
        let _filled = fill(db, &mut select, args)?;
        let kind = SubqueryKind::Exists;
        found.push(match answer_one(db, select, kind, own, reading)?.0 {
            Answer::Failed(e) => return Err(*e),
            answer => matches!(answer, Answer::Value(Value::Bool(true))),
        });
    }
    Ok(Some(found))
}

/// Whether an index or the primary key finds fewer rows of a subquery's table when it runs for one list of
/// values, because of conditions other than `=` or its order. The last price before a day is an example.
fn finds_faster_alone(db: &Database, select: &Select, args: &[Values]) -> Result<bool, SqlError> {
    let [Relation::Table(table)] = &select.tables[..] else {
        return Ok(false);
    };
    // Nothing is found by null, so that says nothing about the others.
    let Some(args) = args.iter().find(|args| !args.iter().any(Value::is_null)) else {
        return Ok(false);
    };
    let mut alone = select.clone();
    let _filled = fill(db, &mut alone, args)?;
    let mut by_key = select.clone();
    let conditions = by_key.filter.take().into_iter().flat_map(Expr::conditions);
    by_key.filter = Expr::all(conditions.filter(|e| {
        matches!(e, Expr::Compare(CompareOp::Equal, ..)) || !e.has(|e| matches!(e, Expr::Outer(_)))
    }));
    let _filled = fill(db, &mut by_key, args)?;
    // The number doesn't matter here, only whether there is one.
    let needed = select.limit.as_ref().map(|_| 1);
    let alone = choose_places(table, &alone, needed, None);
    let by_key = choose_places(table, &by_key, None, None);
    Ok(alone.accesses != by_key.accesses || alone.direction.is_some())
}

/// Gives numbers to the columns that expressions need.
struct Columns {
    /// The number of the first.
    first: usize,
    found: Vec<usize>,
}

impl Columns {
    fn renumber(&mut self, e: &mut Expr) {
        e.visit(&mut |e| {
            if let Expr::Column(index) = e {
                let known = self.found.iter().position(|i| i == index);
                let number = known.unwrap_or_else(|| {
                    self.found.push(*index);
                    self.found.len() - 1
                });
                *index = self.first + number;
            }
        });
    }

    fn output(self) -> Vec<Expr> {
        self.found.into_iter().map(Expr::Column).collect()
    }
}

/// A subquery that reads its tables once for many rows around it.
struct Batch {
    /// Its output is first the values to compare, and then what `rest` needs.
    rows: Select,
    /// What is compared with what [`Batch::rows`] begins with. It has no columns of the subquery.
    keys: Vec<Expr>,
    /// What is left to do with the rows for one row around the subquery.
    rest: Select,
    /// Whether [`Batch::rows`] has the aggregates already, so that there is one row for each key.
    is_grouped: bool,
    /// See [`finds_faster_alone`].
    is_slow_to_find: bool,
    kind: SubqueryKind,
}

/// What is enough to know the result, if a subquery has little left to do with the rows that it has read.
enum Quick {
    /// Whether there is a row.
    Exists,
    /// The value of this in its only row.
    Value(Expr),
    /// Some of the rows in an order.
    Sorted {
        /// The columns that decide about it, and then as in [`Order`] whether each is descending and has null first.
        order: Vec<(usize, bool, bool)>,
        output: Vec<Expr>,
        offset: usize,
        most: usize,
        kind: SubqueryKind,
    },
}

/// The number of rows in LIMIT or OFFSET.
fn count_in(e: &Expr) -> Option<usize> {
    match e.constant()? {
        Ok(Value::Int(n)) => usize::try_from(n).ok(),
        _ => None,
    }
}

impl Quick {
    fn of(rest: &Select, kind: SubqueryKind) -> Option<Self> {
        let is_plain = rest.filter.is_none()
            && rest.grouping.is_none()
            && rest.having.is_none()
            && rest.distinct_on == 0;
        if is_plain && rest.limit.is_some() {
            return Self::sorted(rest, kind);
        }
        let is_done =
            is_plain && rest.order.is_empty() && rest.limit.is_none() && rest.offset.is_none();
        let depends = |e: &Expr| e.has(|e| matches!(e, Expr::Outer(_)));
        match (kind, &rest.output[..]) {
            _ if !is_done => None,
            // Others can fail for a row.
            (SubqueryKind::Exists, output) => output
                .iter()
                .all(|e| matches!(e, Expr::Const(_) | Expr::Column(_)))
                .then_some(Self::Exists),
            (SubqueryKind::Value, [e]) if !depends(e) => Some(Self::Value(e.clone())),
            _ => None,
        }
    }

    fn sorted(rest: &Select, kind: SubqueryKind) -> Option<Self> {
        // Those that can fail do that for all rows, also for those that are left out.
        let is_simple = |e: &Expr| {
            e.cannot_fail() && !e.has(|e| matches!(e, Expr::Outer(_))) && e.subqueries().is_empty()
        };
        if !rest.output.iter().all(is_simple) {
            return None;
        }
        let order = rest.order.iter().map(|o| {
            let by = match &o.by {
                SortKey::Output(index) => &rest.output[*index],
                SortKey::Expr(e) => e,
            };
            match by {
                Expr::Column(column) => Some((*column, o.descending, o.nulls_first)),
                _ => None,
            }
        });
        let limit = count_in(rest.limit.as_ref()?)?;
        Some(Self::Sorted {
            order: order.collect::<Option<_>>()?,
            output: rest.output.clone(),
            offset: rest.offset.as_ref().map_or(Some(0), count_in)?,
            most: kind.most().map_or(limit, |most| most.min(limit)),
            kind,
        })
    }

    fn answer(&self, rows: &[Values]) -> Result<Answer, SqlError> {
        let e = match self {
            Self::Exists => return Ok(Answer::Value(Value::Bool(!rows.is_empty()))),
            Self::Value(e) => e,
            Self::Sorted {
                order,
                output,
                offset,
                most,
                kind,
            } => {
                let mut sorted: Vec<&Values> = rows.iter().collect();
                sorted.sort_by(|a, b| {
                    let mut compared = order.iter().map(|(column, descending, nulls_first)| {
                        part::compare(&a[*column], &b[*column], *descending, *nulls_first)
                    });
                    let differ = compared.find(|compared| compared.is_ne());
                    differ.unwrap_or(Ordering::Equal)
                });
                let result = sorted.into_iter().skip(*offset).take(*most).map(|row| {
                    let values = output.iter().map(|e| e.eval(&&row[..]));
                    let values = values.collect::<Result<Values, _>>()?;
                    check_values(&values)?;
                    Ok(values)
                });
                return to_answer(result.collect(), *kind);
            }
        };
        let value = |row: &Values| {
            let row = vec![e.eval(&&row[..])?];
            check_values(&row)?;
            Ok(row)
        };
        // One row more shows that there are too many.
        to_answer(
            rows.iter().take(2).map(value).collect(),
            SubqueryKind::Value,
        )
    }
}

/// The rows that a [`Batch`] has read for one key. Most often there is only one.
enum Found {
    One([Values; 1]),
    Several(Vec<Values>),
}

impl Found {
    fn push(&mut self, row: Values) {
        match self {
            Self::One([first]) => *self = Self::Several(vec![std::mem::take(first), row]),
            Self::Several(rows) => rows.push(row),
        }
    }

    fn rows(&self) -> &[Values] {
        match self {
            Self::One(row) => row,
            Self::Several(rows) => rows,
        }
    }
}

/// Runs a subquery for one row around it, with the rows that it has read.
fn run_on(
    db: &Database,
    mut select: Select,
    rows: &[Values],
    kind: SubqueryKind,
) -> Result<Answer, SqlError> {
    let mut run = || {
        let Some(mut bounds) = Bounds::of(db, &mut select)? else {
            return Ok(Vec::new());
        };
        bounds.need_at_most(kind.most());
        let mut part = Part::new(&select, bounds.needed(), Some(db.join_memory.reserve(0)?));
        for row in rows {
            if part.add(&&row[..])?.is_full() {
                break;
            }
        }
        let parts = vec![part.finish()];
        Ok(bounds.finish(&select, parts, None)?.0)
    };
    to_answer(run(), kind)
}

/// What a subquery needs of the rows with the same values of `compared`, if that is only the first ones of them.
fn first_of_each(rows: &Select, rest: &Select, compared: &[Expr]) -> Option<FirstOfEach> {
    let needs_all = rest.filter.is_some()
        || rest.grouping.is_some()
        || rest.distinct_on > 0
        || compared.is_empty()
        // Their answers can leave out rows that the shards have counted.
        || !rows.subqueries.is_empty()
        || !matches!(rows.tables[..], [Relation::Table(_)]);
    if needs_all {
        return None;
    }
    let offset = rest.offset.as_ref().map_or(Some(0), count_in)?;
    let most = count_in(rest.limit.as_ref()?)?.checked_add(offset)?;
    let columns = compared.iter().map(|e| match e {
        Expr::Column(column) => Some(*column),
        _ => None,
    });
    let order = rest.order.iter().map(|o| Order {
        by: SortKey::Expr(match &o.by {
            SortKey::Output(index) => rest.output[*index].clone(),
            SortKey::Expr(e) => e.clone(),
        }),
        ..o.clone()
    });
    Some(FirstOfEach {
        columns: columns.collect::<Option<_>>()?,
        order: order.collect(),
        most: most.max(1),
    })
}

impl Batch {
    /// `None` if it has to run for every row.
    fn of(select: &Select, kind: SubqueryKind) -> Option<Self> {
        let is_outer = |e: &Expr| e.has(|e| matches!(e, Expr::Outer(_)));
        let mut select = select.clone();
        if select.tables.is_empty() {
            return None;
        }
        // Those in its conditions are answered while it reads the rows, if they don't need the row around this one.
        let nested = std::mem::take(&mut select.subqueries);
        if nested.iter().any(|inner| inner.args.iter().any(is_outer)) {
            return None;
        }
        // What its FROM needs from the row can't be separated. That goes for `WITH` too, where nothing else is left.
        let mut has_outer = false;
        if let Some(joined) = &mut select.joined {
            joined.visit(&mut |e| has_outer |= is_outer(e));
        }
        select.visit_tables(|e| has_outer |= is_outer(e));
        select.visit_sources(|inner| has_outer |= inner.needs_outer());
        if has_outer {
            return None;
        }
        let has_nested = |e: &Expr| !e.subqueries().is_empty();
        if !nested.is_empty() {
            let mut others = select.clone();
            (others.filter, others.joined) = (None, None);
            let mut is_elsewhere = false;
            others.visit(|e| is_elsewhere |= has_nested(e));
            if is_elsewhere {
                return None;
            }
        }

        let (mut alone, mut compared, mut keys, mut others) = (vec![], vec![], vec![], vec![]);
        for condition in select.filter.take().into_iter().flat_map(Expr::conditions) {
            if !is_outer(&condition) {
                alone.push(condition);
                continue;
            }
            if has_nested(&condition) {
                return None;
            }
            let is_own = |e: &Expr| !is_outer(e) && !e.columns().is_empty();
            match condition {
                Expr::Compare(CompareOp::Equal, a, b) if is_own(&a) && b.columns().is_empty() => {
                    compared.push(*a);
                    keys.push(*b);
                }
                Expr::Compare(CompareOp::Equal, a, b) if is_own(&b) && a.columns().is_empty() => {
                    compared.push(*b);
                    keys.push(*a);
                }
                condition => others.push(condition),
            }
        }
        let types: Vec<_> = select.tables.iter().flat_map(|t| t.columns()).collect();
        let types: Vec<_> = types.iter().map(|column| column.ty).collect();
        let mut rows = Select {
            tables: std::mem::take(&mut select.tables),
            joined: select.joined.take(),
            filter: Expr::all(alone),
            subqueries: nested,
            ..Select::nothing()
        };
        let mut rest = select;
        let count = compared.len();

        // The shards can sum up what belongs to a key.
        let is_grouped = others.is_empty()
            && rest
                .grouping
                .as_mut()
                .is_some_and(|g| g.keys.is_empty() && exprs_of(g).all(|e| !is_outer(e)));
        if is_grouped {
            let aggregates = rest.grouping.take().expect("it was just there").aggregates;
            rows.output = (0..count + aggregates.len()).map(Expr::Column).collect();
            rows.grouping = Some(GroupPlan {
                keys: compared,
                sets: Vec::new(),
                aggregates,
            });
            rest.filter = rest.having.take();
            return Some(Self {
                rows,
                keys,
                rest,
                is_grouped,
                is_slow_to_find: false,
                kind,
            });
        }

        rest.filter = Expr::all(others);
        rows.first_of_each = first_of_each(&rows, &rest, &compared).map(Arc::new);
        let is_cut = rest.limit.is_some() || rest.offset.is_some() || rest.distinct_on > 0;
        let is_set = matches!(
            kind,
            SubqueryKind::Exists | SubqueryKind::Set | SubqueryKind::Rows
        );
        if is_set && !is_cut {
            rest.order.clear();
        }
        let mut columns = Columns {
            first: 0,
            found: Vec::new(),
        };
        rest.filter.iter_mut().for_each(|e| columns.renumber(e));
        match &mut rest.grouping {
            // The others see the groups.
            Some(grouping) => exprs_of(grouping).for_each(|e| columns.renumber(e)),
            None => {
                rest.output.iter_mut().for_each(|e| columns.renumber(e));
                for o in &mut rest.order {
                    if let SortKey::Expr(e) = &mut o.by {
                        columns.renumber(e);
                    }
                }
            }
        }
        // For these, equal rows say nothing new. But 1 and 1.0 are equal and can lead to different texts.
        let is_exact = columns
            .found
            .iter()
            .all(|i| types.get(*i).is_none_or(|ty| !ty.has_equal_forms()));
        rows.output = compared;
        rows.output.extend(columns.output());
        let counts = matches!(
            kind,
            SubqueryKind::Value | SubqueryKind::Array | SubqueryKind::Table
        );
        if counts || rest.grouping.is_some() || is_cut || !is_exact {
            // Every row counts.
        } else if rows.output.is_empty() {
            // Without anything to group by, there would be a group even without rows.
            rows.limit = Some(Expr::Const(Value::Int(1)));
        } else {
            let output = (0..rows.output.len()).map(Expr::Column).collect();
            rows.grouping = Some(GroupPlan {
                keys: std::mem::replace(&mut rows.output, output),
                sets: Vec::new(),
                aggregates: Vec::new(),
            });
        }
        Some(Self {
            rows,
            keys,
            rest,
            is_grouped,
            is_slow_to_find: false,
            kind,
        })
    }

    /// The values to compare with those of the rows, for one row around the subquery.
    fn key(&self, args: &[Value]) -> Result<Values, SqlError> {
        let key = self.keys.iter().map(|e| {
            if let Expr::Outer(index) = e {
                return Ok(args[*index].clone());
            }
            let mut e = e.clone();
            e.fill_outer(args);
            e.eval(&no_columns)
        });
        key.collect()
    }

    /// Adds conditions to [`Batch::rows`], so that it only reads what can have one of these keys. Null equals nothing, so a key
    /// with a null in it adds nothing.
    fn look_for(&self, rows: &mut Select, keys: &[Values]) {
        let compared = match &rows.grouping {
            Some(grouping) => &grouping.keys,
            None => &rows.output,
        };
        let compared = compared[..self.keys.len()].to_vec();
        let whole = keys.iter().filter(|key| !key.iter().any(Value::is_null));
        for (index, e) in compared.into_iter().enumerate() {
            let values = Arc::new(whole.clone().map(|key| key[index].clone()).collect());
            rows.add_condition(Expr::InSet(e.into(), values));
        }
    }

    /// Whether it reads only the first rows for each of these lists of values, see [`FirstOfEach`].
    fn stops_early(&self, args: &[Values]) -> bool {
        let [Relation::Table(table)] = &self.rows.tables[..] else {
            return false;
        };
        if self.rows.first_of_each.is_none() {
            return false;
        }
        if args.len() > MAX_KEYS {
            return false;
        }
        // Whoever needs a value that can't be computed notices that later.
        let keys = args.iter().filter_map(|args| self.key(args).ok());
        let keys = Vec::from_iter(keys.filter(|key| !key.iter().any(Value::is_null)));
        let mut select = self.rows.clone();
        self.look_for(&mut select, &keys);
        let choice = choose_places(table, &select, None, None);
        // With several columns, there is a place for every combination of their values.
        let is_few = choice.accesses.len() <= MAX_PLACES * keys.len();
        is_few && choice.first_of_each.is_some()
    }

    /// Returns a result for each of these lists of values. `None` if it is faster to run for each.
    fn run(
        mut self,
        db: &Database,
        args: &[Values],
        (own, reading, started): (&OwnRows, Reading, Instant),
    ) -> Result<Option<(Vec<Answer>, Reserved)>, SqlError> {
        let mut memory = db.join_memory.reserve(0)?;
        let mut keys = Vec::with_capacity(args.len());
        for args in args {
            let key = self.key(args)?;
            // The shards may get a copy.
            memory.grow(2 * size_of_values(&key))?;
            keys.push(key);
        }
        if args.len() <= MAX_KEYS {
            let mut rows = std::mem::replace(&mut self.rows, Select::nothing());
            self.look_for(&mut rows, &keys);
            self.rows = rows;
        }
        let nothing = match &self.rows.grouping {
            Some(grouping) if self.is_grouped => {
                let plan = GroupPlan {
                    keys: Vec::new(),
                    sets: Vec::new(),
                    aggregates: grouping.aggregates.clone(),
                };
                group(db, plan, Vec::new())?.0
            }
            _ => Vec::new(),
        };

        let output = run_filled(db, self.rows, None, Some(&db.join_memory), own, reading)?;
        if let Some(of_rows) = output.memory {
            memory.add(of_rows);
        }
        // The order of a result says nothing about the hashes.
        let mut found = hashbrown::HashMap::<Values, Found>::with_capacity(output.rows.len());
        for mut row in output.rows {
            let rest = row.split_off(self.keys.len());
            memory.grow(4 * size_of::<Values>() + size_of_values(&[]))?;
            match found.entry(row) {
                hashbrown::hash_map::Entry::Vacant(e) => {
                    e.insert(Found::One([rest]));
                }
                hashbrown::hash_map::Entry::Occupied(mut e) => e.get_mut().push(rest),
            }
        }
        if self.is_slow_to_find {
            let looked_at = keys
                .iter()
                .filter_map(|key| found.get(key))
                .map(|rows| rows.rows().len());
            if looked_at.sum::<usize>() / args.len() > MAX_LOOKED_AT {
                return Ok(None);
            }
        }
        let quick = Quick::of(&self.rest, self.kind);
        let mut steps = interrupt::Steps::new();
        let mut answers = Vec::with_capacity(args.len());
        for (args, key) in args.iter().zip(keys) {
            // Null equals nothing.
            let rows = found.get(&key).filter(|_| !key.iter().any(Value::is_null));
            let rows = rows.map_or(&nothing[..], Found::rows);
            let answer = if let Some(quick) = &quick {
                steps.next()?;
                quick.answer(rows)?
            } else {
                check_time(started, "a subquery for each row")?;
                let mut rest = self.rest.clone();
                let _filled = fill(db, &mut rest, args)?;
                run_on(db, rest, rows, self.kind)?
            };
            memory.grow(answer.size())?;
            answers.push(answer);
        }
        Ok(Some((answers, memory)))
    }
}
