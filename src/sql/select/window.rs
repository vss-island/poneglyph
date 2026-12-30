//! Computes window functions.
//!
//! Every function gets the rows sorted by what divides them into partitions and then by the order of its window. The
//! frame of a row never begins or ends before that of the row before it. So sums add what comes in and take away what
//! goes out, and no function looks at a row more than a few times.

use crate::sql::functions::{shifted, time_out_of_range};
use crate::sql::interrupt::Steps;
use crate::sql::interval::{self, Interval};
use crate::sql::value::MICROS_PER_DAY;
use std::collections::{VecDeque, btree_map};
use std::ops::Range;

use bigdecimal::num_bigint::Sign;

use super::computed::{Items, check_series};
use super::part::FloatSum;
use super::*;
use crate::sql::bind::{Bound, Frame, Units, Window, WindowCall, WindowFunction, WindowOrder};
use crate::sql::plan::Windowed;

type Values = Vec<Value>;

/// Adds the rows of the query within to `part`, with the results of the functions before their columns.
pub(super) fn run(
    db: &Database,
    windowed: &Windowed,
    mut part: Part<&Select>,
    own: &OwnRows,
    reading: Reading,
) -> Result<PartResult, SqlError> {
    let inner = windowed.rows_for(part.select.filter.as_ref());
    let output = run_filled(db, inner, None, Some(&db.join_memory), own, reading)?;
    let (rows, _of_rows) = (output.rows, output.memory);
    let mut memory = db.join_memory.reserve(0)?;
    let mut results = vec![Vec::new(); windowed.calls.len()];
    let mut sorted: Option<Sorted> = None;
    // Those that divide and sort the rows in the same way share that.
    let mut left: Vec<_> = (0..windowed.calls.len()).collect();
    while let Some(first) = left.first() {
        let window = &windowed.calls[*first].window;
        let is_same = |index: &usize| {
            let other = &windowed.calls[*index].window;
            (&other.partition, &other.order) == (&window.partition, &window.order)
        };
        let (these, others) = left.iter().partition(|index| is_same(index));
        drop(sorted.take()); // Its memory is needed for the next one.
        let sorted = sorted.insert(Sorted::new(&rows, window, &db.join_memory)?);
        left = others;
        let these: Vec<usize> = these;
        for index in these {
            results[index] = sorted.results(&windowed.calls[index], &mut memory)?;
        }
    }
    let (first_set, first_column) = (results.len(), results.len() + windowed.sets.len());
    // Nobody should rely on an order without `ORDER BY`, but this one is the easiest to read.
    let places = sorted.as_ref().map(|sorted| &sorted.places[..]);
    for place in 0..rows.len() {
        let row = places.map_or(place, |places| places[place]);
        let sets = windowed.sets.iter().map(|call| {
            let args: Vec<_> = call.args.iter().map(|index| &rows[row][*index]).collect();
            Items::of(call.function, &args)
        });
        let sets = sets.collect::<Result<Vec<_>, _>>()?;
        let count = sets.iter().map(Items::len).max().unwrap_or(1);
        let (count, is_empty) = match count {
            0 if windowed.keeps_all => (1, true),
            count => (count, false),
        };
        for item in 0..count {
            check_series(item)?;
            let column = |index: usize| match index {
                _ if index >= first_column => rows[row][index - first_column].clone(),
                _ if index >= first_set && is_empty => Value::Null,
                _ if index >= first_set => sets[index - first_set].get(item),
                _ => results[index][row].clone(),
            };
            if part.add(&column)?.is_full() {
                return Ok(part.finish());
            }
        }
    }
    Ok(part.finish())
}

/// The rows in the order of a window.
struct Sorted<'a> {
    rows: &'a [Values],
    order: &'a [WindowOrder<usize>],
    /// The places of the rows, sorted.
    places: Vec<usize>,
    /// Where the partitions are in `places`.
    partitions: Vec<Range<usize>>,
    _memory: Reserved,
}

impl<'a> Sorted<'a> {
    fn new(rows: &'a [Values], window: &'a Window<usize>, meter: &Meter) -> Result<Self, SqlError> {
        // Sorting needs up to half as much again, and a function some more numbers for each row, see [`Peers`].
        let mut memory = meter.reserve(rows.len() * 6 * size_of::<usize>())?;
        let mut places: Vec<_> = (0..rows.len()).collect();
        let by_partition = |a: &usize, b: &usize| {
            let mut columns = window.partition.iter();
            let differ = columns.find_map(|column| {
                let compared = compare(&rows[*a][*column], &rows[*b][*column], false, false);
                compared.is_ne().then_some(compared)
            });
            differ.unwrap_or(Ordering::Equal)
        };
        places.sort_by(|a, b| {
            by_partition(a, b).then_with(|| compare_by(&window.order, &rows[*a], &rows[*b]))
        });
        let mut partitions = Vec::new();
        let mut start = 0;
        for chunk in places.chunk_by(|a, b| by_partition(a, b).is_eq()) {
            partitions.push(start..start + chunk.len());
            start += chunk.len();
        }
        memory.grow(2 * partitions.len() * size_of::<Range<usize>>())?;
        Ok(Self {
            rows,
            order: &window.order,
            places,
            partitions,
            _memory: memory,
        })
    }

    /// Computes a function for every row, in their order before they were sorted.
    fn results(&self, call: &WindowCall<usize>, memory: &mut Reserved) -> Result<Values, SqlError> {
        let size = |value: &Value| size_of_values(std::slice::from_ref(value));
        let least = size(&Value::Null);
        memory.grow(self.rows.len() * size_of::<Value>())?;
        let mut results = vec![Value::Null; self.rows.len()];
        let Some(first) = self.rows.first() else {
            return Ok(results);
        };
        // This is the same for every row.
        let frame = Distances::of(&call.window.frame, first)?;
        let mut steps = Steps::new();
        for range in &self.partitions {
            let places = &self.places[range.clone()];
            let partition = Partition::new(self.rows, places, self.order);
            partition.compute(call, &frame, |place, value| {
                steps.next()?;
                memory.grow(size(&value) - least)?;
                results[places[place]] = value;
                Ok(())
            })?;
        }
        Ok(results)
    }
}

fn compare_by(order: &[WindowOrder<usize>], a: &[Value], b: &[Value]) -> Ordering {
    let differ = order.iter().find_map(|o| {
        let compared = compare(&a[o.by], &b[o.by], o.descending, o.nulls_first);
        compared.is_ne().then_some(compared)
    });
    differ.unwrap_or(Ordering::Equal)
}

/// How far a frame goes.
struct Distances {
    units: Units,
    start: Bound<Value>,
    end: Bound<Value>,
}

impl Distances {
    /// Takes them from the columns of a row.
    fn of(frame: &Frame<usize>, row: &[Value]) -> Result<Self, SqlError> {
        let distance = |bound: &Bound<usize>, what: &str| {
            let distance = |column: &usize| match &row[*column] {
                Value::Null => {
                    let message = format!("frame {what} offset must not be null");
                    Err(SqlError::new(code::NULL_NOT_ALLOWED, message))
                }
                n => {
                    let is_negative = match n {
                        Value::Numeric(n) => n.sign() == Sign::Minus,
                        Value::Interval(span) => *span < Interval::default(),
                        n => matches!(n, Value::Int(n) if *n < 0),
                    };
                    if is_negative {
                        let message = format!("frame {what} offset must not be negative");
                        return Err(SqlError::new(code::INVALID_FRAME, message));
                    }
                    Ok(n.clone())
                }
            };
            Ok::<_, SqlError>(match bound {
                Bound::First => Bound::First,
                Bound::Preceding(column) => Bound::Preceding(distance(column)?),
                Bound::Current => Bound::Current,
                Bound::Following(column) => Bound::Following(distance(column)?),
                Bound::Last => Bound::Last,
            })
        };
        Ok(Self {
            units: frame.units,
            start: distance(&frame.start, "starting")?,
            end: distance(&frame.end, "ending")?,
        })
    }
}

/// The rows of a partition, in the order of the window.
struct Partition<'a> {
    rows: &'a [Values],
    places: &'a [usize],
    order: &'a [WindowOrder<usize>],
}

impl<'a> Partition<'a> {
    fn new(rows: &'a [Values], places: &'a [usize], order: &'a [WindowOrder<usize>]) -> Self {
        Self {
            rows,
            places,
            order,
        }
    }

    fn row(&self, place: usize) -> &'a [Value] {
        &self.rows[self.places[place]]
    }

    fn compute(
        &self,
        call: &WindowCall<usize>,
        frame: &Distances,
        mut result: impl FnMut(usize, Value) -> Result<(), SqlError>,
    ) -> Result<(), SqlError> {
        let count = self.places.len();
        let arg = |place: usize, arg: usize| &self.row(place)[call.args[arg]];
        let peers = Peers::new(self);
        let int = |n: usize| Value::Int(n as i64);
        match call.function {
            WindowFunction::RowNumber => {
                for place in 0..count {
                    result(place, int(place + 1))?;
                }
            }
            WindowFunction::Rank => {
                for (place, group) in peers.group_of.iter().enumerate() {
                    result(place, int(peers.starts[*group] + 1))?;
                }
            }
            WindowFunction::DenseRank => {
                for (place, group) in peers.group_of.iter().enumerate() {
                    result(place, int(group + 1))?;
                }
            }
            WindowFunction::Ntile => {
                // As in Postgres, the first row where it isn't null decides.
                let first = (0..count).find(|place| !arg(*place, 0).is_null());
                let Some(first) = first else {
                    return Ok(());
                };
                let parts = match arg(first, 0) {
                    Value::Int(n) if *n > 0 => *n as usize,
                    _ => {
                        let message = "argument of ntile must be greater than zero";
                        return Err(SqlError::new(code::INVALID_NTILE, message));
                    }
                };
                // The first parts have one row more if the rows can't be divided evenly.
                let (size, longer) = (count / parts, count % parts);
                for place in first..count {
                    let n = place - first;
                    let part = match n.checked_sub(longer * (size + 1)) {
                        None => n / (size + 1),
                        Some(n) => longer + n / size,
                    };
                    result(place, int(part + 1))?;
                }
            }
            WindowFunction::Lag | WindowFunction::Lead => {
                for place in 0..count {
                    let away = match call.args.get(1).map(|_| arg(place, 1)) {
                        None => 1,
                        Some(Value::Int(n)) => *n,
                        Some(_) => continue,
                    };
                    let away = match call.function {
                        WindowFunction::Lag => -away,
                        _ => away,
                    };
                    let other = usize::try_from(place as i64 + away);
                    let value = match other {
                        Ok(other) if other < count => arg(other, 0),
                        _ if call.args.len() > 2 => arg(place, 2),
                        _ => continue,
                    };
                    result(place, value.clone())?;
                }
            }
            WindowFunction::FirstValue | WindowFunction::LastValue | WindowFunction::NthValue => {
                let mut before = 0..0;
                for place in 0..count {
                    let mut frame = self.frame(frame, &peers, place, &mut before)?;
                    let found = match call.function {
                        WindowFunction::FirstValue => frame.next(),
                        WindowFunction::LastValue => frame.next_back(),
                        _ => match arg(place, 1) {
                            Value::Null => None,
                            Value::Int(n) if *n > 0 => frame.nth(*n as usize - 1),
                            _ => {
                                let message = "argument of nth_value must be greater than zero";
                                return Err(SqlError::new(code::INVALID_NTH_VALUE, message));
                            }
                        },
                    };
                    if let Some(found) = found {
                        result(place, arg(found, 0).clone())?;
                    }
                }
            }
            WindowFunction::Aggregate(kind) => {
                let mut sum = Sliding::new(kind);
                let mut last: Option<(Range<usize>, Value)> = None;
                let mut before = 0..0;
                for place in 0..count {
                    let frame = self.frame(frame, &peers, place, &mut before)?;
                    if let Some((same, value)) = &last
                        && *same == frame
                    {
                        result(place, value.clone())?;
                        continue;
                    }
                    let value = |place| match call.args.is_empty() {
                        true => &Value::Bool(true),
                        false => arg(place, 0),
                    };
                    sum.move_to(&frame, value);
                    let value = sum.result(call.ty, value)?;
                    result(place, value.clone())?;
                    last = Some((frame, value));
                }
            }
        }
        Ok(())
    }

    /// The rows that the function sees for the one at `place`.
    ///
    /// `before` is where the frame of the row before it is. As in Postgres, no frame begins or ends before that. It
    /// would if a month goes back from the 30th in the evening and from the 31st in the morning, to the same day.
    fn frame(
        &self,
        frame: &Distances,
        peers: &Peers,
        place: usize,
        before: &mut Range<usize>,
    ) -> Result<Range<usize>, SqlError> {
        let count = self.places.len();
        let group = peers.group_of[place];
        let distance = |n: &Value| match n {
            Value::Int(n) => usize::try_from(*n).unwrap_or(usize::MAX),
            other => unreachable!("{other:?} is not a number of rows"),
        };
        // Where this many groups before the first row, or after the last one, begin.
        let start_of = |group: Option<usize>| match group {
            None => 0,
            Some(group) => peers.starts.get(group).copied().unwrap_or(count),
        };
        // The frame begins with the first of these that isn't before the bound, and ends before the first that is
        // after it.
        let find = |by: &Value, is_back: bool, is_end: bool| {
            let bound = Reach::new(
                &self.order[0],
                &self.row(place)[self.order[0].by],
                by,
                is_back,
            )?;
            Ok::<_, SqlError>(self.places.partition_point(|row| {
                let compared = bound.compare(&self.rows[*row][self.order[0].by]);
                compared.is_lt() || is_end && compared.is_eq()
            }))
        };
        let start = match (&frame.start, frame.units) {
            (Bound::First, _) => 0,
            (Bound::Last, _) => count,
            (Bound::Current, Units::Rows) => place,
            (Bound::Current, _) => start_of(Some(group)),
            (Bound::Preceding(n), Units::Rows) => place.saturating_sub(distance(n)),
            (Bound::Following(n), Units::Rows) => place.saturating_add(distance(n)),
            (Bound::Preceding(n), Units::Groups) => start_of(group.checked_sub(distance(n))),
            (Bound::Following(n), Units::Groups) => start_of(group.checked_add(distance(n))),
            (Bound::Preceding(n), Units::Range) => find(n, true, false)?,
            (Bound::Following(n), Units::Range) => find(n, false, false)?,
        };
        let end = match (&frame.end, frame.units) {
            (Bound::First, _) => 0,
            (Bound::Last, _) => count,
            (Bound::Current, Units::Rows) => place + 1,
            (Bound::Current, _) => start_of(Some(group + 1)),
            (Bound::Preceding(n), Units::Rows) => (place + 1).saturating_sub(distance(n)),
            (Bound::Following(n), Units::Rows) => (place + 1).saturating_add(distance(n)),
            (Bound::Preceding(n), Units::Groups) => start_of((group + 1).checked_sub(distance(n))),
            (Bound::Following(n), Units::Groups) => {
                start_of(Some((group + 1).saturating_add(distance(n))))
            }
            (Bound::Preceding(n), Units::Range) => find(n, true, true)?,
            (Bound::Following(n), Units::Range) => find(n, false, true)?,
        };
        *before = before.start.max(start)..before.end.max(end.min(count));
        Ok(before.start.min(before.end)..before.end)
    }
}

/// Which rows of a partition are the same for the order of the window.
struct Peers {
    /// The first row of each group of them.
    starts: Vec<usize>,
    /// The group of each row.
    group_of: Vec<usize>,
}

impl Peers {
    fn new(partition: &Partition) -> Self {
        let mut starts = Vec::new();
        let mut group_of = Vec::with_capacity(partition.places.len());
        for place in 0..partition.places.len() {
            let is_new = place == 0 || {
                let (before, this) = (partition.row(place - 1), partition.row(place));
                compare_by(partition.order, before, this).is_ne()
            };
            if is_new {
                starts.push(place);
            }
            group_of.push(starts.len() - 1);
        }
        Self { starts, group_of }
    }
}

/// The first moment that Postgres knows, in the year 4714 BC.
const FIRST_OF_POSTGRES: i64 = -210_866_803_200_000_000;

/// The value that is some distance away from the one of the current row, for `RANGE`.
struct Reach<'a> {
    order: &'a WindowOrder<usize>,
    bound: ReachBound,
}

enum ReachBound {
    /// Nothing is any distance away from null, so only other nulls are the same.
    Null,
    /// Wider than what it is compared with, so that it can't overflow.
    Int(i128),
    Numeric(BigDecimal),
}

impl<'a> Reach<'a> {
    fn new(
        order: &'a WindowOrder<usize>,
        from: &Value,
        by: &Value,
        is_back: bool,
    ) -> Result<Self, SqlError> {
        let is_less = is_back != order.descending;
        let bound = match (from, by) {
            (Value::Null, _) => ReachBound::Null,
            (Value::Int(from), Value::Int(by)) => {
                let (from, by) = (i128::from(*from), i128::from(*by));
                ReachBound::Int(if is_less { from - by } else { from + by })
            }
            (Value::Numeric(from), Value::Numeric(by)) => {
                ReachBound::Numeric(if is_less { from - by } else { from + by })
            }
            // It stays where it is.
            (from, Value::Interval(_)) if from.infinite().is_some() => {
                ReachBound::Int(moment_micros(from).into())
            }
            (from, Value::Interval(by)) => {
                let from = moment_micros(from);
                let by = if is_less { by.negated() } else { Some(*by) };
                // No value is before the year 1, but a bound can be.
                let moved = by.and_then(|by| shifted(from, by));
                let moved = moved.filter(|moved| *moved >= FIRST_OF_POSTGRES);
                let moved = moved.ok_or_else(|| time_out_of_range(Type::Timestamp))?;
                ReachBound::Int(moved.into())
            }
            other => unreachable!("{other:?} are not numbers"),
        };
        Ok(Self { order, bound })
    }

    /// Whether a value goes before the bound, in the order of the window.
    fn compare(&self, value: &Value) -> Ordering {
        let of_null = match self.order.nulls_first {
            true => Ordering::Less,
            false => Ordering::Greater,
        };
        let compared = match (value, &self.bound) {
            (Value::Null, ReachBound::Null) => return Ordering::Equal,
            (Value::Null, _) => return of_null,
            (_, ReachBound::Null) => return of_null.reverse(),
            (Value::Int(n), ReachBound::Int(bound)) => i128::from(*n).cmp(bound),
            (Value::Numeric(n), ReachBound::Numeric(bound)) => n.cmp(bound),
            (value, ReachBound::Int(bound)) => i128::from(moment_micros(value)).cmp(bound),
            other => unreachable!("{:?} is not a number of that type", other.0),
        };
        match self.order.descending {
            true => compared.reverse(),
            false => compared,
        }
    }
}

/// The time of a value, for windows with a distance in time.
fn moment_micros(value: &Value) -> i64 {
    match value {
        Value::Timestamp(t) | Value::Timestamptz(t) => *t,
        Value::Date(i32::MAX) => i64::MAX,
        Value::Date(i32::MIN) => i64::MIN,
        Value::Date(day) => i64::from(*day) * MICROS_PER_DAY,
        other => unreachable!("{other:?} is not a moment"),
    }
}

fn float(value: &Value) -> Option<f64> {
    match value {
        Value::Real(n) => Some(n.0.into()),
        Value::Double(n) => Some(n.0),
        _ => None,
    }
}

/// An aggregate function of a frame that only moves forward.
struct Sliding {
    kind: AggregateKind,
    /// The rows that are in it now.
    rows: Range<usize>,
    /// How many of their values are not null.
    count: usize,
    integer: i128,
    numeric: BigDecimal,
    /// How many values have so many decimal places. The sum has as many as the longest of them.
    scales: BTreeMap<i64, usize>,
    interval: interval::Sum,
    float: FloatSum,
    /// Whether numbers were taken out of `float`. What is left can't be computed from the sum, which was rounded.
    must_add_again: bool,
    /// For the smallest or largest value: the rows that can still have it, the best one first.
    best: VecDeque<usize>,
}

impl Sliding {
    fn new(kind: AggregateKind) -> Self {
        Self {
            kind,
            rows: 0..0,
            count: 0,
            integer: 0,
            numeric: BigDecimal::default(),
            scales: BTreeMap::new(),
            interval: interval::Sum::default(),
            float: FloatSum::EMPTY,
            must_add_again: false,
            best: VecDeque::new(),
        }
    }

    fn move_to<'v>(&mut self, frame: &Range<usize>, value: impl Fn(usize) -> &'v Value) {
        while self.rows.start < frame.start {
            // What is in neither frame doesn't have to be added.
            if self.rows.is_empty() {
                self.rows = frame.start..frame.start;
                break;
            }
            self.remove(self.rows.start, value(self.rows.start));
            self.rows.start += 1;
        }
        while self.rows.end < frame.end {
            self.add(self.rows.end, &value);
            self.rows.end += 1;
        }
        if std::mem::take(&mut self.must_add_again) {
            let floats = self.rows.clone().filter_map(|row| float(value(row)));
            self.float = FloatSum::EMPTY;
            floats.for_each(|n| self.float.add(n));
        }
    }

    fn add<'v>(&mut self, row: usize, value: &impl Fn(usize) -> &'v Value) {
        let new = value(row);
        if new.is_null() {
            return;
        }
        self.count += 1;
        match (self.kind, new) {
            (AggregateKind::Count, _) => {}
            (AggregateKind::Min | AggregateKind::Max, _) => {
                let better = match self.kind {
                    AggregateKind::Min => Ordering::Less,
                    _ => Ordering::Greater,
                };
                while let Some(last) = self.best.back()
                    && new.order(value(*last)) == better
                {
                    self.best.pop_back();
                }
                self.best.push_back(row);
            }
            (_, Value::Int(n)) => self.integer += i128::from(*n),
            (_, Value::Interval(span)) => self.interval.add(*span),
            (_, Value::Real(_) | Value::Double(_)) => {
                self.float.add(float(new).expect("it is one"));
            }
            (_, Value::Numeric(n)) => {
                self.numeric += n;
                *self.scales.entry(n.fractional_digit_count()).or_default() += 1;
            }
            (kind, value) => unreachable!("{kind:?} of {value:?}"),
        }
    }

    fn remove(&mut self, row: usize, value: &Value) {
        if value.is_null() {
            return;
        }
        self.count -= 1;
        match (self.kind, value) {
            (AggregateKind::Count, _) => {}
            (AggregateKind::Min | AggregateKind::Max, _) => {
                if self.best.front() == Some(&row) {
                    self.best.pop_front();
                }
            }
            (_, Value::Int(n)) => self.integer -= i128::from(*n),
            (_, Value::Interval(span)) => self.interval.remove(*span),
            (_, Value::Real(_) | Value::Double(_)) => self.must_add_again = true,
            (_, Value::Numeric(n)) => {
                self.numeric -= n;
                if let btree_map::Entry::Occupied(mut e) =
                    self.scales.entry(n.fractional_digit_count())
                {
                    *e.get_mut() -= 1;
                    if *e.get() == 0 {
                        e.remove();
                    }
                }
            }
            (kind, value) => unreachable!("{kind:?} of {value:?}"),
        }
    }

    fn result<'v>(&self, ty: Type, value: impl Fn(usize) -> &'v Value) -> Result<Value, SqlError> {
        let sum = || {
            let scale = self.scales.last_key_value().map_or(0, |(scale, _)| *scale);
            check_numeric(self.numeric.with_scale(scale))
        };
        Ok(match self.kind {
            AggregateKind::Count => Value::Int(self.count as i64),
            AggregateKind::List => unreachable!("it isn't one with OVER"),
            _ if self.count == 0 => Value::Null,
            AggregateKind::Sum if ty == Type::Int8 => {
                let sum = i64::try_from(self.integer);
                Value::Int(sum.map_err(|_| out_of_range(Type::Int8))?)
            }
            AggregateKind::Sum | AggregateKind::Avg if ty.is_float() => {
                let count = (self.kind == AggregateKind::Avg).then_some(self.count as u64);
                self.float.total(count, ty)?
            }
            AggregateKind::Sum | AggregateKind::Avg if ty == Type::Interval => {
                let count = (self.kind == AggregateKind::Avg).then_some(self.count as u64);
                self.interval.result(count)?
            }
            AggregateKind::Sum => Value::Numeric(sum()?),
            AggregateKind::Avg => {
                Value::Numeric(divide(&sum()?, &BigDecimal::from(self.count as u64)))
            }
            AggregateKind::Min | AggregateKind::Max => {
                let best = self.best.front().map(|row| value(*row).clone());
                best.unwrap_or(Value::Null)
            }
        })
    }
}
