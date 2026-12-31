//! Reads the rows of several shards in one order, that of the result.
//!
//! Otherwise every shard has to read as many rows as the whole result needs. With `OFFSET`, that is also all that it leaves
//! out. So [`skip`] counts those here without looking at more than their keys, and the query begins after the last one of
//! them. And [`read`] stops when it has enough rows from all shards together.

use super::*;
use crate::state::{Entries, PastRows};

/// With fewer to leave out, the usual way takes no longer.
const LEAST: usize = if cfg!(test) { 3 } else { 200 };
/// Other clients can have the shards after this time.
const ONCE: Duration = Duration::from_micros(200);
/// How often in a row a shard can be busy before the rest is done in the usual way.
const MAX_BUSY: usize = 20;
/// After that many times, it waits a moment.
const MAX_YIELDS: usize = 4;

/// The rows of one shard, of which one is the next.
struct Source<'a> {
    rows: Rows<'a>,
    /// The key of that row, or of its entry in the index.
    key: Vec<u8>,
    /// Whether that row is one of the result.
    counts: bool,
    /// Why its values can't be computed. That only matters if the row is left out, because it can also be one after the page.
    error: Option<SqlError>,
}

/// How far [`Counted::pass`] has come.
struct Passed {
    count: usize,
    /// The key of the last row that it has looked at, if there was one.
    last: Option<Vec<u8>>,
    /// Whether there are no more rows.
    is_over: bool,
}

enum Rows<'a> {
    OfTable(PastRows<'a>),
    OfIndex(Entries<'a>),
}

enum Step {
    Row,
    End,
    /// The values of the next entry were cut off, so they don't say what its place in the order is.
    Cut,
}

/// What says whether a row counts.
struct Counted<'s> {
    table: &'s Table,
    filter: Option<&'s Expr>,
    /// What can fail in the result. A row that is left out must not hide an error.
    fallible: Vec<&'s Expr>,
    /// The columns that these need.
    reads: Vec<bool>,
    values: Vec<Value>,
    covering: Option<Covering>,
}

/// Whether it is worth it for this query of one table.
pub(super) fn is_worth_it(select: &Select, offset: usize) -> bool {
    offset >= LEAST
        && select.grouping.is_none()
        && select.distinct_on == 0
        && !select.of_rows().iter().any(|e| e.has(Expr::is_random))
        && matches!(&select.tables[..], [Relation::Table(table)] if has_one_order(select, table))
}

/// Whether no two rows are the same in the order of the result. Otherwise a page could show some that another one has too.
fn has_one_order(select: &Select, table: &Table) -> bool {
    let is_sorted_by = |column: &usize| {
        select.order.iter().any(|order| {
            let by = match &order.by {
                SortKey::Output(index) => &select.output[*index],
                SortKey::Expr(e) => e,
            };
            matches!(by, Expr::Column(index) if index == column)
        })
    };
    !table.shows_time && !table.key.is_empty() && table.key.iter().all(is_sorted_by)
}

/// Goes past up to `offset` rows as they are at a time, and changes the scans to go on after them. Returns how many there
/// were, or `None` if the scans are as before.
pub(super) fn skip(
    db: &Database,
    select: &Select,
    scans: &mut [(ShardId, Arc<Scan>)],
    offset: usize,
    at: Time,
) -> Result<Option<usize>, SqlError> {
    let Some((access, direction)) = common_access(scans) else {
        return Ok(None);
    };
    let Relation::Table(table) = &select.tables[0] else {
        return Ok(None);
    };
    let Some((index, mut range)) = place_of_access(&access) else {
        return Ok(None);
    };
    let Some(mut counted) = Counted::new(table, select, index) else {
        return Ok(None);
    };
    let shards = scans.iter().map(|(shard, _)| *shard);
    let shards: Vec<_> = shards.map(|shard| (shard, Scope::Snapshot(at))).collect();
    let (mut skipped, mut busy, mut has_begun) = (0, 0, false);
    while skipped < offset {
        interrupt::check()?;
        let (_, scan) = &scans[0];
        let found = db.ledger.look_at_all(&shards, |states| {
            let mut sources = Vec::with_capacity(states.len());
            for (state, _) in states {
                scan.check(state)?;
                match Rows::of(state, table, index, &range, direction, at)? {
                    Some(rows) => sources.push(rows),
                    None => return Ok(None),
                }
            }
            counted.pass(sources, offset - skipped, direction)
        });
        match found {
            Ok(found) => {
                let Some(passed) = found? else { break };
                (busy, has_begun) = (0, true);
                skipped += passed.count;
                if let Some(last) = passed.last {
                    range = range.beyond(&last, direction);
                }
                if passed.is_over {
                    break;
                }
            }
            Err(CantLook::Ever) => break,
            Err(CantLook::Now) if busy == MAX_BUSY => break,
            Err(CantLook::Now) => {
                busy += 1;
                match busy > MAX_YIELDS {
                    true => std::thread::sleep(ONCE / 2),
                    false => std::thread::yield_now(),
                }
            }
        }
    }
    if !has_begun {
        return Ok(None);
    }
    for (_, scan) in scans {
        let scan = Arc::make_mut(scan);
        scan.needed = scan.needed.map(|needed| needed.saturating_sub(skipped));
        scan.needs_index = index.is_some();
        match &mut scan.accesses[0] {
            Access::Rows { range: old, .. } | Access::Index { range: old, .. } => {
                old.clone_from(&range);
            }
            everything => {
                *everything = Access::Rows {
                    place: None,
                    range: range.clone(),
                };
            }
        }
    }
    Ok(Some(skipped))
}

/// Where all of these scans look, if that is the same place on each shard, and the rows there have the order of the result.
fn common_access(scans: &[(ShardId, Arc<Scan>)]) -> Option<(Access, Direction)> {
    let (_, first) = scans.first()?;
    let [access] = &first.accesses[..] else {
        return None;
    };
    let is_same = |(_, scan): &(ShardId, Arc<Scan>)| {
        scan.accesses == first.accesses && scan.hidden.is_empty()
    };
    let direction = first.direction.filter(|_| scans.iter().all(is_same))?;
    Some((access.clone(), direction))
}

impl<'a> Rows<'a> {
    /// `None` if this shard can't be read in this way.
    fn of(
        state: &'a State,
        table: &Table,
        index: Option<TableNumber>,
        range: &RowRange,
        direction: Direction,
        at: Time,
    ) -> Result<Option<Self>, SqlError> {
        if !state.has_rows_at(at) {
            return Ok(None);
        }
        let Some(index) = index else {
            let rows = state.rows_at(table.number, at, range, direction)?;
            return Ok(Some(Self::OfTable(rows)));
        };
        if !state.is_same_since(at) || state.usable(index, at) != Usable::Yes {
            return Ok(None);
        }
        let entries = state.entries_now(index, range, direction)?;
        Ok(Some(Self::OfIndex(entries)))
    }
}

impl<'s> Counted<'s> {
    /// `None` if the entries of the index don't have all that this needs.
    fn new(table: &'s Table, select: &'s Select, index: Option<TableNumber>) -> Option<Self> {
        let filter = select.filter.as_ref();
        let fallible: Vec<_> = select.of_result().filter(|e| !e.cannot_fail()).collect();
        let mut reads = vec![false; table.columns.len()];
        for column in filter.iter().chain(&fallible).flat_map(|e| e.columns()) {
            *reads.get_mut(column)? = true;
        }
        table.mark_needed(&mut reads);
        let covering = match index.filter(|_| filter.is_some() || !fallible.is_empty()) {
            Some(index) => {
                let needed = Select {
                    filter: select.filter.clone(),
                    output: fallible.iter().copied().cloned().collect(),
                    ..Select::nothing()
                };
                Some(Covering::new(table, &needed, index)?)
            }
            None => None,
        };
        Some(Self {
            table,
            filter,
            fallible,
            values: vec![Value::Null; reads.len()],
            reads,
            covering,
        })
    }

    /// Goes past `most` rows of the result, or as many as there is time for. Returns `None` if the entries of the index
    /// don't say what the order is.
    fn pass(
        &mut self,
        rows: Vec<Rows>,
        most: usize,
        direction: Direction,
    ) -> Result<Option<Passed>, SqlError> {
        let pace = Pace::time(ONCE);
        let mut sources = Vec::with_capacity(rows.len());
        for rows in rows {
            let mut source = Source {
                rows,
                key: Vec::new(),
                counts: false,
                error: None,
            };
            match self.go_on(&mut source)? {
                Step::Row => sources.push(source),
                Step::End => {}
                Step::Cut => return Ok(None),
            }
        }
        let mut passed = Passed {
            count: 0,
            last: None,
            is_over: false,
        };
        while passed.count < most {
            let keys = sources.iter().map(|source| &source.key[..]);
            let Some(next) = first_of(keys, direction) else {
                passed.is_over = true;
                break;
            };
            let source = &mut sources[next];
            if let Some(e) = source.error.take() {
                return Err(e);
            }
            passed.count += usize::from(source.counts);
            // The source needs room for its next key.
            std::mem::swap(passed.last.get_or_insert_default(), &mut source.key);
            match self.go_on(source)? {
                Step::Row => {}
                Step::End => drop(sources.swap_remove(next)),
                // What comes before it is right. The next time, it is the first one.
                Step::Cut => break,
            }
            if pace.is_over() {
                break;
            }
        }
        Ok(Some(passed))
    }

    /// Goes to the next row of a shard.
    fn go_on(&mut self, source: &mut Source) -> Result<Step, SqlError> {
        source.key.clear();
        match &mut source.rows {
            Rows::OfTable(rows) => {
                let Some(found) = rows.next()? else {
                    return Ok(Step::End);
                };
                source.key.extend_from_slice(found.key);
                source.counts = match found.row {
                    None => false,
                    Some(_) if self.filter.is_none() && self.fallible.is_empty() => true,
                    Some((_, row)) => {
                        self.table
                            .decode_columns(row, &self.reads, &mut self.values)
                            .ok_or_else(|| unreadable("a row", self.table))?;
                        is_in_result(
                            self.filter,
                            &self.fallible,
                            &&self.values[..],
                            &mut source.error,
                        )?
                    }
                };
            }
            Rows::OfIndex(entries) => {
                let Some(found) = entries.next()? else {
                    return Ok(Step::End);
                };
                if found.is_cut {
                    return Ok(Step::Cut);
                }
                source.key.extend_from_slice(found.entry);
                source.counts = match &mut self.covering {
                    Some(covering) => {
                        let row = covering.read(found.entry);
                        let row = row.ok_or_else(|| unreadable("an index entry", self.table))?;
                        is_in_result(self.filter, &self.fallible, &row, &mut source.error)?
                    }
                    None => true,
                };
            }
        }
        Ok(Step::Row)
    }
}

/// Whether the filter holds for a row. If so, this also computes what can fail, and keeps the error if it does.
fn is_in_result(
    filter: Option<&Expr>,
    fallible: &[&Expr],
    row: Row,
    error: &mut Option<SqlError>,
) -> Result<bool, SqlError> {
    if let Some(filter) = filter
        && !filter.holds(row)?
    {
        return Ok(false);
    }
    *error = fallible.iter().find_map(|e| e.look(row).err());
    Ok(true)
}

/// What [`read`] reads from one shard.
struct Next<'a> {
    state: &'a State,
    scan: &'a Scan,
    rows: Rows<'a>,
    /// The key of the next row, or its entry in the index.
    key: Vec<u8>,
    /// The key of the row that belongs to the entry.
    row_key: Vec<u8>,
    /// The row itself, if there is no index.
    row: Vec<u8>,
    posted_at: Option<Time>,
}

impl Next<'_> {
    /// Goes to the next row. There can be many keys without one, so this can take too long too.
    fn go_on(&mut self, pace: &Pace) -> Result<Step, SqlError> {
        self.key.clear();
        match &mut self.rows {
            Rows::OfTable(rows) => loop {
                let Some(found) = rows.next()? else {
                    return Ok(Step::End);
                };
                let Some((posted_at, row)) = found.row else {
                    if pace.is_over() {
                        return Err(took_too_long());
                    }
                    continue;
                };
                self.key.extend_from_slice(found.key);
                self.row.clear();
                self.row.extend_from_slice(row);
                self.posted_at = Some(posted_at);
                return Ok(Step::Row);
            },
            Rows::OfIndex(entries) => {
                let Some(found) = entries.next()? else {
                    return Ok(Step::End);
                };
                if found.is_cut {
                    return Ok(Step::Cut);
                }
                self.key.extend_from_slice(found.entry);
                self.row_key.clear();
                self.row_key.extend_from_slice(found.row_key);
                Ok(Step::Row)
            }
        }
    }

    fn is_hidden(&self) -> bool {
        let key = match &self.rows {
            Rows::OfTable(_) => &self.key,
            Rows::OfIndex(_) => &self.row_key,
        };
        !self.scan.hidden.is_empty() && self.scan.hidden.contains(&key[..])
    }

    fn add_to(
        &self,
        part: &mut Part<Arc<Select>>,
        covering: Option<&mut Covering>,
    ) -> Result<Progress, SqlError> {
        let table = self.scan.table();
        match (&self.rows, covering) {
            (Rows::OfTable(_), _) => part.add_stored(table, &self.row, self.posted_at),
            (Rows::OfIndex(_), Some(covering)) => {
                let row = covering.read(&self.key);
                part.add(&row.ok_or_else(|| unreadable("an index entry", table))?)
            }
            (Rows::OfIndex(_), None) => {
                let add = |at, row: &[u8]| part.add_stored(table, row, Some(at));
                let added = (self.state).look_at_row(table.number, &self.row_key, add)?;
                added.unwrap_or(Ok(Progress::More))
            }
        }
    }
}

/// Reads the first rows of the result from these shards, each as of its time. Returns `None` if that isn't possible, and an
/// error if it takes too long.
pub(super) fn read(
    shards: &[(&Arc<Scan>, &State, Time)],
    pace: &Pace,
) -> Result<Option<PartResult>, SqlError> {
    let [(first, ..), _, ..] = shards else {
        return Ok(None);
    };
    let ([access], Some(direction)) = (&first.accesses[..], first.direction) else {
        return Ok(None);
    };
    let is_same = |(scan, ..): &(&Arc<Scan>, &State, Time)| scan.accesses == first.accesses;
    if first.needed.is_none()
        || first.select.grouping.is_some()
        || first.select.distinct_on > 0
        || !shards.iter().all(is_same)
    {
        return Ok(None);
    }
    let Some((index, range)) = place_of_access(access) else {
        return Ok(None);
    };
    let table = first.table();
    let mut part = first.new_part()?;
    part.is_ordered = true;
    let mut sources = Vec::with_capacity(shards.len());
    for (scan, state, at) in shards {
        scan.check(state)?;
        part.has_new_index |= state.has_other_indexes(table.number, &table.indexes);
        let Some(rows) = Rows::of(state, table, index, &range, direction, *at)? else {
            return Ok(None);
        };
        let mut source = Next {
            state,
            scan,
            rows,
            key: Vec::new(),
            row_key: Vec::new(),
            row: Vec::new(),
            posted_at: None,
        };
        match source.go_on(pace)? {
            Step::Row => sources.push(source),
            Step::End => {}
            Step::Cut => return Ok(None),
        }
    }
    let mut covering = index.and_then(|index| Covering::new(table, &first.select, index));
    while let Some(next) = first_of(sources.iter().map(|source| &source.key[..]), direction) {
        let source = &mut sources[next];
        if !source.is_hidden() && source.add_to(&mut part, covering.as_mut())?.is_full() {
            break;
        }
        if pace.is_over_after(source.key.len() + source.row.len()) {
            return Err(took_too_long());
        }
        match source.go_on(pace)? {
            Step::Row => {}
            Step::End => drop(sources.swap_remove(next)),
            Step::Cut => return Ok(None),
        }
    }
    Ok(Some(part.finish()))
}

/// The number of the first one of these keys.
fn first_of<'a>(keys: impl Iterator<Item = &'a [u8]>, direction: Direction) -> Option<usize> {
    let keys = keys.enumerate();
    let first = match direction {
        Direction::Ascending => keys.min_by(|(_, a), (_, b)| a.cmp(b)),
        Direction::Descending => keys.max_by(|(_, a), (_, b)| a.cmp(b)),
    };
    first.map(|(number, _)| number)
}

/// The index and the range where an access finds many rows.
fn place_of_access(access: &Access) -> Option<(Option<TableNumber>, RowRange)> {
    match access {
        Access::Everything => Some((None, RowRange::default())),
        Access::Rows { range, .. } => Some((None, range.clone())),
        Access::Index { index, range, .. } => Some((Some(*index), range.clone())),
        Access::Row(_) => None,
    }
}

fn unreadable(what: &str, table: &Table) -> SqlError {
    let message = format!("{what} of \"{}\" can't be read", table.name);
    SqlError::new(code::CORRUPT, message)
}
