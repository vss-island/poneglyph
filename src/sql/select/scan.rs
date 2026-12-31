//! A shard's part of a SELECT on its way through the shard.

use super::*;

/// How often a scan that can't pause looks whether its statement has to end.
const WHOLE_STEP: Duration = Duration::from_millis(20);

/// Which rows a [`Scan`] looks at.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) enum ReadAt {
    /// What the shard has when it runs. It can't pause, because what it has read has no time, and later
    /// rows may not fit to that.
    Latest,
    /// Leaves out what was posted after this time.
    AsOf(Time),
}

/// A shard's part of a SELECT.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Scan {
    /// From one table. The parameters are filled in.
    pub(super) select: Arc<Select>,
    /// No row is in two of them.
    pub(super) accesses: Vec<Access>,
    /// The number of rows that the whole result needs.
    pub(super) needed: Option<usize>,
    pub(super) at: ReadAt,
    /// Whether the result counts as memory of a join.
    pub(super) is_limited: bool,
    /// Where it counts. A scan from another node has none, and is limited by itself.
    #[serde(skip)]
    pub(super) memory: Option<Meter>,
    /// The direction in which the keys have to be read so that the rows come in
    /// the order of the result, or `None` if they have to be sorted.
    pub(super) direction: Option<Direction>,
    /// The keys of rows that the transaction has changed itself, so that these are out of date.
    pub(super) hidden: HashSet<Arc<[u8]>>,
    /// Must not pause, however long it takes.
    pub(super) is_whole: bool,
    /// The range leaves out rows that the filter doesn't, so without the index this would find too many.
    pub(super) needs_index: bool,
    /// Of each access, only so many rows are needed, the first ones in this direction.
    pub(super) first_of_each: Option<(usize, Direction)>,
    /// That of the statement, if it runs on this node.
    #[serde(skip)]
    pub(super) interrupt: Option<Interrupt>,
}

/// Scans for the simulation, which doesn't speak SQL. They return all columns.
#[cfg(test)]
impl Scan {
    fn all_columns(table: Arc<Table>, access: Access, at: ReadAt) -> Self {
        let output = (0..table.columns.len()).map(Expr::Column);
        let select = Select {
            with: Vec::new(),
            output: output.collect(),
            tables: vec![Relation::Table(table)],
            joined: None,
            filter: None,
            grouping: None,
            having: None,
            columns: Vec::new(),
            order: Vec::new(),
            distinct_on: 0,
            limit: None,
            offset: None,
            subqueries: Vec::new(),
            first_of_each: None,
        };
        Self {
            select: Arc::new(select),
            accesses: vec![access],
            needed: None,
            at,
            is_limited: false,
            memory: None,
            direction: None,
            hidden: HashSet::new(),
            is_whole: false,
            needs_index: false,
            first_of_each: None,
            interrupt: None,
        }
    }

    /// Reads a [`Table::of_numbers`].
    pub fn rows(
        number: crate::numbers::TableNumber,
        columns: usize,
        direction: Option<Direction>,
        at: ReadAt,
    ) -> Self {
        let table = Arc::new(Table::of_numbers(number, columns));
        Self {
            direction,
            ..Self::all_columns(table, Access::Everything, at)
        }
    }
}

impl Scan {
    /// Whether it ends with an error soon after its time is over. Otherwise it goes on until it has read everything, or one row can
    /// take long.
    pub fn can_stop(&self) -> bool {
        let mut exprs = self.select.of_result().chain(self.select.of_rows());
        // Reading a row can work out a column that it doesn't have yet.
        let mut tables = self.select.tables.iter();
        let reads_slowly = tables.any(|table| match table {
            Relation::Table(table) => {
                (table.generated()).any(|(i, g)| table.is_added_later(i) && g.value.can_take_long())
            }
            _ => false,
        });
        !self.is_whole && !reads_slowly && !exprs.any(Expr::can_take_long)
    }

    /// The same for a table that was altered so many times.
    #[cfg(test)]
    pub fn for_version(mut self, version: crate::types::Version) -> Self {
        let mut select = Select::clone(&self.select);
        for table in &mut select.tables {
            if let Relation::Table(table) = table {
                Arc::make_mut(table).version = version;
            }
        }
        self.select = Arc::new(select);
        self
    }

    /// The same by all entries of an index.
    #[cfg(test)]
    pub fn by_index(self, index: TableNumber) -> Self {
        let accesses = vec![Access::Index {
            index,
            place: None,
            range: RowRange::default(),
        }];
        Self { accesses, ..self }
    }

    /// The same for one row.
    #[cfg(test)]
    pub fn of_row(self, key: RowKey) -> Self {
        let accesses = vec![Access::Row(key)];
        Self { accesses, ..self }
    }

    pub fn scope(&self) -> Scope {
        match (self.at, self.accesses.as_slice()) {
            (ReadAt::AsOf(time), [Access::Row(key)]) => Scope::RowAt(key.clone(), time),
            (ReadAt::AsOf(time), _) => Scope::Snapshot(time),
            (ReadAt::Latest, [Access::Row(key)]) => Scope::Row(key.clone()),
            (ReadAt::Latest, _) => Scope::All,
        }
    }
}

/// A [`Scan`] on its way through a shard.
pub(crate) struct Running {
    scan: Arc<Scan>,
    /// Not there before the first step, and after the last one.
    pub(super) part: Option<Part<Arc<Select>>>,
    /// Whether it has begun to read this shard.
    has_begun: bool,
    /// Whether the part also has what was in other shards.
    has_others: bool,
    /// The access that is being read, and how far.
    access: usize,
    seen: Seen,
    /// How many rows it has found there.
    found: usize,
    /// The shard can't use the index, so this looks at everything.
    without_index: bool,
    /// Whether the values of an entry in this access were cut off, so that the order of the entries says nothing.
    is_cut: bool,
    /// Whether the entries of the index are read as they are now, because nothing is newer.
    by_entries: bool,
    /// `None` before it is known, or nothing if the rows of the entries have to be read.
    covering: Option<Option<Covering>>,
}

/// The columns that the entries of an index have.
pub(super) struct Covering {
    /// Those of the index, and then those of the primary key.
    columns: Vec<(usize, Type)>,
    of_index: usize,
    /// The values of the last entry. All other columns are null.
    pub(super) row: Vec<Value>,
}

impl Covering {
    /// Returns nothing if the rows have to be read.
    pub(super) fn new(table: &Table, select: &Select, index: TableNumber) -> Option<Self> {
        let index = table.indexes.iter().find(|i| i.number == index)?;
        // Otherwise the values of the primary key are in another form.
        table.placed_by.as_ref()?;
        let columns = index.columns.iter().chain(&table.key);
        let columns = columns.map(|i| (*i, table.columns[*i].ty));
        let whole = columns.filter(|(_, ty)| Value::is_whole_in_keys(*ty));
        let covering = Self {
            columns: whole.collect(),
            of_index: index.columns.len(),
            row: vec![Value::Null; table.columns.len()],
        };
        let is_there = |i: usize| covering.columns.iter().any(|(there, _)| *there == i);
        let is_enough = covering.columns.len() == index.columns.len() + table.key.len()
            && select.of_rows().iter().all(|e| e.has_only(&is_there));
        is_enough.then_some(covering)
    }

    pub(super) fn read(&mut self, mut entry: &[u8]) -> Option<&[Value]> {
        for (place, (column, ty)) in self.columns.iter().enumerate() {
            self.row[*column] = match place < self.of_index {
                true => take_value(&mut entry, *ty)?,
                false => Value::load_sorted(&mut entry, *ty)?,
            };
        }
        entry.is_empty().then_some(&self.row)
    }
}

/// How far a scan has come in one access.
#[derive(Clone)]
enum Seen {
    Nothing,
    /// Up to the one with this key, or up to this entry of an index.
    Rows(Arc<[u8]>),
}

enum Step {
    /// The access has nothing more.
    Done,
    /// More rows can't change the result.
    Full,
    Pause(Seen),
}

/// How many rows of one access are enough, see [`Scan::first_of_each`].
struct Limit<'a> {
    most: Option<usize>,
    found: &'a mut usize,
    /// See [`Running::is_cut`]. Then the first ones may come later.
    is_cut: &'a mut bool,
}

impl Limit<'_> {
    /// Notes how many rows there were before the last one, and are now. Returns whether that is enough.
    fn is_reached(&mut self, before: usize, now: usize) -> bool {
        let Some(most) = self.most else {
            return false;
        };
        // Without `most`, a part can also leave out some again.
        *self.found += now - before;
        *self.found >= most && !*self.is_cut
    }
}

impl Running {
    pub fn new(scan: Arc<Scan>) -> Self {
        Self {
            scan,
            part: None,
            has_begun: false,
            has_others: false,
            access: 0,
            seen: Seen::Nothing,
            found: 0,
            without_index: false,
            is_cut: false,
            by_entries: false,
            covering: None,
        }
    }

    pub fn scan(&self) -> &Arc<Scan> {
        &self.scan
    }

    /// What another node needs to begin again with this shard. That isn't possible if this also has what was in other shards,
    /// because it would be lost. Then the statement has to run again.
    pub fn begin_again(self) -> Result<Arc<Scan>, SqlError> {
        match self.has_others {
            true => Err(too_old()),
            false => Ok(self.scan),
        }
    }

    /// Runs the same query on several shards as of one moment, without a pause. The scans differ only in what they read.
    ///
    /// The rows come together at once. That is faster than a result for each shard, and what one shard has can show that
    /// the rest of another doesn't matter.
    pub fn run_all<'a>(
        shards: impl IntoIterator<Item = (&'a Arc<Scan>, &'a State, Option<Time>)>,
        pace: &Pace,
    ) -> Result<Vec<PartResult>, SqlError> {
        let shards: Vec<_> = shards.into_iter().collect();
        if let [(first, ..), _, ..] = &shards[..]
            && first.direction.is_some()
        {
            let at = |(scan, state, confirmed): &(&'a Arc<Scan>, &'a State, _)| {
                (*scan, *state, scan.time(state, *confirmed))
            };
            let shards: Vec<_> = shards.iter().map(at).collect();
            if let Some(part) = in_order::read(&shards, pace)? {
                return Ok(vec![part]);
            }
        }
        let mut parts = Vec::new();
        let mut running: Option<Self> = None;
        for (scan, state, confirmed) in shards {
            let running = match &mut running {
                Some(running) => {
                    if running.is_by_shard() {
                        parts.extend(running.part.take().map(Part::finish));
                    }
                    running.go_to(scan.clone());
                    running
                }
                none => none.insert(Self::new(scan.clone())),
            };
            if !running.step_as_of(confirmed, state, pace)? {
                return Err(took_too_long());
            }
        }
        parts.extend(running.and_then(|r| r.part).map(Part::finish));
        Ok(parts)
    }

    /// Runs on whoever looks at a shard. Returns `None` if it has to pause. Otherwise it can [go to](Self::go_to) another
    /// shard, or [end](Self::end).
    pub fn look(&mut self, state: &State, pace: &Pace) -> Option<Result<(), SqlError>> {
        match self.step_as_of(None, state, pace) {
            Ok(true) => Some(Ok(())),
            Ok(false) => None,
            Err(e) => Some(Err(e)),
        }
    }

    /// What it has found in all shards that it went to.
    pub fn end(self) -> Option<PartResult> {
        self.part.map(Part::finish)
    }

    /// Whether what it finds in several shards can't come together at once, because the first rows are only known within a
    /// shard.
    pub fn is_by_shard(&self) -> bool {
        self.scan.select.distinct_on > 0
    }

    /// Goes on with the same query in another shard.
    pub fn go_to(&mut self, scan: Arc<Scan>) {
        self.scan = scan;
        self.has_begun = false;
        if let Some(part) = &mut self.part {
            part.end_shard();
            self.has_others = true;
        }
    }

    /// Runs on a shard's thread. Returns `None` if it has to pause. Then it must be called again.
    pub fn run(&mut self, state: &State, pace: &Pace) -> Option<Result<PartResult, SqlError>> {
        self.run_as_of(None, state, pace)
    }

    /// The same for [`ReadAt::Latest`] if what is there now isn't confirmed yet, but what was there at a time is.
    pub fn run_as_of(
        &mut self,
        confirmed: Option<Time>,
        state: &State,
        pace: &Pace,
    ) -> Option<Result<PartResult, SqlError>> {
        match self.step_as_of(confirmed, state, pace) {
            Ok(false) => match self.scan.at {
                ReadAt::Latest => Some(Err(took_too_long())),
                ReadAt::AsOf(_) => None,
            },
            Ok(true) => self.part.take().map(|part| Ok(part.finish())),
            Err(e) => Some(Err(e)),
        }
    }

    /// Returns whether it is done.
    fn step_as_of(
        &mut self,
        confirmed: Option<Time>,
        state: &State,
        pace: &Pace,
    ) -> Result<bool, SqlError> {
        let time = self.scan.time(state, confirmed);
        if !self.scan.is_whole {
            return self.step(state, time, pace);
        }
        // It doesn't let anybody else do something, but each step looks whether the statement has to end.
        while !self.step(state, time, &Pace::time(WHOLE_STEP))? {}
        Ok(true)
    }

    fn step(&mut self, state: &State, at: Time, pace: &Pace) -> Result<bool, SqlError> {
        let scan = &self.scan;
        scan.check(state)?;
        let table = scan.table();
        if let (Some(_), false, Some(Access::Index { index, .. })) = (
            self.has_begun.then_some(()),
            self.without_index,
            scan.accesses.first(),
        ) && state.is_dropped(*index)
        {
            // This has paused in the middle of an index that is gone now, so it starts again without it.
            if self.has_others {
                return Err(too_old());
            }
            self.part = None;
            self.has_begun = false;
        }
        let part = match &mut self.part {
            Some(part) => part,
            none => none.insert(scan.new_part()?),
        };
        if !std::mem::replace(&mut self.has_begun, true) {
            self.access = 0;
            self.seen = Seen::Nothing;
            self.found = 0;
            self.is_cut = false;
            self.without_index = false;
            part.has_new_index |= state.has_other_indexes(table.number, &table.indexes);
            if let Some(Access::Index { index, .. }) = scan.accesses.first() {
                let usable = state.usable(*index, at);
                self.without_index = usable != Usable::Yes;
                if self.without_index && scan.needs_index {
                    return Err(too_old());
                }
                part.lacks_index |= usable == Usable::Unknown;
            }
        }
        // After a pause, something can have changed.
        self.by_entries = state.is_same_since(at)
            && !self.without_index
            && matches!(scan.accesses.first(), Some(Access::Index { .. }));
        if self.by_entries
            && self.covering.is_none()
            && let Some(Access::Index { index, .. }) = scan.accesses.first()
        {
            self.covering = Some(Covering::new(table, &scan.select, *index));
        }
        let accesses = match self.without_index {
            true => &[Access::Everything],
            false => &scan.accesses[..],
        };
        let direction = scan
            .direction
            .filter(|_| accesses.len() == 1 && !self.without_index);
        let first_of_each = scan.first_of_each.filter(|_| !self.without_index);
        let most = first_of_each.map(|(most, _)| most);
        let reads_in = direction.or(first_of_each.map(|(_, direction)| direction));
        let reads_in = reads_in.unwrap_or(Direction::Ascending);
        let mut near = match accesses.first() {
            Some(Access::Index { index, .. }) if self.by_entries => {
                let direction = reads_in;
                let rows = state.rows_near(table.number, direction);
                Some((state.entries_near(*index, direction), rows))
            }
            _ => None,
        };
        while let Some(access) = accesses.get(self.access) {
            part.is_ordered = direction.is_some() && !self.is_cut;
            let place = (access, reads_in, &self.seen);
            let mut limit = Limit {
                most,
                found: &mut self.found,
                is_cut: &mut self.is_cut,
            };
            let step = if let Some((entries, rows)) = &mut near {
                let covering = self.covering.as_mut().and_then(Option::as_mut);
                let is_last = self.access + 1 == accesses.len();
                let entries = (entries, is_last, rows);
                scan.add_entries(entries, covering, place, part, &mut limit, pace)?
            } else {
                scan.add(state, at, place, part, &mut limit, pace)?
            };
            match step {
                Step::Done => {
                    self.access += 1;
                    self.seen = Seen::Nothing;
                    self.found = 0;
                    self.is_cut = false;
                }
                Step::Full => return Ok(true),
                Step::Pause(seen) => {
                    self.seen = seen;
                    return Ok(false);
                }
            }
            if self.access < accesses.len() && pace.is_over() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl Scan {
    pub(super) fn table(&self) -> &Table {
        match &self.select.tables[0] {
            Relation::Table(table) => table,
            _ => unreachable!("a shard has only ordinary tables"),
        }
    }

    /// For the rows that it finds.
    pub(super) fn new_part(&self) -> Result<Part<Arc<Select>>, SqlError> {
        let memory = match self.is_limited {
            true => Some(self.memory.clone().unwrap_or_default().reserve(0)?),
            false => None,
        };
        Ok(Part::new(self.select.clone(), self.needed, memory))
    }

    /// Whether it may go on, and the shard still has the table.
    pub(super) fn check(&self, state: &State) -> Result<(), SqlError> {
        if let Some(interrupt) = &self.interrupt {
            interrupt.check()?;
        }
        let table = self.table();
        if state.is_dropped(table.number) || state.version(table.number) > table.version {
            return Err(SqlError::no_table(&table.name));
        }
        Ok(())
    }

    /// The time as of which it reads. `confirmed` is as in [`Running::run_as_of`].
    fn time(&self, state: &State, confirmed: Option<Time>) -> Time {
        match self.at {
            ReadAt::AsOf(time) => time,
            ReadAt::Latest => confirmed.unwrap_or_else(|| {
                state.latest_time(match self.accesses.as_slice() {
                    [Access::Row(key)] => Some(key),
                    _ => None,
                })
            }),
        }
    }

    /// Does the same as [`Self::add`] for the rows of now by the entries of an index, and from these alone if they have
    /// all that is needed. `is_last` says that there is no other place after this one.
    fn add_entries(
        &self,
        (entries, is_last, rows): (&mut NearEntries<'_>, bool, &mut NearRows<'_>),
        mut covering: Option<&mut Covering>,
        (access, direction, seen): (&Access, Direction, &Seen),
        part: &mut Part<Arc<Select>>,
        limit: &mut Limit<'_>,
        pace: &Pace,
    ) -> Result<Step, SqlError> {
        let Access::Index { range, .. } = access else {
            unreachable!("all are of the same index");
        };
        let table = self.table();
        let mut range = range.clone();
        if let Seen::Rows(entry) = seen {
            range = range.beyond(entry, direction);
        }
        entries.go_to(&range, is_last)?;
        while let Some(found) = entries.next()? {
            let mut size = found.entry.len();
            let before = part.len();
            let progress = if self.hidden.contains(found.row_key) {
                Progress::More
            } else if let Some(covering) = covering.as_mut().filter(|_| !found.is_cut) {
                let row = covering.read(found.entry).ok_or_else(|| {
                    let message = format!("an index entry of \"{}\" can't be read", table.name);
                    SqlError::new(code::CORRUPT, message)
                })?;
                part.add(&row)?
            } else {
                if found.is_cut {
                    *limit.is_cut = true;
                    part.is_ordered = false;
                }
                let add = |at, row: &[u8]| {
                    size += row.len();
                    part.add_stored(table, row, Some(at))
                };
                let added = rows.look(found.row_key, add)?;
                added.transpose()?.unwrap_or(Progress::More)
            };
            if progress.is_full() {
                return Ok(Step::Full);
            }
            if limit.is_reached(before, part.len()) {
                return Ok(Step::Done);
            }
            if pace.is_over_after(size + part.work_of_sets()) {
                return Ok(Step::Pause(Seen::Rows(found.entry.into())));
            }
        }
        Ok(Step::Done)
    }

    /// Adds the rows that were in one place at a time, except for those that it has seen.
    fn add(
        &self,
        state: &State,
        at: Time,
        (access, direction, seen): (&Access, Direction, &Seen),
        part: &mut Part<Arc<Select>>,
        limit: &mut Limit<'_>,
        pace: &Pace,
    ) -> Result<Step, SqlError> {
        let table = self.table();
        let is_full = match access {
            _ if !state.has_rows_at(at) => return Err(too_old()),
            Access::Row(key) => match state.row_at(key, at)? {
                Some(row) => part
                    .add_stored(table, &row.value, Some(row.posted_at))?
                    .is_full(),
                None => false,
            },
            Access::Index { index, range, .. } => {
                let mut range = range.clone();
                if let Seen::Rows(entry) = seen {
                    range = range.beyond(entry, direction);
                }
                for found in state.rows_by_index(*index, at, &range, direction)? {
                    let found = found?;
                    if found.is_cut {
                        *limit.is_cut = true;
                        part.is_ordered = false;
                    }
                    let size = found.row.as_ref().map_or(0, |(_, row)| row.value.len());
                    let before = part.len();
                    if let Some((key, row)) = found.row
                        && !self.hidden.contains(&key)
                        && part
                            .add_stored(table, &row.value, Some(row.posted_at))?
                            .is_full()
                    {
                        return Ok(Step::Full);
                    }
                    if limit.is_reached(before, part.len()) {
                        return Ok(Step::Done);
                    }
                    if pace.is_over_after(size + part.work_of_sets()) {
                        return Ok(Step::Pause(Seen::Rows(found.entry)));
                    }
                }
                false
            }
            _ => {
                let has_hidden = !self.hidden.is_empty();
                let mut range = match access {
                    Access::Rows { range, .. } => range.clone(),
                    _ => RowRange::default(),
                };
                if let Seen::Rows(key) = seen {
                    range = range.beyond(key, direction);
                }
                let mut rows = state.rows_at(table.number, at, &range, direction)?;
                while let Some(PastRow { key, row }) = rows.next()? {
                    let before = part.len();
                    let size = row.map_or(0, |(_, row)| row.len()) + part.work_of_sets();
                    if let Some((posted_at, row)) = row
                        && !(has_hidden && self.hidden.contains(key))
                        && part.add_stored(table, row, Some(posted_at))?.is_full()
                    {
                        return Ok(Step::Full);
                    }
                    if limit.is_reached(before, part.len()) {
                        return Ok(Step::Done);
                    }
                    if pace.is_over_after(size) {
                        return Ok(Step::Pause(Seen::Rows(key.into())));
                    }
                }
                false
            }
        };
        Ok(if is_full { Step::Full } else { Step::Done })
    }
}
