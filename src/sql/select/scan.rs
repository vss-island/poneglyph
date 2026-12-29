//! A shard's part of a SELECT on its way through the shard.

use super::*;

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
#[derive(Debug, Serialize, Deserialize)]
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
}

/// Scans for the simulation, which doesn't speak SQL. They return all columns.
#[cfg(test)]
impl Scan {
    fn all_columns(table: Arc<Table>, access: Access, at: ReadAt) -> Self {
        let output = (0..table.columns.len()).map(Expr::Column);
        let select = Select {
            output: output.collect(),
            tables: vec![Relation::Table(table)],
            joined: None,
            filter: None,
            grouping: None,
            having: None,
            columns: Vec::new(),
            order: Vec::new(),
            limit: None,
            offset: None,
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
    /// The same for one row.
    #[cfg(test)]
    pub fn of_row(self, key: RowKey) -> Self {
        let accesses = vec![Access::Row(key)];
        Self { accesses, ..self }
    }

    pub fn scope(&self) -> Scope {
        match (self.at, self.accesses.as_slice()) {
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
    /// The access that is being read, and how far.
    access: usize,
    seen: Seen,
}

/// How far a scan has come in one access.
#[derive(Clone)]
enum Seen {
    Nothing,
    /// Up to the one with this key.
    Rows(Arc<[u8]>),
}

enum Step {
    /// The access has nothing more.
    Done,
    /// More rows can't change the result.
    Full,
    Pause(Seen),
}

impl Running {
    pub fn new(scan: Arc<Scan>) -> Self {
        Self {
            scan,
            part: None,
            access: 0,
            seen: Seen::Nothing,
        }
    }

    /// Runs on a shard's thread. Returns `None` if it has to pause. Then it must be called again.
    pub fn run(&mut self, state: &State, pace: &Pace) -> Option<Result<PartResult, SqlError>> {
        let whole = Pace::to_the_end();
        let pace = if self.scan.is_whole { &whole } else { pace };
        let time = match self.scan.at {
            ReadAt::AsOf(time) => time,
            ReadAt::Latest => state.latest_time(match self.scan.accesses.as_slice() {
                [Access::Row(key)] => Some(key),
                _ => None,
            }),
        };
        match self.step(state, time, pace) {
            Ok(false) => match self.scan.at {
                ReadAt::Latest => Some(Err(took_too_long())),
                ReadAt::AsOf(_) => None,
            },
            Ok(true) => self.part.take().map(|part| Ok(part.finish())),
            Err(e) => Some(Err(e)),
        }
    }

    /// Returns whether it is done.
    fn step(&mut self, state: &State, at: Time, pace: &Pace) -> Result<bool, SqlError> {
        let scan = &self.scan;
        let part = match &mut self.part {
            Some(part) => part,
            none => {
                let memory = if scan.is_limited {
                    Some(scan.memory.clone().unwrap_or_default().reserve(0)?)
                } else {
                    None
                };
                none.insert(Part::new(scan.select.clone(), scan.needed, memory))
            }
        };
        while let Some(access) = scan.accesses.get(self.access) {
            match scan.add(state, at, access, &self.seen, part, pace)? {
                Step::Done => {
                    self.access += 1;
                    self.seen = Seen::Nothing;
                }
                Step::Full => return Ok(true),
                Step::Pause(seen) => {
                    self.seen = seen;
                    return Ok(false);
                }
            }
            if self.access < scan.accesses.len() && pace.is_over() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl Scan {
    /// Adds the rows that were in one place at a time, except for those that it has seen.
    fn add(
        &self,
        state: &State,
        at: Time,
        access: &Access,
        seen: &Seen,
        part: &mut Part<Arc<Select>>,
        pace: &Pace,
    ) -> Result<Step, SqlError> {
        let Relation::Table(table) = &self.select.tables[0] else {
            unreachable!("a shard has only ordinary tables");
        };
        let is_full = match access {
            _ if !state.has_rows_at(at) => return Err(too_old()),
            Access::Row(key) => match state.row_at(key, at)? {
                Some(row) => part
                    .add_stored(table, &row.value, Some(row.posted_at))?
                    .is_full(),
                None => false,
            },
            _ => {
                let direction = self.direction.filter(|_| self.accesses.len() == 1);
                part.is_ordered = direction.is_some();
                let direction = direction.unwrap_or(Direction::Ascending);
                let mut range = match access {
                    Access::Rows { range, .. } => range.clone(),
                    _ => RowRange::default(),
                };
                if let Seen::Rows(key) = seen {
                    range = range.beyond(key, direction);
                }
                for found in state.rows_at(table.number, at, &range, direction)? {
                    let (key, row) = found?;
                    if let Some(row) = row
                        && !self.hidden.contains(&key)
                        && part
                            .add_stored(table, &row.value, Some(row.posted_at))?
                            .is_full()
                    {
                        return Ok(Step::Full);
                    }
                    if pace.is_over() {
                        return Ok(Step::Pause(Seen::Rows(key)));
                    }
                }
                false
            }
        };
        Ok(if is_full { Step::Full } else { Step::Done })
    }
}
