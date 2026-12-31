//! Rows that change and get deleted, on a network that loses and repeats messages.
//!
//! The rows are purses on all shards. Every transaction takes an amount out of one and puts it into
//! another, so together they always have the same. It also makes them count it, so that a change that
//! got lost can be noticed.

use super::*;
use crate::indexes::{Index, Progress, Usable, put_value};
use crate::log::{LogPosition, Replay};
use crate::looks::Look;
use crate::sql::addition::add_to;

const PURSES: u8 = 8;
const TOTAL: u64 = 1_000;
const TABLE: TableNumber = TableNumber::new(4);
/// An index of the amounts, and one of the moves and the amounts.
const INDEXES: [(TableNumber, &[u16]); 2] =
    [(TableNumber::new(5), &[0]), (TableNumber::new(6), &[1, 0])];

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Purse {
    amount: u64,
    /// How many transactions this amount has been through, together with all it was mixed with.
    moves: u64,
}

impl Purse {
    fn store(self) -> Option<Arc<[u8]>> {
        let values = [self.amount, self.moves].map(|n| Value::Int(n as i64));
        Some(encode_row(&values))
    }

    fn load(value: &[u8]) -> Self {
        Self::from_values(&decode_row(value, 2).unwrap())
    }

    fn from_values(values: &[Value]) -> Self {
        match values {
            [Value::Int(amount), Value::Int(moves)] => Self {
                // Nobody takes more than there is.
                amount: (*amount).try_into().unwrap(),
                moves: *moves as u64,
            },
            other => panic!("{other:?} is not a purse"),
        }
    }
}

impl std::iter::Sum for Purse {
    fn sum<I: Iterator<Item = Self>>(purses: I) -> Self {
        purses.fold(Self::default(), |a, b| Self {
            amount: a.amount + b.amount,
            moves: a.moves + b.moves,
        })
    }
}

fn key(n: u8) -> RowKey {
    RowKey {
        table: TABLE,
        place: RowPlace::new(n.into()),
        key: [n].into(),
    }
}

/// What a shard has now.
fn purses(state: &State) -> Purse {
    let all = RowRange::default();
    let rows = state.rows(TABLE, &all, Direction::Ascending).unwrap();
    rows.map(|row| Purse::load(&row.unwrap().1.value)).sum()
}

impl Cluster {
    /// A purse with its posting time, as a client would have read it, alone or together with others.
    fn purse(&self, n: u8, alone: bool) -> (Option<Time>, Purse) {
        let key = key(n);
        let shard = &self.shards[key.shard(self.shard_count()).0 as usize];
        let now = shard.state().latest_time(alone.then_some(&key));
        if !shard.state().has_rows_at(now) {
            return (None, Purse::default()); // Too much has changed since.
        }
        match shard.state().row_at(&key, now).unwrap() {
            Some(row) => (Some(row.posted_at), Purse::load(&row.value)),
            None => (None, Purse::default()),
        }
    }

    /// When a row was written, or `None` if it isn't there.
    fn purse_time(&self, n: u8) -> Option<Time> {
        let shard = &self.shards[key(n).shard(self.shard_count()).0 as usize];
        shard.state().row(&key(n)).unwrap().map(|row| row.posted_at)
    }

    /// Where a client can have looked for purses.
    fn random_look(&mut self) -> Look {
        let of_moves = self.rng.below(2) == 0;
        // The second index has all of the moves before the amounts.
        let limits = [self.rng.below(12), self.rng.below(12)].map(|n| n as i64 * 90);
        let entry = |n: i64| {
            let mut entry = Vec::new();
            let n = if of_moves { n / 9 } else { n };
            put_value(Some(&Value::Int(n)), &mut entry);
            entry
        };
        let ends = [self.rng.below(PURSES.into()), self.rng.below(PURSES.into())];
        let range = |[a, b]: [Vec<u8>; 2]| RowRange {
            start: a.clone().min(b.clone()),
            end: Some(a.max(b)),
        };
        match self.rng.below(5) {
            0 | 1 => Look::Row(key(ends[0] as u8)),
            2 => Look::Rows {
                table: TABLE,
                range: range(ends.map(|n| vec![n as u8])),
            },
            _ => Look::Index {
                table: TABLE,
                index: INDEXES[usize::from(of_moves)].0,
                range: range(limits.map(entry)),
            },
        }
    }

    /// With a time, the client has also read something as of then, and relies on that.
    fn move_between_purses(&mut self, since: Option<Time>) -> Option<Token> {
        let from = self.rng.below(PURSES.into()) as u8;
        let to = (from + 1 + self.rng.below(u64::from(PURSES) - 1) as u8) % PURSES;
        let alone = self.rng.below(2) == 0;
        let (from_at, mut a) = self.purse(from, alone);
        let (to_at, mut b) = self.purse(to, alone);
        from_at?;
        let is_all = self.rng.below(3) == 0;
        let amount = if is_all {
            a.amount
        } else {
            self.rng.below(a.amount + 1)
        };
        let mut steps = Steps::new();
        // Shards can work out all changes that leave the first row there.
        if !is_all && self.rng.below(2) == 0 {
            let limit = (0, amount as i64);
            let take = Step::adding(2, &[(0, -(amount as i64))], limit);
            steps.insert(StepNumber::new(0), Arc::new(take));
            // One row can get several changes.
            let part = self.rng.below(amount + 1) as i64;
            let rest = amount as i64 - part;
            steps.insert(
                StepNumber::new(1),
                Arc::new(Step::adding(2, &[(0, part)], (0, 0))),
            );
            steps.insert(
                StepNumber::new(2),
                Arc::new(Step::adding(2, &[(0, rest), (1, 1)], (0, part))),
            );
        }
        a.amount -= amount;
        b.amount += amount;
        b.moves += 1;
        if is_all {
            b.moves += a.moves;
        }
        let change = |n, expected, value| Write::ChangeRow {
            key: key(n),
            expected,
            value,
        };
        let mut writes = vec![
            change(from, from_at, if is_all { None } else { a.store() }),
            change(to, to_at, b.store()),
        ];
        if !steps.is_empty() {
            let update = |n, steps, otherwise| Write::Update {
                key: key(n),
                steps,
                otherwise,
            };
            // Whether or not the second row was there a moment ago.
            let new = Purse { amount, moves: 1 };
            writes = vec![
                update(from, vec![StepNumber::new(0)], None),
                update(
                    to,
                    vec![StepNumber::new(1), StepNumber::new(2)],
                    new.store(),
                ),
            ];
        }
        // Some rely on another purse, which others may change at the same time.
        let other = self.rng.below(PURSES.into()) as u8;
        if self.rng.below(3) == 0
            && ![from, to].contains(&other)
            && let (Some(version), _) = self.purse(other, alone)
        {
            let key = key(other);
            writes.push(Write::Unchanged { key, version });
        }
        if self.rng.below(2) == 0 {
            writes.reverse();
        }
        if let Some(since) = since {
            for shard in self.shard_count().shards() {
                let looks: Vec<_> = (0..self.rng.below(3)).map(|_| self.random_look()).collect();
                if !looks.is_empty() {
                    writes.push(Write::Reread {
                        shard,
                        since,
                        looks: looks.into(),
                    });
                }
            }
        }
        let token = self.sent.len();
        self.submit(Transaction {
            writes,
            steps,
            ..Transaction::new()
        });
        Some(token)
    }
}

/// The time that a transaction has read as of, where it has looked, and its posting time.
type Reread = (Time, Arc<[Look]>, Time);

/// Collects from a shard's log when each row was changed, and which versions transactions relied on.
#[derive(Default)]
struct History {
    held: HashMap<Attempt, Vec<LoggedWrite>>,
    changes: HashMap<RowKey, BTreeMap<Time, LoggedWrite>>,
    /// A row, its version, and the posting time of the transaction.
    relied_on: Vec<(RowKey, Time, Time)>,
    reread: Vec<Reread>,
}

impl History {
    fn add(&mut self, writes: &[LoggedWrite], at: Time) {
        for write in writes {
            match (write, write.key()) {
                (LoggedWrite::Unchanged { key, version }, _) => {
                    self.relied_on.push((key.clone(), *version, at));
                }
                (LoggedWrite::Reread { since, looks, .. }, _) => {
                    self.reread.push((*since, looks.clone(), at));
                }
                (_, Key::Row(key)) => {
                    let changes = self.changes.entry(key).or_default();
                    changes.insert(at, write.clone());
                }
                _ => {}
            }
        }
    }

    /// Returns how many versions were relied on.
    fn check(&self) -> usize {
        for (key, version, at) in &self.relied_on {
            let changes = &self.changes[key];
            assert!(
                changes.contains_key(version),
                "{key:?} never was that version"
            );
            let later = changes.range(version.next()..=*at).next().map(|(at, _)| at);
            assert_eq!(
                later, None,
                "{key:?} changed after {version:?}, before {at:?}"
            );
        }
        self.relied_on.len()
    }

    /// Checks that whatever a transaction has read as of one time is the same at the time that it was posted. A row can have
    /// come and gone again in between. Returns how often transactions have relied on that.
    fn check_reread(&self) -> usize {
        for (key, changes) in &self.changes {
            let mut rows = BTreeMap::new();
            let mut row: Option<Arc<[u8]>> = None;
            for (at, write) in changes {
                row = match write {
                    LoggedWrite::InsertRow { value, .. } => Some(value.clone()),
                    LoggedWrite::ChangeRow { value, .. } => value.clone(),
                    LoggedWrite::Add { additions, .. } => add_to(&row.unwrap(), additions),
                    other => panic!("{other:?} changes no row"),
                };
                rows.insert(*at, row.clone());
            }
            // With the time of the version, because the client can have seen that too.
            let seen = |look: &Look, until: Time| {
                let (at, row) = rows.range(..until).next_back()?;
                let row = row.as_ref()?;
                let is_in = match look {
                    Look::Row(seen) => seen == key,
                    Look::Rows { table, range } => *table == key.table && range.contains(&key.key),
                    Look::Index {
                        table,
                        index,
                        range,
                    } => {
                        let known = INDEXES.iter().find(|(number, _)| number == index);
                        let index = Index {
                            number: *index,
                            table: *table,
                            columns: known.unwrap().1.into(),
                            known: crate::indexes::Known::from_bytes([].into()),
                            usable_from: Time::ZERO,
                            progress: Progress::Ready,
                        };
                        *table == key.table
                            && range.contains(&index.entry(&key.key, row).unwrap().unwrap().key)
                    }
                };
                is_in.then_some((at, row))
            };
            for (since, looks, at) in &self.reread {
                for look in &**looks {
                    assert_eq!(
                        seen(look, since.next()),
                        seen(look, *at),
                        "{key:?} changed after {since:?} and before {at:?}, but {look:?} has seen it"
                    );
                }
            }
        }
        self.reread.len()
    }
}

impl Replay for History {
    fn record(&mut self, _: Lsn, entry: &Entry) -> Result<(), StorageError> {
        match &entry.record {
            Record::Applied { writes } | Record::Decided { writes, .. } => {
                self.add(writes, entry.at);
            }
            Record::Held {
                attempt, writes, ..
            }
            | Record::Staged {
                attempt, writes, ..
            } => {
                self.held.insert(*attempt, writes.clone());
            }
            Record::Posted { attempt, posted_at } => {
                let writes = self.held.remove(attempt).unwrap();
                self.add(&writes, *posted_at);
            }
            _ => {}
        }
        Ok(())
    }

    fn end_frame(&mut self, _: LogPosition) -> Result<(), StorageError> {
        Ok(())
    }
}

#[test]
fn rows_change_as_a_whole_and_no_change_gets_lost() {
    let (mut relied_on, mut reread) = (0, 0);
    let (mut made, mut refused, mut restarts) = (0, 0, 0);
    let (mut snapshots, mut too_late) = (0, 0);
    let by_index = Arc::new(AtomicUsize::new(0));
    let mut compared = 0;
    for seed in seeds(500) {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 1 + seed as usize % 4;
        let mut c = Cluster::with_memory(seed, shards, 600 << (seed % 6));
        c.has_jobs = has_jobs(seed);
        c.goes_anywhere = goes_anywhere(seed);
        let mut start = Transaction::new();
        for n in 0..4 {
            let purse = Purse {
                amount: TOTAL / 4,
                moves: 0,
            };
            start.writes.push(Write::InsertRow {
                key: key(n),
                value: purse.store().unwrap(),
            });
        }
        c.submit(start);
        c.settle();

        let mut moves = Vec::new();
        // Messages that will arrive once more, much later.
        let mut late = Vec::new();
        let clocks = Arc::new(Mutex::new(Vec::new()));
        // What each snapshot has found so far, by its time.
        type Found = BTreeMap<(Time, usize), Vec<Option<Purse>>>;
        let found = Arc::new(Mutex::new(Found::new()));
        // The same rows without and with an index, for each shard.
        type Pairs = BTreeMap<(usize, usize), Vec<Vec<Vec<Value>>>>;
        let pairs = Arc::new(Mutex::new(Pairs::new()));
        for round in 0..500 {
            let shard = c.rng.below(shards as u64) as usize;
            match c.rng.below(20) {
                0..3 => {
                    // A snapshot that all shards have answered.
                    let found = lock(&found);
                    let mut found = found.iter().rev();
                    let known = found.find(|(_, parts)| parts.len() == shards);
                    let since = known
                        .map(|((at, _), _)| *at)
                        .filter(|_| seed % 5 < 2 && c.rng.below(3) > 0);
                    moves.extend(c.move_between_purses(since));
                }
                3 => {
                    let transaction = c.random_transaction();
                    c.submit(transaction);
                }
                4 => c.disturb(shard),
                // Only some runs have indexes, because these keep additions from sharing a row.
                11 if seed % 2 == 0 && c.rng.below(4) == 0 => {
                    let (index, columns) = INDEXES[c.rng.below(2) as usize];
                    let shards = (0..shards as u16).map(ShardId);
                    let writes = shards.map(|shard| Write::BuildIndex {
                        shard,
                        index,
                        table: TABLE,
                        columns: columns.into(),
                        missing: [].into(),
                    });
                    c.submit(all_of(writes.collect::<Vec<_>>()));
                }
                6 => {
                    for input in &c.inboxes[shard] {
                        if let Input::Peer { from, at, message } = input {
                            late.push((shard, *from, *at, message.clone()));
                        }
                    }
                }
                7 if !late.is_empty() => {
                    let i = c.rng.below(late.len() as u64) as usize;
                    let (shard, from, at, message) = late.swap_remove(i);
                    c.inboxes[shard].push_back(Input::Peer { from, at, message });
                }
                8 => {
                    lock(&clocks).clear();
                    for inbox in &mut c.inboxes {
                        let clocks = Arc::clone(&clocks);
                        let tell = move |at| lock(&clocks).push(at);
                        inbox.push_back(Input::Clock(Box::new(tell)));
                    }
                }
                // So that transactions can rely on something from a short while ago.
                9 | 12..16 if seed % 5 < 2 && lock(&clocks).is_empty() => {
                    for inbox in &mut c.inboxes {
                        let clocks = Arc::clone(&clocks);
                        let tell = move |at| lock(&clocks).push(at);
                        inbox.push_back(Input::Clock(Box::new(tell)));
                    }
                }
                9 if lock(&clocks).len() >= shards => {
                    let at = lock(&clocks).drain(..).max().unwrap();
                    let directions = [
                        None,
                        Some(Direction::Ascending),
                        Some(Direction::Descending),
                    ];
                    let direction = directions[c.rng.below(3) as usize];
                    let (index, _) = INDEXES[c.rng.below(2) as usize];
                    for (shard, inbox) in c.inboxes.iter_mut().enumerate() {
                        for way in 0..2 {
                            let scan = Scan::rows(TABLE, 2, direction, ReadAt::AsOf(at));
                            let scan = match way {
                                0 => scan,
                                _ => scan.by_index(index),
                            };
                            let (pairs, by_index) = (Arc::clone(&pairs), Arc::clone(&by_index));
                            let run = Arc::new(scan).read(move |answer| {
                                let Ok(Ok(part)) = answer else { return };
                                let mut rows = part.into_values();
                                rows.sort_by_key(|row| Purse::from_values(row).moves);
                                rows.sort_by_key(|row| Purse::from_values(row).amount);
                                lock(&pairs).entry((round, shard)).or_default().push(rows);
                            });
                            inbox.push_back(Input::Read {
                                scope: Scope::Snapshot(at),
                                run: Box::new(move |state, pace| {
                                    if let Ok(state) = state
                                        && way == 1
                                        && state.usable(index, at) == Usable::Yes
                                    {
                                        by_index.fetch_add(1, Ordering::Relaxed);
                                    }
                                    run(state, pace)
                                }),
                            });
                        }
                        let found = Arc::clone(&found);
                        let scan = Arc::new(Scan::rows(TABLE, 2, direction, ReadAt::AsOf(at)));
                        let run = scan.read(move |answer| {
                            let Ok(part) = answer else {
                                panic!("no shard is away");
                            };
                            // An error means that the shard doesn't know that time any more.
                            let rows = part.ok().map(|part| part.into_values());
                            let purses =
                                rows.map(|rows| rows.iter().map(|r| Purse::from_values(r)).sum());
                            let mut found = lock(&found);
                            found.entry((at, round)).or_default().push(purses);
                        });
                        inbox.push_back(Input::Read {
                            scope: Scope::Snapshot(at),
                            run,
                        });
                    }
                }
                10 if c.rng.below(6) == 0 => {
                    let operations = 1 + c.rng.below(20);
                    c.set_shard_fuse(shard, &Countdown::new(Fault::Crash, operations));
                }
                action => {
                    let result = match action {
                        5 => c.remind(shard),
                        _ => c.step(shard, 5),
                    };
                    if result.is_err() {
                        c.restart(shard);
                        restarts += 1;
                    }
                }
            }
        }
        for shard in 0..shards {
            c.set_shard_fuse(shard, &None);
        }
        c.settle();
        c.check_settled();

        for parts in lock(&found).values().filter(|parts| parts.len() == shards) {
            match parts.iter().copied().sum::<Option<Purse>>() {
                Some(all) => {
                    assert_eq!(all.amount, TOTAL, "a snapshot saw only a part of a change");
                    snapshots += 1;
                }
                None => too_late += 1,
            }
        }
        for pair in lock(&pairs).values().filter(|pair| pair.len() == 2) {
            assert_eq!(pair[0], pair[1], "an index has other rows");
            compared += 1;
        }
        let states = c.shards.iter().map(|s| purses(s.state()));
        let all: Purse = states.sum();
        assert_eq!(all.amount, TOTAL, "a change was made only in part");
        let answers = moves.iter().map(|token| c.answers.get(token));
        let confirmed = answers.clone().filter(|a| matches!(a, Some(Ok(_)))).count() as u64;
        let unknown = answers.filter(Option::is_none).count() as u64;
        assert!(
            (confirmed..=confirmed + unknown).contains(&all.moves),
            "{confirmed} changes were confirmed, {unknown} have no answer, and {} were made",
            all.moves
        );
        made += all.moves;
        refused += moves.len() as u64 - confirmed - unknown;

        for _ in 0..3 {
            let at = c.any_time();
            let restored = c.restored(at);
            let parts = restored.iter().map(|s| purses(s.state()));
            let all: Purse = parts.sum();
            assert!([0, TOTAL].contains(&all.amount), "restored a part at {at}");
        }

        c.write_rest().unwrap();
        // What the log says is the same as what the store has.
        for (i, live) in c.shards.iter().enumerate() {
            let mut history = History::default();
            let log = MemDisk::with_bytes(c.disks[i].bytes());
            Log::open(log, &c.identity(i), None, &mut history).unwrap();
            relied_on += history.check();
            reread += history.check_reread();
            let log = MemDisk::with_bytes(c.disks[i].bytes());
            let directory = Box::new(MemDirectory::default());
            let again = Shard::<_, Token>::open(log, directory, &c.identity(i), c.memory);
            assert!(again.unwrap().state().contents() == live.state().contents());
        }
    }
    println!("{made} changes, {refused} refused, {restarts} restarts");
    println!("{snapshots} snapshots, {too_late} came too late");
    assert!(made > 10_000 && refused > 1_000 && restarts > 500);
    let by_index = by_index.load(Ordering::Relaxed);
    println!("{by_index} reads used an index, and {compared} were compared");
    assert!(by_index > 1_000 && compared > 2_000);
    println!("{relied_on} rows that had to stay the same");
    assert!(snapshots > 2_000 && too_late > 10);
    assert!(relied_on > 1_000);
    println!("{reread} times nothing had to change where a transaction has looked");
    assert!(reread > 400);
}

/// A client can hear that a row is gone before the row's shard does.
#[test]
fn a_key_is_free_as_soon_as_a_client_knows_that_its_row_is_gone() {
    let mut c = Cluster::new(1, 2);
    let value: Arc<[u8]> = [1].into();
    let insert = |n| Write::InsertRow {
        key: key(n),
        value: value.clone(),
    };
    let submit = |c: &mut Cluster, writes: Vec<Write>| {
        let must_be_new = (0..writes.len()).collect();
        c.submit(Transaction {
            writes,
            must_be_new,
            ..Transaction::new()
        });
        c.sent.len() - 1
    };
    submit(&mut c, vec![insert(1)]);
    c.settle();
    let delete = Write::ChangeRow {
        key: key(1),
        expected: c.purse_time(1),
        value: None,
    };
    // Shard 0 decides.
    let deleted = submit(&mut c, vec![insert(0), delete]);
    while !c.answers.contains_key(&deleted) {
        let shard = usize::from(c.inboxes[0].is_empty());
        c.step(shard, 1).unwrap();
    }
    assert!(c.answers[&deleted].is_ok());
    assert!(c.purse_time(1).is_some(), "the shard should not know yet");
    // This overtakes the message about the decision.
    let resolve = std::mem::take(&mut c.inboxes[1]);
    let again = submit(&mut c, vec![insert(1)]);
    c.step(1, 1).unwrap();
    c.inboxes[1].extend(resolve);
    c.settle();
    assert_eq!(c.answers[&again].as_ref().err(), None);
    assert!(c.purse_time(1).is_some());
}

/// A read waits for a hold whose outcome its client may know. If that was posted by a clock that is
/// ahead, others that add to the row can hold it since an earlier time. The read must still see it.
#[test]
fn a_read_sees_an_addition_that_was_posted_by_a_clock_that_is_ahead() {
    for one_row in [true, false] {
        // The clock of shard 2 is ahead of the others.
        let mut c = Cluster::new(1, 3);
        for n in 0..3 {
            let purse = Purse {
                amount: 100,
                moves: 0,
            };
            c.submit(all_of([Write::InsertRow {
                key: key(n),
                value: purse.store().unwrap(),
            }]));
        }
        c.settle();
        let add = |c: &mut Cluster, coordinator, amount| {
            let step = StepNumber::new(0);
            let update = |n| Write::Update {
                key: key(n),
                steps: vec![step],
                otherwise: None,
            };
            let adding = Step::adding(2, &[(0, amount), (1, 1)], (0, 0));
            c.submit(Transaction {
                writes: vec![update(coordinator), update(0)],
                steps: Steps::from([(step, Arc::new(adding))]),
                ..Transaction::new()
            });
            c.step(coordinator.into(), 1).unwrap();
            c.step(0, 1).unwrap(); // Shard 0 holds its part.
        };
        add(&mut c, 2, 5);
        c.now = c.now + 1_000;
        c.step(2, 1).unwrap();
        assert!(c.unanswered.is_empty(), "the client knows of it");
        let resolve = c.inboxes[0].pop_front().unwrap();

        let found = Arc::new(Mutex::new(Vec::new()));
        let answers = Arc::clone(&found);
        // A read of what is there now can't pause.
        c.shards[0].set_first_pace(Pace::to_the_end);
        let mut scan = Scan::rows(TABLE, 2, None, ReadAt::Latest);
        if one_row {
            scan = scan.of_row(key(0));
        }
        let scope = scan.scope();
        assert_eq!(matches!(scope, Scope::Row(_)), one_row);
        let run = Arc::new(scan).read(move |answer| {
            let Ok(Ok(part)) = answer else {
                panic!("the shard is there and has the rows");
            };
            let rows = part.into_values();
            let amounts = rows.iter().map(|r| Purse::from_values(r).amount);
            lock(&answers).extend(amounts);
        });
        c.inboxes[0].push_back(Input::Read { scope, run });
        c.step(0, 1).unwrap();
        add(&mut c, 1, 7);
        c.inboxes[0].push_back(resolve);
        c.step(0, 1).unwrap();
        c.settle();
        let found = lock(&found).clone();
        assert!(
            [[105], [112]].contains(&found[..].try_into().unwrap()),
            "{found:?}"
        );
    }
}
