//! Rows that refer to others, on a network that loses and repeats messages.
//!
//! Some clients make and delete parents, and others make children, which refer to them. Whoever deletes a
//! parent first looks for its children, as SQL does. Afterwards the logs of all shards show whether every
//! child had its parent at every moment.

use super::*;
use crate::log::{LogPosition, Replay};
use crate::sql::change::Step;

const PARENTS: TableNumber = TableNumber::new(5);
const CHILDREN: TableNumber = TableNumber::new(6);
/// How many keys there are for parents.
const FAMILIES: u64 = 8;

fn parent_key(n: u64) -> RowKey {
    RowKey {
        table: PARENTS,
        place: RowPlace::new(n as u16),
        key: [n as u8].into(),
    }
}

/// A child is anywhere, and its only value is the number of its parent.
fn child_key(id: u64) -> RowKey {
    RowKey {
        table: CHILDREN,
        place: RowPlace::new(id as u16 / 7),
        key: id.to_be_bytes().into(),
    }
}

fn number(value: &[u8]) -> u64 {
    match decode_row(value, 1).as_deref() {
        Some([Value::Int(n)]) => *n as u64,
        other => panic!("{other:?} is not a number"),
    }
}

/// Deletes a parent once it has seen that there are no children.
#[derive(Default)]
struct Deleter {
    /// The time as of which it looks.
    at: Option<Time>,
    clocks: Arc<Mutex<Vec<Time>>>,
    /// The parents of all children on each shard, or `None` if it doesn't know that time any more.
    found: Arc<Mutex<Vec<Option<Vec<u64>>>>>,
}

impl Deleter {
    /// Does the next thing if there are all answers to the last one. If some got lost, `starts_again`.
    fn act(&mut self, c: &mut Cluster, starts_again: bool) {
        let shards = c.shards.len();
        if starts_again {
            *self = Self::default();
            for inbox in &mut c.inboxes {
                let clocks = Arc::clone(&self.clocks);
                inbox.push_back(Input::Clock(Box::new(move |at| lock(&clocks).push(at))));
            }
            return;
        }
        let Some(at) = self.at else {
            if lock(&self.clocks).len() == shards {
                let at = lock(&self.clocks).iter().copied().max().unwrap();
                self.at = Some(at);
                for inbox in &mut c.inboxes {
                    let found = Arc::clone(&self.found);
                    let scan = Arc::new(Scan::rows(CHILDREN, 1, None, ReadAt::AsOf(at)));
                    let run = scan.read(move |answer| {
                        let Ok(part) = answer else {
                            panic!("no shard is away");
                        };
                        let parents = part.ok().map(|part| {
                            let rows = part.into_values().into_iter();
                            let parents = rows.map(|row| match row[..] {
                                [Value::Int(n)] => n as u64,
                                _ => panic!("{row:?} is not a child"),
                            });
                            parents.collect()
                        });
                        lock(&found).push(parents);
                    });
                    let scope = Scope::Snapshot(at);
                    inbox.push_back(Input::Read { scope, run });
                }
            }
            return;
        };
        let found = std::mem::take(&mut *lock(&self.found));
        if found.len() < shards {
            *lock(&self.found) = found;
            return;
        }
        self.at = None;
        lock(&self.clocks).clear();
        let Some(found) = found.into_iter().collect::<Option<Vec<_>>>() else {
            return;
        };
        let has_no_children = |n: &u64| !found.iter().flatten().any(|parent| parent == n);
        let mut writes = Vec::new();
        let mut steps = Steps::new();
        // With all of them at once, one new child would be enough for a refusal.
        let first = c.rng.below(FAMILIES);
        let families = (0..FAMILIES).map(|n| (first + n) % FAMILIES);
        let count = 1 + c.rng.below(2) as usize;
        for n in families.filter(has_no_children).take(count) {
            let key = parent_key(n);
            match c.row(&key) {
                Some(row) if c.rng.below(2) == 0 => writes.push(Write::ChangeRow {
                    key,
                    expected: Some(row.posted_at),
                    value: None,
                }),
                Some(_) => {
                    let number = StepNumber::new(0);
                    let table = Arc::new(crate::sql::catalog::Table::of_numbers(PARENTS, 1));
                    steps.insert(number, Arc::new(Step::of(table, None, None)));
                    writes.push(Write::Update {
                        key,
                        steps: vec![number],
                        otherwise: None,
                    });
                }
                None => {}
            }
        }
        if !writes.is_empty() {
            c.submit(Transaction {
                writes,
                steps,
                unreferenced: Unreferenced::from([(PARENTS, at)]),
                ..Transaction::new()
            });
        }
    }
}

impl Cluster {
    fn row(&self, key: &RowKey) -> Option<Row> {
        let shard = &self.shards[key.shard(self.shard_count()).0 as usize];
        shard.state().row(key).unwrap()
    }

    /// Makes a child, and sometimes its parent too, or changes the parent.
    fn make_child(&mut self, id: u64) {
        let n = self.rng.below(FAMILIES);
        let key = parent_key(n);
        let value = numbers(&[id as i64]);
        let mut writes = vec![Write::InsertRow {
            key: child_key(id),
            value: numbers(&[n as i64]),
        }];
        match self.rng.below(4) {
            // It doesn't matter if there is one.
            0 => writes.push(Write::InsertRow {
                key: key.clone(),
                value,
            }),
            1 => {
                let expected = self.row(&key).map(|row| row.posted_at);
                writes.push(Write::ChangeRow {
                    key: key.clone(),
                    expected,
                    value: Some(value),
                });
            }
            _ => {}
        }
        writes.push(Write::Exists { key });
        self.submit(all_of(writes));
    }

    /// Changes a parent that others may refer to at the same time.
    fn change_parent(&mut self) {
        let key = parent_key(self.rng.below(FAMILIES));
        if let Some(row) = self.row(&key) {
            self.submit(all_of([Write::ChangeRow {
                key,
                expected: Some(row.posted_at),
                value: Some(numbers(&[1])),
            }]));
        }
    }

    /// Deletes some of the children, or gives them another parent.
    fn change_children(&mut self, last: u64) {
        let mut writes = Vec::new();
        let mut parents = BTreeSet::new();
        for id in 0..last {
            let key = child_key(id);
            let Some(row) = self.row(&key) else { continue };
            let expected = Some(row.posted_at);
            let value = (self.rng.below(8) == 0).then(|| {
                let parent = self.rng.below(FAMILIES);
                parents.insert(parent);
                numbers(&[parent as i64])
            });
            writes.push(Write::ChangeRow {
                key,
                expected,
                value,
            });
        }
        let needed = parents.into_iter().map(parent_key);
        writes.extend(needed.map(|key| Write::Exists { key }));
        if !writes.is_empty() {
            self.submit(all_of(writes));
        }
    }
}

/// The new value of a row, or `None` if it was deleted.
type Change = (RowKey, Option<Arc<[u8]>>);

/// What all logs say about when each row was made, changed and deleted.
#[derive(Default)]
struct History {
    held: HashMap<Attempt, Vec<LoggedWrite>>,
    changes: BTreeMap<Time, Vec<Change>>,
}

impl History {
    fn add(&mut self, writes: &[LoggedWrite], at: Time) {
        for write in writes {
            let (key, value) = match write {
                LoggedWrite::InsertRow { key, value } => (key, Some(value.clone())),
                LoggedWrite::ChangeRow { key, value, .. } => (key, value.clone()),
                _ => continue,
            };
            self.changes
                .entry(at)
                .or_default()
                .push((key.clone(), value));
        }
    }

    /// Returns how many children were made, and how many parents were deleted.
    fn check(self) -> (usize, usize) {
        let mut rows = BTreeMap::new();
        let (mut children, mut deleted) = (0, 0);
        for (at, changes) in self.changes {
            for (key, value) in changes {
                children += usize::from(key.table == CHILDREN && value.is_some());
                deleted += usize::from(key.table == PARENTS && value.is_none());
                match value {
                    Some(value) => rows.insert(key, value),
                    None => rows.remove(&key),
                };
            }
            for (key, value) in rows.iter().filter(|(key, _)| key.table == CHILDREN) {
                let parent = parent_key(number(value));
                assert!(
                    rows.contains_key(&parent),
                    "at {at}, {key:?} has no {parent:?}"
                );
            }
        }
        (children, deleted)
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
fn a_row_is_there_as_long_as_others_refer_to_it() {
    let (mut children, mut deleted, mut restarts) = (0, 0, 0);
    let refused = [(); 2].map(|()| std::cell::Cell::new(0));
    for seed in seeds(400) {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 1 + seed as usize % 4;
        let mut c = Cluster::with_memory(seed, shards, 600 << (seed % 6));
        c.has_jobs = has_jobs(seed);
        c.goes_anywhere = goes_anywhere(seed);
        let mut deleters = [(); 2].map(|()| Deleter::default());
        let mut made = 0;
        for _ in 0..600 {
            let shard = c.rng.below(shards as u64) as usize;
            match c.rng.below(24) {
                0 | 1 => {
                    c.make_child(made);
                    made += 1;
                }
                2 | 3 => c.change_children(made),
                4 => c.change_parent(),
                5..8 => {
                    let starts_again = c.rng.below(12) == 0;
                    deleters[c.rng.below(2) as usize].act(&mut c, starts_again);
                }
                8 => c.disturb(shard),
                9 if c.rng.below(6) == 0 => {
                    let operations = 1 + c.rng.below(20);
                    c.set_shard_fuse(shard, &Countdown::new(Fault::Crash, operations));
                }
                action => {
                    let result = match action {
                        10 => c.remind(shard),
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
        c.write_rest().unwrap();
        let mut history = History::default();
        for i in 0..shards {
            history.held.clear();
            let log = MemDisk::with_bytes(c.disks[i].bytes());
            Log::open(log, &c.identity(i), None, &mut history).unwrap();
        }
        let (new, gone) = history.check();
        children += new;
        deleted += gone;
        for answer in c.answers.values() {
            let count = match answer {
                Err(Reject::Missing(_)) => &refused[0],
                Err(Reject::Referenced(_)) => &refused[1],
                _ => continue,
            };
            count.set(count.get() + 1);
        }
    }
    let [missing, referenced] = refused.map(|count| count.get());
    println!("{children} children, {deleted} parents deleted, {restarts} restarts");
    println!("{missing} times without a parent, {referenced} times with a new child");
    assert!(children > 2_000 && deleted > 200 && restarts > 100);
    assert!(missing > 500 && referenced > 100);
}
