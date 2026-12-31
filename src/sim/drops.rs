//! Tables that are made, altered and dropped while others write to them, on a network that loses and repeats messages.
//!
//! The clients know the list of tables from some time ago, like a node that hasn't heard of the last change. Every
//! row is on two shards, so a transaction that was made only in part can be noticed.

use super::*;
use crate::question::HoldsHaveEnded;
use crate::sql::error::code;
use crate::state::{Table, changes};
use crate::types::{Redefined, Version, Versions};

/// The first tables stay, so that the numbers of the others are not those of other rows here.
const FIRST: u32 = 10;
const NAMES: [&str; 3] = ["a", "b", "c"];

/// What stands in for the definition of a table here.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// It may need another table to be there.
    Table(Option<TableNumber>),
    IndexOf(TableNumber),
}

impl Kind {
    fn encode(self) -> Arc<[u8]> {
        let (kind, number) = match self {
            Self::Table(None) => (0, 0),
            Self::Table(Some(number)) => (1, number.get()),
            Self::IndexOf(number) => (2, number.get()),
        };
        [kind, number as u8].into()
    }

    fn of(table: &Table) -> Self {
        let number = TableNumber::new(table.definition[1].into());
        match table.definition[0] {
            0 => Self::Table(None),
            1 => Self::Table(Some(number)),
            _ => Self::IndexOf(number),
        }
    }

    fn needs(self) -> Option<TableNumber> {
        match self {
            Self::Table(needs) => needs,
            Self::IndexOf(table) => Some(table),
        }
    }
}

/// The tables and indexes of a list that can be dropped.
fn live(tables: &[Table]) -> BTreeMap<TableNumber, (Arc<str>, Kind)> {
    let tables = (0..).map(TableNumber::new).zip(tables);
    let live = tables.filter(|(number, t)| number.get() >= FIRST && !t.is_dropped());
    live.map(|(number, t)| (number, (t.name.clone(), Kind::of(t))))
        .collect()
}

fn key_in(table: TableNumber, place: u64, id: u64) -> RowKey {
    RowKey {
        table,
        place: RowPlace::new(place as u16),
        // Both can be on the same shard.
        key: [id, place].map(u64::to_be_bytes).concat().into(),
    }
}

fn id_of(key: &[u8]) -> u64 {
    u64::from_be_bytes(key[..8].try_into().unwrap())
}

#[derive(Default)]
struct Clients {
    /// The list of tables as they know it.
    tables: Vec<Table>,
    /// What they know to be dropped.
    dropped: BTreeSet<TableNumber>,
    /// How often they know tables to have been altered.
    altered: Versions,
    /// Transactions that use something that was known to be dropped or altered when they were sent.
    hopeless: Vec<Token>,
    /// Those that drop or alter something and have no answer yet.
    changes: Vec<Token>,
    /// Those who wait until nobody uses an old definition any more.
    waits: Vec<Wait>,
}

/// Waits on all shards for what they held after a table was altered.
struct Wait {
    table: TableNumber,
    version: Version,
    /// The shards that haven't answered. After a crash, one never does.
    left: Arc<AtomicUsize>,
    /// The clocks of the shards once all had answered.
    clocks: Option<Vec<Time>>,
}

impl Clients {
    fn some_table(&self, c: &mut Cluster) -> Option<TableNumber> {
        let live = live(&self.tables).into_iter();
        let tables = live.filter(|(_, (_, kind))| matches!(kind, Kind::Table(_)));
        let tables: Vec<_> = tables.map(|(number, _)| number).collect();
        let last = tables.len().checked_sub(1)? as u64;
        Some(tables[c.rng.below(last + 1) as usize])
    }

    /// How often a table was altered, as they know it.
    fn version(&self, table: TableNumber) -> Version {
        let known = self.tables.get(table.get() as usize);
        known.map_or(0, |table| table.version)
    }

    fn submit(&mut self, c: &mut Cluster, mut transaction: Transaction) {
        let is_old = |(table, version): &(TableNumber, Version)| {
            self.dropped.contains(table) || self.altered.get(table) > Some(version)
        };
        let rows = transaction.writes.iter().filter_map(|w| match w.key() {
            Key::Row(key) => Some((key.table, self.version(key.table))),
            _ => None,
        });
        transaction.versions = rows.collect();
        let versions = &transaction.versions;
        let is_hopeless = transaction.writes.iter().any(|write| match write {
            Write::CreateTable { needs, .. } => needs.iter().any(is_old),
            Write::ChangeTables {
                dropped, redefined, ..
            } => {
                let redefined = redefined.iter().map(|table| &table.number);
                let mut changed = dropped.iter().chain(redefined);
                changed.any(|n| self.dropped.contains(n))
            }
            Write::BuildIndex { index, table, .. } => {
                self.dropped.contains(table) || self.dropped.contains(index)
            }
            write => {
                matches!(write.key(), Key::Row(key) if is_old(&(key.table, versions[&key.table])))
            }
        });
        if is_hopeless {
            self.hopeless.push(c.sent.len());
        }
        c.submit(transaction);
    }

    fn make(&self, c: &mut Cluster, name: &str) -> Write {
        let needs = match c.rng.below(2) {
            0 => self.some_table(c),
            _ => None,
        };
        Write::CreateTable {
            number: None,
            name: name.into(),
            definition: Kind::Table(needs).encode(),
            needs: needs.map(|n| (n, self.version(n))).into_iter().collect(),
        }
    }

    /// Makes tables whose numbers it guesses, and rows of them. Some are dropped again at once.
    fn make_with_rows(&self, c: &mut Cluster, id: u64) -> Transaction {
        let next = self.tables.len() as u32;
        let mut writes = Vec::new();
        let first = c.rng.below(3) as usize;
        for place in 0..1 + c.rng.below(3) as usize {
            let number = TableNumber::new(next + place as u32);
            let is_dropped = c.rng.below(4) == 0;
            let made = self.make(c, NAMES[(first + place) % 3]);
            let Write::CreateTable {
                name,
                definition,
                needs,
                ..
            } = made
            else {
                unreachable!("it makes a table");
            };
            writes.push(Write::CreateTable {
                number: Some(number),
                name: match is_dropped {
                    true => format!("\0{number}").into(),
                    false => name,
                },
                definition: match is_dropped {
                    true => [].into(),
                    false => definition,
                },
                needs,
            });
            if !is_dropped {
                writes.extend([id, id + 1].map(|place| Write::InsertRow {
                    key: key_in(number, place, id),
                    value: numbers(&[id as i64, 1]),
                }));
            }
        }
        if c.rng.below(2) == 0 {
            // The order of the tables counts, but not where the rows are.
            writes.sort_by_key(|write| matches!(write, Write::CreateTable { .. }));
        }
        all_new(writes)
    }

    fn make_index(&self, c: &mut Cluster) -> Option<Write> {
        let table = self.some_table(c)?;
        Some(Write::CreateTable {
            number: None,
            name: format!("i{}", c.rng.below(3)).into(),
            definition: Kind::IndexOf(table).encode(),
            needs: vec![(table, self.version(table))],
        })
    }

    /// Tells one shard or all of them about an index.
    fn build_index(&mut self, c: &mut Cluster) {
        for (index, (_, kind)) in live(&self.tables) {
            if let Kind::IndexOf(table) = kind
                && c.rng.below(2) == 0
            {
                for shard in 0..c.shards.len() {
                    let build = Write::BuildIndex {
                        shard: ShardId(shard as u16),
                        index,
                        table,
                        columns: [1].into(),
                        missing: [].into(),
                    };
                    self.submit(c, all_of([build]));
                }
            }
        }
    }

    /// Drops a table and whatever needs it, or an index. Sometimes there is a new one with the same name at once.
    fn drop_some(&mut self, c: &mut Cluster) {
        let live = live(&self.tables);
        let Some(last) = live.len().checked_sub(1) else {
            return;
        };
        let (first, (name, _)) = live
            .iter()
            .nth(c.rng.below(last as u64 + 1) as usize)
            .unwrap();
        let mut numbers = BTreeSet::from([*first]);
        // Whatever needs a table comes after it.
        for (number, (_, kind)) in &live {
            if kind.needs().is_some_and(|table| numbers.contains(&table)) {
                numbers.insert(*number);
            }
        }
        let mut writes = Vec::new();
        for shard in 0..c.shards.len() {
            writes.push(Write::ChangeTables {
                shard: ShardId(shard as u16),
                dropped: numbers.iter().copied().collect(),
                redefined: Vec::new(),
                changes: changes(&self.tables),
            });
        }
        let mut transaction = all_of(writes);
        if c.rng.below(3) == 0 {
            // It doesn't matter which comes first.
            let index = c.rng.below(transaction.writes.len() as u64 + 1) as usize;
            transaction.must_be_new.insert(index);
            let new = Write::CreateTable {
                number: None,
                name: name.clone(),
                definition: Kind::Table(None).encode(),
                needs: Vec::new(),
            };
            transaction.writes.insert(index, new);
        }
        self.changes.push(c.sent.len());
        self.submit(c, transaction);
    }

    /// Gives a table another definition, and sometimes another name. Then a new one can take the old name.
    fn alter_some(&mut self, c: &mut Cluster) {
        let Some(number) = self.some_table(c) else {
            return;
        };
        let table = &self.tables[number.get() as usize];
        let is_free = |name: &str| self.tables.iter().all(|t| *t.name != *name);
        let free = NAMES.into_iter().find(|name| is_free(name));
        let new_name = free.filter(|_| c.rng.below(2) == 0);
        let old_name = table.name.clone();
        let name: Arc<str> = new_name.map_or(old_name.clone(), Into::into);
        let writes = (0..c.shards.len() as u16).map(|shard| Write::ChangeTables {
            shard: ShardId(shard),
            dropped: Vec::new(),
            redefined: vec![match shard {
                0 => Redefined {
                    number,
                    name: name.clone(),
                    definition: table.definition.clone(),
                },
                _ => Redefined {
                    number,
                    name: "".into(),
                    definition: [].into(),
                },
            }],
            changes: changes(&self.tables),
        });
        let mut transaction = all_of(writes.collect::<Vec<_>>());
        if new_name.is_some() && c.rng.below(2) == 0 {
            transaction.must_be_new.insert(transaction.writes.len());
            transaction.writes.push(Write::CreateTable {
                number: None,
                name: old_name,
                definition: Kind::Table(None).encode(),
                needs: Vec::new(),
            });
        }
        self.changes.push(c.sent.len());
        self.submit(c, transaction);
    }

    /// Makes a row on two shards, or changes one there, sometimes in two tables. New rows of two tables can also be apart, so
    /// that each shard only has rows of one of them.
    fn write(&mut self, c: &mut Cluster, id: u64) {
        let mut writes = Vec::new();
        let mut steps = Steps::new();
        let mut tables = BTreeSet::new();
        for _ in 0..1 + c.rng.below(2) {
            tables.extend(self.some_table(c));
        }
        let old = c.rng.below(id + 1);
        let action = c.rng.below(5);
        let shards = u64::from(c.shard_count().get());
        for (n, table) in tables.into_iter().enumerate() {
            if action == 0 {
                let first = id + n as u64;
                writes.extend([first, first + shards].map(|place| Write::InsertRow {
                    key: key_in(table, place, id),
                    value: numbers(&[id as i64, 1]),
                }));
                continue;
            }
            // Both rows or none, so that they always stay the same.
            let olds = [old, old + 1].map(|place| {
                let key = key_in(table, place, old);
                let shard = &c.shards[key.shard(c.shard_count()).0 as usize];
                shard.state().row(&key).unwrap()
            });
            let has_both = olds.iter().all(Option::is_some);
            for (place, old_row) in [id, id + 1].into_iter().zip(olds) {
                let new = key_in(table, place, id);
                let value = numbers(&[id as i64, 1]);
                if action < 3 {
                    writes.push(Write::InsertRow { key: new, value });
                    continue;
                }
                let key = key_in(table, old + place - id, old);
                if action == 3 {
                    let step = Step::adding(2, &[(1, 1)], (1, 0));
                    steps.insert(StepNumber::new(0), Arc::new(step));
                    writes.push(Write::Update {
                        key,
                        steps: vec![StepNumber::new(0)],
                        otherwise: None,
                    });
                } else if let (Some(row), true) = (old_row, has_both) {
                    writes.push(Write::ChangeRow {
                        key,
                        expected: Some(row.posted_at),
                        value: Some(numbers(&[old as i64, 5])),
                    });
                }
            }
        }
        if !writes.is_empty() {
            let mut transaction = all_of(writes);
            transaction.steps = steps;
            self.submit(c, transaction);
        }
    }

    /// Reads a table on one shard. If it was dropped before that, there must be no answer.
    fn read(&self, c: &mut Cluster, reads: &Arc<[AtomicUsize; 2]>) {
        let Some(table) = self.some_table(c) else {
            return;
        };
        let clocks = c.shards.iter().map(|s| s.position().last_at);
        let at = clocks.max().unwrap().max(c.now);
        let version = self.version(table);
        let is_known = self.dropped.contains(&table) || self.altered.get(&table) > Some(&version);
        let shard = c.random_shard();
        let scan = Scan::rows(table, 2, None, ReadAt::AsOf(at)).for_version(version);
        let by_index = live(&self.tables)
            .into_iter()
            .find(|(_, (_, kind))| *kind == Kind::IndexOf(table));
        let scan = match by_index {
            Some((index, _)) if c.rng.below(2) == 0 => scan.by_index(index),
            _ => scan,
        };
        let reads = Arc::clone(reads);
        let run = Arc::new(scan).read(move |answer| {
            let Ok(answer) = answer else { return };
            let read = match answer {
                Ok(_) => {
                    assert!(
                        !is_known,
                        "a read found {table}, which was dropped or altered"
                    );
                    0
                }
                Err(e) if e.code == code::NO_TABLE => 1,
                // It doesn't know that time any more.
                Err(e) => {
                    assert_eq!(e.code, code::SERIALIZATION, "{e:?}");
                    return;
                }
            };
            reads[read].fetch_add(1, Ordering::Relaxed);
        });
        let scope = Scope::Snapshot(at);
        c.inboxes[shard].push_back(Input::Read { scope, run });
    }

    /// Learns from the answers so far.
    fn learn(&mut self, c: &mut Cluster) {
        for wait in &mut self.waits {
            if wait.clocks.is_none() && wait.left.load(Ordering::Relaxed) == 0 {
                wait.clocks = Some(c.shards.iter().map(|shard| shard.clock()).collect());
            }
        }
        let before = self.altered.clone();
        self.changes.retain(|token| {
            let answer = c.answers.get(token);
            if let Some(Ok(_)) = answer
                && let Some(Write::ChangeTables {
                    dropped, redefined, ..
                }) = change_in(&c.sent[*token])
            {
                self.dropped.extend(dropped);
                for table in redefined {
                    *self.altered.entry(table.number).or_insert(0) += 1;
                }
            }
            answer.is_none()
        });
        for (table, version) in &self.altered {
            if before.get(table) == Some(version) {
                continue;
            }
            let left = Arc::new(AtomicUsize::new(c.shards.len()));
            for inbox in &mut c.inboxes {
                let left = left.clone();
                let run = HoldsHaveEnded.read(move |answer| {
                    if answer.is_ok() {
                        left.fetch_sub(1, Ordering::Relaxed);
                    }
                });
                let scope = HoldsHaveEnded.scope();
                inbox.push_back(Input::Read { scope, run });
            }
            self.waits.push(Wait {
                table: *table,
                version: *version,
                left,
                clocks: None,
            });
        }
    }
}

/// What a transaction drops or alters, as the first shard hears it.
fn change_in(transaction: &Transaction) -> Option<&Write> {
    let mut writes = transaction.writes.iter();
    writes.find(|write| matches!(write, Write::ChangeTables { .. }))
}

/// Checks what is left once nothing is on its way any more.
fn check(c: &Cluster, clients: &Clients) {
    for token in &clients.hopeless {
        let answer = c.answers.get(token);
        assert!(
            !matches!(answer, Some(Ok(_))),
            "{:?} came after the change",
            c.sent[*token]
        );
    }
    for wait in &clients.waits {
        let Some(clocks) = &wait.clocks else { continue };
        for (token, answer) in &c.answers {
            let transaction = &c.sent[*token];
            let used = transaction.versions.get(&wait.table);
            if let (Ok(receipt), Some(used)) = (answer, used)
                && *used < wait.version
            {
                let shard = c.coordinators[*token];
                assert!(
                    receipt.posted_at <= clocks[usize::from(shard.0)],
                    "{transaction:?} came later than all that was held"
                );
            }
        }
    }
    let tables = c.shards[0].state().tables();
    let left = live(tables);
    let mut names = BTreeSet::new();
    for (number, (name, kind)) in &left {
        assert!(
            names.insert(name),
            "there are two tables with the name {name}"
        );
        if let Some(needed) = kind.needs() {
            assert!(left.contains_key(&needed), "{number} needs {needed}");
        }
        assert!(!clients.dropped.contains(number), "{number} is still there");
    }
    // How often each one was altered for sure, and the most that is possible because some have no answer.
    let mut alterations = BTreeMap::<TableNumber, (Version, Version)>::new();
    for (token, transaction) in c.sent.iter().enumerate() {
        if let Some(Write::ChangeTables { redefined, .. }) = change_in(transaction) {
            let answer = c.answers.get(&token);
            for table in redefined {
                let (sure, possible) = alterations.entry(table.number).or_default();
                *sure += Version::from(matches!(answer, Some(Ok(_))));
                *possible += Version::from(!matches!(answer, Some(Err(_))));
            }
        }
    }
    // Those that may have been made. The others can have named a number that went to another table.
    let sent = c.sent.iter().enumerate();
    let sent = sent.filter(|(token, _)| !matches!(c.answers.get(token), Some(Err(_))));
    let sent = sent.flat_map(|(_, transaction)| &transaction.writes);
    let never_there = sent.filter_map(|write| match write {
        Write::CreateTable {
            number, definition, ..
        } if definition.is_empty() => *number,
        _ => None,
    });
    let never_there: BTreeSet<_> = never_there.collect();
    let mut rows = BTreeMap::<(TableNumber, u64), Vec<Row>>::new();
    for shard in &c.shards {
        for number in (FIRST..tables.len() as u32).map(TableNumber::new) {
            let is_dropped = shard.state().is_dropped(number);
            let version = shard.state().version(number);
            assert_eq!(
                version,
                tables[number.get() as usize].version,
                "table {number}"
            );
            let (sure, possible) = alterations.get(&number).copied().unwrap_or((0, 0));
            assert!(
                (sure..=possible).contains(&version),
                "table {number}: {version}"
            );
            // The other shards don't hear of a table that is dropped by the transaction that makes it.
            let is_known =
                shard.state().tables().len() == tables.len() || !never_there.contains(&number);
            if is_known {
                assert_eq!(is_dropped, !left.contains_key(&number), "table {number}");
            }
            if !is_dropped {
                for (key, row) in rows_of(shard.state(), number) {
                    let id = id_of(&key);
                    rows.entry((number, id)).or_default().push(row);
                }
            }
        }
    }
    for ((table, id), pair) in &rows {
        let is_whole =
            matches!(&pair[..], [a, b] if (a.posted_at, &a.value) == (b.posted_at, &b.value));
        assert!(
            is_whole,
            "row {id} of table {table} was made or changed in part"
        );
    }
    for (token, answer) in &c.answers {
        for write in &c.sent[*token].writes {
            if let Write::InsertRow { key, .. } = write
                && left.contains_key(&key.table)
            {
                // Each one is only ever inserted by one transaction.
                let is_there = rows.contains_key(&(key.table, id_of(&key.key)));
                assert_eq!(is_there, answer.is_ok(), "{key:?}: {answer:?}");
            }
        }
    }
}

#[test]
fn a_changed_table_changes_on_all_shards_and_takes_no_more_old_rows() {
    let (mut dropped, mut altered, mut hopeless, mut restarts) = (0, 0, 0, 0);
    let (mut tables, mut void, mut garbage, mut kept) = (0, 0, 0, 0);
    let (mut waited, mut refused, mut numbered) = (0, [0; 2], [0; 2]);
    let reads = Arc::new([const { AtomicUsize::new(0) }; 2]);
    for seed in seeds(440) {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 1 + seed as usize % 4;
        let mut c = Cluster::with_memory(seed, shards, 600 << (seed % 6));
        c.has_jobs = has_jobs(seed);
        c.goes_anywhere = goes_anywhere(seed);
        let first = (0..FIRST).map(|n| Write::CreateTable {
            number: None,
            name: format!("first{n}").into(),
            definition: Kind::Table(None).encode(),
            needs: Vec::new(),
        });
        c.submit(all_of(first.collect::<Vec<_>>()));
        c.settle();
        let mut clients = Clients::default();
        let mut made = 0;
        for _ in 0..600 {
            let shard = c.rng.below(shards as u64) as usize;
            clients.learn(&mut c);
            match c.rng.below(24) {
                0 if c.rng.below(2) == 0 => {
                    let new = clients.make_with_rows(&mut c, made);
                    clients.submit(&mut c, new);
                    made += 1;
                }
                0 => {
                    let name = NAMES[c.rng.below(3) as usize];
                    let mut writes = vec![clients.make(&mut c, name)];
                    // Then it can take a while until it is decided.
                    if let (Some(table), 0) = (clients.some_table(&mut c), c.rng.below(2)) {
                        for place in [made, made + 1] {
                            let value = numbers(&[made as i64, 1]);
                            let key = key_in(table, place, made);
                            writes.push(Write::InsertRow { key, value });
                        }
                        made += 1;
                    }
                    clients.submit(&mut c, all_new(writes));
                }
                1 => {
                    if let Some(index) = clients.make_index(&mut c) {
                        clients.submit(&mut c, all_new([index]));
                    }
                }
                2 => clients.build_index(&mut c),
                3..7 => {
                    clients.write(&mut c, made);
                    made += 1;
                }
                7 => match c.rng.below(6) {
                    0 | 1 => clients.drop_some(&mut c),
                    2 | 3 => clients.alter_some(&mut c),
                    _ => {}
                },
                8 | 9 => clients.tables = c.shards[0].state().tables().to_vec(),
                10 => clients.read(&mut c, &reads),
                11 => c.disturb(shard),
                12 if c.rng.below(6) == 0 => {
                    let operations = 1 + c.rng.below(20);
                    c.set_shard_fuse(shard, &Countdown::new(Fault::Crash, operations));
                }
                action => {
                    let result = match action {
                        13 => c.remind(shard),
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
        clients.learn(&mut c);
        c.check_settled();
        check(&c, &clients);
        dropped += clients.dropped.len();
        altered += clients.altered.values().sum::<Version>();
        hopeless += clients.hopeless.len();
        waited += clients.waits.iter().filter(|w| w.clocks.is_some()).count();
        for (token, answer) in &c.answers {
            let is_numbered = |write: &Write| {
                matches!(
                    write,
                    Write::CreateTable {
                        number: Some(_),
                        ..
                    }
                )
            };
            if c.sent[*token].writes.iter().any(is_numbered) {
                numbered[usize::from(answer.is_err())] += 1;
                continue;
            }
            match answer {
                Err(Reject::Outdated(_)) => refused[0] += 1,
                Err(Reject::TablesChanged(_)) => refused[1] += 1,
                _ => {}
            }
        }
        for i in 0..shards {
            // The log alone must lead to the same.
            c.shards[i].write_rest().unwrap();
            c.shards[i].maintain().unwrap();
            let (state, position) =
                State::open(Box::new(MemDirectory::default()), &c.identity(i), c.memory).unwrap();
            assert!(position.is_none());
            let mut state = Counting { state, void: 0 };
            let log = MemDisk::with_bytes(c.disks[i].bytes());
            Log::open(log, &c.identity(i), None, &mut state).unwrap();
            void += state.void;
            assert_eq!(state.state.contents(), c.shards[i].state().contents());
            while c.shards[i].has_work() {
                c.shards[i].work().unwrap();
            }
            let (left, others) = c.shards[i].state().count_garbage();
            garbage += left;
            kept += others;
        }
        tables += clients.tables.len();
    }
    let reads = reads.each_ref().map(|n| n.load(Ordering::Relaxed));
    println!(
        "{dropped} drops, {altered} alterations, {restarts} restarts, {tables} tables, {hopeless} hopeless"
    );
    println!("refused: {refused:?}, reads: {reads:?}, {void} writes came too late");
    println!("{garbage} entries of dropped tables are left, and {kept} others");
    println!("{waited} times all holds had ended");
    println!("tables with rows: {numbered:?}");
    assert!(numbered.iter().all(|count| *count > 200));
    assert!(altered > 1_000 && waited > 500);
    assert!(dropped > 1_000 && restarts > 500 && hopeless > 500 && void > 20);
    assert!(refused.iter().chain(&reads).all(|count| *count > 200));
    assert!(garbage < kept / 3, "their space doesn't come back");
}

/// Counts the writes of undecided transactions whose tables were dropped before they were posted.
struct Counting {
    state: State,
    void: usize,
}

impl crate::log::Replay for Counting {
    fn record(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError> {
        if let Record::Posted { attempt, .. } = &entry.record {
            let hold = self.state.hold(*attempt).unwrap();
            let is_void = |write: &&LoggedWrite| matches!(write.key(), Key::Row(key) if self.state.is_dropped(key.table));
            self.void += hold.writes.iter().filter(is_void).count();
        }
        self.state.record(lsn, entry)
    }

    fn end_frame(&mut self, position: crate::log::LogPosition) -> Result<(), StorageError> {
        self.state.end_frame(position)
    }
}
