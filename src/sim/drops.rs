//! Tables that are made and dropped while others write to them, on a network that loses and repeats messages.
//!
//! The clients know the list of tables from some time ago, like a node that hasn't heard of the last change. Every
//! row is on two shards, so a transaction that was made only in part can be noticed.

use super::*;
use crate::sql::error::code;
use crate::state::{Table, changes};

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
    /// Transactions that use something that was known to be dropped when they were sent.
    hopeless: Vec<Token>,
    /// Those that were sent, except for hopeless ones.
    drops: Vec<Token>,
}

impl Clients {
    fn some_table(&self, c: &mut Cluster) -> Option<TableNumber> {
        let live = live(&self.tables).into_iter();
        let tables = live.filter(|(_, (_, kind))| matches!(kind, Kind::Table(_)));
        let tables: Vec<_> = tables.map(|(number, _)| number).collect();
        let last = tables.len().checked_sub(1)? as u64;
        Some(tables[c.rng.below(last + 1) as usize])
    }

    fn submit(&mut self, c: &mut Cluster, transaction: Transaction) {
        let is_hopeless = transaction.writes.iter().any(|write| match write {
            Write::CreateTable { needs, .. } => needs.iter().any(|n| self.dropped.contains(n)),
            Write::DropTables { numbers, .. } => numbers.iter().any(|n| self.dropped.contains(n)),
            Write::BuildIndex { index, table, .. } => {
                self.dropped.contains(table) || self.dropped.contains(index)
            }
            write => matches!(write.key(), Key::Row(key) if self.dropped.contains(&key.table)),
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
            name: name.into(),
            definition: Kind::Table(needs).encode(),
            needs: needs.into_iter().collect(),
        }
    }

    fn make_index(&self, c: &mut Cluster) -> Option<Write> {
        let table = self.some_table(c)?;
        Some(Write::CreateTable {
            name: format!("i{}", c.rng.below(3)).into(),
            definition: Kind::IndexOf(table).encode(),
            needs: vec![table],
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
            writes.push(Write::DropTables {
                shard: ShardId(shard as u16),
                numbers: numbers.iter().copied().collect(),
                changes: changes(&self.tables),
            });
        }
        let mut transaction = all_of(writes);
        if c.rng.below(3) == 0 {
            let index = transaction.writes.len();
            transaction.must_be_new.insert(index);
            transaction.writes.push(Write::CreateTable {
                name: name.clone(),
                definition: Kind::Table(None).encode(),
                needs: Vec::new(),
            });
        }
        self.drops.push(c.sent.len());
        self.submit(c, transaction);
    }

    /// Makes a row on two shards, or changes one there, sometimes in two tables.
    fn write(&mut self, c: &mut Cluster, id: u64) {
        let mut writes = Vec::new();
        let mut steps = Steps::new();
        let mut tables = BTreeSet::new();
        for _ in 0..1 + c.rng.below(2) {
            tables.extend(self.some_table(c));
        }
        let old = c.rng.below(id + 1);
        let action = c.rng.below(5);
        for table in tables {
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
        let is_known = self.dropped.contains(&table);
        let shard = c.random_shard();
        let scan = Scan::rows(table, 2, None, ReadAt::AsOf(at));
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
                    assert!(!is_known, "a read found {table}, which was dropped");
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
    fn learn(&mut self, c: &Cluster) {
        self.drops.retain(|token| {
            let answer = c.answers.get(token);
            if let Some(Ok(_)) = answer
                && let Write::DropTables { numbers, .. } = &c.sent[*token].writes[0]
            {
                self.dropped.extend(numbers);
            }
            answer.is_none()
        });
    }
}

/// Checks what is left once nothing is on its way any more.
fn check(c: &Cluster, clients: &Clients) {
    for token in &clients.hopeless {
        let answer = c.answers.get(token);
        assert!(
            !matches!(answer, Some(Ok(_))),
            "{:?} came after the drop",
            c.sent[*token]
        );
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
    let mut rows = BTreeMap::<(TableNumber, u64), Vec<Row>>::new();
    for shard in &c.shards {
        for number in (FIRST..tables.len() as u32).map(TableNumber::new) {
            let is_dropped = shard.state().is_dropped(number);
            assert_eq!(is_dropped, !left.contains_key(&number), "table {number}");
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
fn a_dropped_table_goes_away_on_all_shards_and_takes_no_more_rows() {
    let (mut dropped, mut hopeless, mut restarts) = (0, 0, 0);
    let (mut tables, mut void, mut garbage, mut kept) = (0, 0, 0, 0);
    let mut refused = [0; 2];
    let reads = Arc::new([const { AtomicUsize::new(0) }; 2]);
    for seed in seeds(400) {
        println!("seed {seed}"); // Shown only if the test fails.
        let shards = 1 + seed as usize % 4;
        let mut c = Cluster::with_memory(seed, shards, 600 << (seed % 6));
        let first = (0..FIRST).map(|n| Write::CreateTable {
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
            clients.learn(&c);
            match c.rng.below(24) {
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
                7 if c.rng.below(3) == 0 => clients.drop_some(&mut c),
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
        clients.learn(&c);
        c.check_settled();
        check(&c, &clients);
        dropped += clients.dropped.len();
        hopeless += clients.hopeless.len();
        for answer in c.answers.values() {
            match answer {
                Err(Reject::Dropped(_)) => refused[0] += 1,
                Err(Reject::TablesChanged(_)) => refused[1] += 1,
                _ => {}
            }
        }
        for i in 0..shards {
            // The log alone must lead to the same.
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
    println!("{dropped} drops, {restarts} restarts, {tables} tables, {hopeless} hopeless");
    println!("refused: {refused:?}, reads: {reads:?}, {void} writes came too late");
    println!("{garbage} entries of dropped tables are left, and {kept} others");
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
