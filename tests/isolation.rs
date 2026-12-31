//! Runs small transactions at the same time, in every order that their statements can have, and
//! compares each answer with a model of what the documentation guarantees.
//!
//! `tests/model.rs` does random work with one client. Here every overlap of a few statements is tried,
//! so a bug that needs one certain order can't hide.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use common::{LITTLE_MEMORY, Rng, for_seeds};
use poneglyph::{Connection, Database, Value};

type Rows = BTreeMap<i64, i64>;

/// The key and value of every row. The third row doesn't exist.
const START: [(i64, i64); 2] = [(1, 10), (2, 20)];

#[derive(Clone, Copy, Debug)]
enum Step {
    Read,
    /// Reads one row, whether or not it is there.
    Look(i64),
    /// Reads a row that must not change until the commit.
    ReadForUpdate(i64),
    /// Adds to the value of a row.
    Add(i64, i64),
    /// The same, and shows the new row to the client.
    AddAndShow(i64, i64),
    /// Takes from the value of a row, if there is enough.
    Take(i64, i64),
    Insert(i64, i64),
    /// Inserts a row, or adds to the value of the one that is there.
    Upsert(i64, i64),
    /// The same, and shows the new row to the client.
    UpsertAndShow(i64, i64),
    /// Inserts a row, or takes from the value of the one that is there, if there is enough.
    UpsertTake(i64, i64),
    Delete(i64),
    /// Gives a row another key.
    Move(i64, i64),
    Commit,
    Rollback,
}

use Step::*;

impl Step {
    fn sql(self) -> String {
        match self {
            Read => "SELECT id, n FROM t ORDER BY id".into(),
            Look(id) => format!("SELECT id, n FROM t WHERE id = {id}"),
            ReadForUpdate(id) => format!("SELECT id, n FROM t WHERE id = {id} FOR UPDATE"),
            Add(id, n) => format!("UPDATE t SET n = n + {n} WHERE id = {id}"),
            AddAndShow(id, n) => format!("{} RETURNING id, n", Add(id, n).sql()),
            Take(id, n) => format!("UPDATE t SET n = n - {n} WHERE id = {id} AND n >= {n}"),
            Insert(id, n) => format!("INSERT INTO t VALUES ({id}, {n})"),
            Upsert(id, n) => format!(
                "{} ON CONFLICT (id) DO UPDATE SET n = t.n + excluded.n",
                Insert(id, n).sql()
            ),
            UpsertAndShow(id, n) => format!("{} RETURNING id, n", Upsert(id, n).sql()),
            UpsertTake(id, n) => format!(
                "{} ON CONFLICT (id) DO UPDATE SET n = t.n - excluded.n WHERE t.n >= excluded.n",
                Insert(id, n).sql()
            ),
            Delete(id) => format!("DELETE FROM t WHERE id = {id}"),
            Move(from, to) => format!("UPDATE t SET id = {to} WHERE id = {from}"),
            Commit => "COMMIT".into(),
            Rollback => "ROLLBACK".into(),
        }
    }
}

const DUPLICATE: &str = "23505";
const CONFLICT: &str = "40001";
const ABORTED: &str = "25P02";

#[derive(Clone, Debug, PartialEq)]
enum Answer {
    Rows(Rows),
    Changed(usize),
    /// One of these codes. Which problem is found first depends on the shards.
    Error(Vec<&'static str>),
}

/// A row that a transaction has written.
struct Own {
    value: Option<i64>,
    expects: Expects,
}

/// What must be there at the commit.
enum Expects {
    /// Inserted, so nothing.
    Nothing,
    /// The row as it was then, or none if there was none, because the client has seen what the transaction
    /// made of it.
    Version(Option<u64>),
    Changeable(Changeable),
}

/// Any row that all of these steps can change again.
struct Changeable {
    /// The row that they have changed so far, if there was one.
    version: Option<u64>,
    steps: Vec<Step>,
    /// What is inserted if there is no row at the commit.
    otherwise: Option<i64>,
}

/// What an UPDATE or DELETE makes of a row, or `None` if its condition doesn't hold.
fn changed(step: Step, n: i64) -> Option<Option<i64>> {
    match step {
        Add(_, by) | AddAndShow(_, by) | Upsert(_, by) | UpsertAndShow(_, by) => Some(Some(n + by)),
        Take(_, by) | UpsertTake(_, by) => (n >= by).then_some(Some(n - by)),
        Delete(_) => Some(None),
        _ => unreachable!("{step:?} is no such change"),
    }
}

#[derive(Default)]
struct Transaction {
    own: BTreeMap<i64, Own>,
    /// The versions of rows that must still be there at the commit.
    fixed: BTreeMap<i64, u64>,
    failed: bool,
    /// The rows that were committed when it began to read, with `REPEATABLE READ`.
    snapshot: Option<Versions>,
}

/// The value of each row, with a number that is never used again.
type Versions = BTreeMap<i64, (i64, u64)>;

struct Model {
    /// The committed rows.
    rows: Versions,
    /// Which transactions have `REPEATABLE READ`.
    repeatable: Vec<bool>,
    versions: u64,
    transactions: Vec<Transaction>,
}

impl Model {
    fn new(repeatable: &[bool]) -> Self {
        let count = repeatable.len();
        let rows = START.iter().zip(1..).map(|((id, n), v)| (*id, (*n, v)));
        Self {
            rows: rows.collect(),
            repeatable: repeatable.to_vec(),
            versions: 100,
            transactions: (0..count).map(|_| Transaction::default()).collect(),
        }
    }

    fn committed(&self) -> Rows {
        self.rows.iter().map(|(id, (n, _))| (*id, *n)).collect()
    }

    /// What others have committed, as far as the transaction sees it.
    fn of_others(&self, who: usize) -> &Versions {
        let snapshot = self.transactions[who].snapshot.as_ref();
        snapshot.unwrap_or(&self.rows)
    }

    /// Each statement sees what is committed at that moment, or at the first one, and the transaction's own changes.
    fn seen(&self, who: usize) -> Rows {
        let others = self.of_others(who).iter();
        let mut rows: Rows = others.map(|(id, (n, _))| (*id, *n)).collect();
        for (id, own) in &self.transactions[who].own {
            match own.value {
                Some(n) => rows.insert(*id, n),
                None => rows.remove(id),
            };
        }
        rows
    }

    /// The transaction has used what it made of this row, so now it needs exactly that version.
    fn pin(&mut self, who: usize, id: i64) {
        if let Some(own) = self.transactions[who].own.get_mut(&id)
            && let Expects::Changeable(changeable) = &own.expects
        {
            own.expects = Expects::Version(changeable.version);
        }
    }

    /// An UPDATE or DELETE of one row, which keeps its key. Returns what comes out, if it was found.
    fn change(&mut self, who: usize, id: i64, step: Step) -> Option<Option<i64>> {
        let found = self.seen(who).get(&id).and_then(|n| changed(step, *n));
        let Some(value) = found else {
            // The condition could hold for another version.
            self.pin(who, id);
            return None;
        };
        let otherwise = match step {
            Upsert(_, n) | UpsertAndShow(_, n) | UpsertTake(_, n) => Some(n),
            _ => None,
        };
        self.leave_open(who, id, value, step, otherwise);
        found
    }

    /// Notes a change that can be made again at the commit.
    fn leave_open(
        &mut self,
        who: usize,
        id: i64,
        value: Option<i64>,
        step: Step,
        otherwise: Option<i64>,
    ) {
        let version = self.of_others(who).get(&id).map(|(_, version)| *version);
        // With `REPEATABLE READ`, nobody else may have changed the row at all.
        let mut can_repeat = !self.repeatable[who];
        match self.transactions[who].own.get_mut(&id) {
            None => {
                let changeable = Changeable {
                    version,
                    steps: vec![step],
                    otherwise,
                };
                let expects = Expects::Changeable(changeable);
                let own = Own { value, expects };
                self.transactions[who].own.insert(id, own);
            }
            Some(own) => {
                own.value = value;
                if let Expects::Changeable(changeable) = &mut own.expects {
                    changeable.steps.push(step);
                    // The row that an earlier statement would insert is changed by this one.
                    if let Some(n) = changeable.otherwise {
                        changeable.otherwise = changed(step, n).flatten();
                        can_repeat &= changeable.otherwise.is_some();
                    }
                }
            }
        }
        if !can_repeat || self.transactions[who].fixed.contains_key(&id) {
            self.pin(who, id);
        }
    }

    /// Whether the transaction has not written this row, but relies on it.
    fn has_only_fixed(&self, who: usize, id: i64) -> bool {
        let Transaction { own, fixed, .. } = &self.transactions[who];
        fixed.contains_key(&id) && !own.contains_key(&id)
    }

    /// Returns how many rows it has inserted or changed.
    fn upsert(&mut self, who: usize, id: i64, n: i64, step: Step) -> usize {
        if self.seen(who).contains_key(&id) {
            return self.change(who, id, step).iter().count();
        }
        if self.transactions[who].own.contains_key(&id) {
            // The transaction has deleted it.
            assert!(self.insert(who, id, n));
        } else {
            self.leave_open(who, id, Some(n), step, Some(n));
        }
        1
    }

    /// Returns false if the transaction itself has such a row already.
    fn insert(&mut self, who: usize, id: i64, n: i64) -> bool {
        if self.has_only_fixed(who, id) {
            return false;
        }
        self.pin(who, id);
        let own = self.transactions[who].own.entry(id).or_insert(Own {
            value: None,
            expects: Expects::Nothing,
        });
        if own.value.is_some() {
            return false;
        }
        own.value = Some(n);
        true
    }

    fn step(&mut self, who: usize, step: Step) -> Answer {
        if self.transactions[who].failed && !matches!(step, Commit | Rollback) {
            return Answer::Error(vec![ABORTED]);
        }
        if self.repeatable[who] && !matches!(step, Commit | Rollback) {
            let now = &self.rows;
            let snapshot = &mut self.transactions[who].snapshot;
            snapshot.get_or_insert_with(|| now.clone());
        }
        let seen = self.seen(who);
        match step {
            Read => {
                for id in 1..=4 {
                    self.pin(who, id);
                }
                Answer::Rows(seen)
            }
            Look(id) => {
                self.pin(who, id);
                let found = seen.get(&id).map(|n| (id, *n));
                Answer::Rows(found.into_iter().collect())
            }
            ReadForUpdate(id) => {
                self.pin(who, id);
                let mut found = Rows::new();
                if let Some(n) = seen.get(&id) {
                    found.insert(id, *n);
                    if !self.transactions[who].own.contains_key(&id) {
                        let version = self.of_others(who)[&id].1;
                        let fixed = &mut self.transactions[who].fixed;
                        if *fixed.entry(id).or_insert(version) != version {
                            self.transactions[who].failed = true;
                            return Answer::Error(vec![CONFLICT]);
                        }
                    }
                }
                Answer::Rows(found)
            }
            Upsert(id, _) | UpsertAndShow(id, _) | UpsertTake(id, _)
                if self.has_only_fixed(who, id) && !seen.contains_key(&id) =>
            {
                self.transactions[who].failed = true;
                Answer::Error(vec![CONFLICT])
            }
            Add(id, _) | Take(id, _) | Delete(id) => {
                Answer::Changed(self.change(who, id, step).iter().count())
            }
            AddAndShow(id, _) => {
                let found = self.change(who, id, step).flatten();
                self.pin(who, id);
                Answer::Rows(found.map(|n| (id, n)).into_iter().collect())
            }
            Upsert(id, n) | UpsertTake(id, n) => Answer::Changed(self.upsert(who, id, n, step)),
            UpsertAndShow(id, n) => {
                self.upsert(who, id, n, step);
                self.pin(who, id);
                Answer::Rows([(id, self.seen(who)[&id])].into())
            }
            Insert(..) | Move(..) => {
                let (to, n) = match step {
                    Insert(id, n) => (id, n),
                    Move(from, to) => {
                        let found = self.change(who, from, Delete(from));
                        self.pin(who, from);
                        if found.is_none() {
                            return Answer::Changed(0);
                        }
                        let n = &seen[&from];
                        (to, *n)
                    }
                    _ => unreachable!(),
                };
                if self.insert(who, to, n) {
                    return Answer::Changed(1);
                }
                self.transactions[who].failed = true;
                Answer::Error(vec![DUPLICATE])
            }
            Rollback => {
                self.transactions[who] = Transaction::default();
                Answer::Changed(0)
            }
            Commit => self.commit(who),
        }
    }

    fn commit(&mut self, who: usize) -> Answer {
        let Transaction {
            mut own,
            fixed,
            failed,
            snapshot: _,
        } = std::mem::take(&mut self.transactions[who]);
        if failed {
            return Answer::Changed(0);
        }
        let mut problems = Vec::new();
        for (id, version) in fixed {
            if self.rows.get(&id).is_none_or(|(_, now)| *now != version) {
                problems.push(CONFLICT);
            }
        }
        for (id, own) in &mut own {
            let now = self.rows.get(id);
            match &own.expects {
                Expects::Nothing if now.is_some() => problems.push(DUPLICATE),
                Expects::Version(v) if now.map(|(_, now)| *now) != *v => {
                    problems.push(CONFLICT);
                }
                Expects::Changeable(Changeable {
                    otherwise: Some(n), ..
                }) if now.is_none() => own.value = Some(*n),
                Expects::Changeable(Changeable { steps, .. }) => {
                    let start = now.map(|(n, _)| *n);
                    // Outside, whether all worked so far, and inside, whether there still is a row.
                    let end = steps
                        .iter()
                        .try_fold(start, |row, step| changed(*step, row?));
                    match end {
                        Some(value) => own.value = value,
                        None => problems.push(CONFLICT),
                    }
                }
                _ => {}
            }
        }
        if !problems.is_empty() {
            return Answer::Error(problems);
        }
        for (id, own) in own {
            self.versions += 1;
            match own.value {
                Some(n) => self.rows.insert(id, (n, self.versions)),
                None => self.rows.remove(&id),
            };
        }
        Answer::Changed(0)
    }
}

fn rows_of(rows: &[Vec<Value>]) -> Rows {
    let pairs = rows.iter().map(|row| match row[..] {
        [Value::Int(id), Value::Int(n)] => (id, n),
        _ => panic!("{row:?}"),
    });
    let found: Rows = pairs.collect();
    assert_eq!(found.len(), rows.len(), "a row is there twice: {rows:?}");
    found
}

struct Setup {
    _dir: tempfile::TempDir,
    connections: Vec<Connection>,
    /// Checks the rows after all others are done, and puts them back.
    judge: Connection,
}

impl Setup {
    fn new(shards: u16, on_disk: bool, clients: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut database = Database::create(&path, shards).unwrap();
        if on_disk {
            drop(database);
            database = Database::open_with_memory(&path, LITTLE_MEMORY).unwrap();
        }
        let database = Arc::new(database);
        let connect = || database.connect().unwrap();
        let mut judge = connect();
        judge
            .run("CREATE TABLE t (id int PRIMARY KEY, n int NOT NULL)")
            .unwrap();
        Self {
            _dir: dir,
            connections: (0..clients).map(|_| connect()).collect(),
            judge,
        }
    }

    /// Runs transactions at the same time. `order` says whose statement is next.
    fn run(&mut self, transactions: &[&[Step]], order: &[usize]) {
        self.run_with(transactions, order, &vec![false; transactions.len()]);
    }

    /// The same, where some of the transactions have `REPEATABLE READ`.
    fn run_with(&mut self, transactions: &[&[Step]], order: &[usize], repeatable: &[bool]) {
        self.judge
            .run("DELETE FROM t; INSERT INTO t VALUES (1, 10), (2, 20)")
            .unwrap();
        let mut model = Model::new(repeatable);
        let mut left: Vec<_> = transactions.iter().map(|t| t.iter()).collect();
        for (connection, repeatable) in self.connections.iter_mut().zip(repeatable) {
            let begin = match repeatable {
                true => "BEGIN ISOLATION LEVEL REPEATABLE READ",
                false => "BEGIN",
            };
            connection.run(begin).unwrap();
        }
        let mut history = Vec::new();
        for who in order {
            let step = *left[*who].next().unwrap();
            let expected = model.step(*who, step);
            let found = self.connections[*who].run(&step.sql());
            let level = if repeatable[*who] {
                " (repeatable)"
            } else {
                ""
            };
            history.push(format!("{who}{level}: {} gives {found:?}", step.sql()));
            let fits = match (&expected, &found) {
                (Answer::Rows(rows), Ok(found)) => *rows == rows_of(&found.rows),
                (Answer::Changed(count), Ok(found)) => *count == found.count,
                (Answer::Error(codes), Err(e)) => codes.contains(&&*e.code),
                _ => false,
            };
            assert!(fits, "expected {expected:?} at the end of {history:#?}");
        }
        assert!(left.iter_mut().all(|steps| steps.next().is_none()));
        let found = self.judge.run(&Read.sql()).unwrap();
        assert_eq!(rows_of(&found.rows), model.committed(), "{history:#?}");
    }
}

/// All orders of the statements of two transactions that have `a` and `b` of them.
fn orders(a: usize, b: usize) -> Vec<Vec<usize>> {
    if a == 0 || b == 0 {
        return vec![[vec![0; a], vec![1; b]].concat()];
    }
    let mut all = Vec::new();
    for (first, rest) in [(0, orders(a - 1, b)), (1, orders(a, b - 1))] {
        all.extend(rest.into_iter().map(|rest| [vec![first], rest].concat()));
    }
    all
}

const TRANSACTIONS: [&[Step]; 21] = [
    &[Read, Read, Commit],
    // A payment, which changes two rows.
    &[Take(1, 8), Add(2, 8), Commit],
    &[Take(2, 15), Add(1, 15), Commit],
    &[Add(1, 1), Read, Commit],
    &[AddAndShow(2, 1), Add(1, 1), Commit],
    // Each of these goes on with what the one before has made.
    &[Add(1, 3), Take(1, 12), Delete(2), Commit],
    &[Add(1, 5), Add(2, 5), Rollback],
    &[Insert(3, 30), Read, Commit],
    &[Insert(3, 33), Delete(3), Commit],
    &[Delete(1), Insert(1, 11), Commit],
    &[Move(1, 3), Read, Commit],
    &[Delete(2), Commit],
    &[Upsert(3, 4), Upsert(1, 4), Commit],
    &[UpsertAndShow(3, 5), Commit],
    &[UpsertTake(3, 6), Take(3, 2), Add(3, 1), Commit],
    &[Upsert(2, 9), Take(2, 12), Commit],
    &[Upsert(3, 7), Delete(3), Upsert(3, 2), Commit],
    // The first two would both succeed without FOR UPDATE.
    &[ReadForUpdate(1), Take(2, 15), Commit],
    &[ReadForUpdate(2), Take(1, 8), Commit],
    &[ReadForUpdate(1), Upsert(1, 1), ReadForUpdate(1), Commit],
    &[ReadForUpdate(2), Read, Insert(2, 5), Commit],
];

#[test]
fn two_transactions_in_every_order() {
    let mut count = 0;
    for (shards, on_disk) in [(1, false), (3, true)] {
        let mut setup = Setup::new(shards, on_disk, 2);
        for (i, a) in TRANSACTIONS.iter().enumerate() {
            for b in &TRANSACTIONS[i..] {
                for order in orders(a.len(), b.len()) {
                    setup.run(&[a, b], &order);
                    for repeatable in [[true, true], [true, false], [false, true]] {
                        setup.run_with(&[a, b], &order, &repeatable);
                    }
                    count += 1;
                }
            }
        }
    }
    assert!(count > 6_000, "only {count}");
}

impl Setup {
    /// Runs transactions with `SERIALIZABLE` at the same time. Whatever those that commit have seen and left behind must
    /// be the same as if they had run one after the other, in some order. Returns how many of them have failed.
    fn run_serializable(&mut self, transactions: &[&[Step]], order: &[usize]) -> usize {
        self.judge
            .run("DELETE FROM t; INSERT INTO t VALUES (1, 10), (2, 20)")
            .unwrap();
        for connection in &mut self.connections[..transactions.len()] {
            connection
                .run("BEGIN ISOLATION LEVEL SERIALIZABLE")
                .unwrap();
        }
        let mut left: Vec<_> = transactions.iter().map(|t| t.iter()).collect();
        let mut answers = vec![Vec::new(); transactions.len()];
        let mut failed = vec![None; transactions.len()];
        let mut history = Vec::new();
        for who in order {
            let step = *left[*who].next().unwrap();
            let found = self.connections[*who].run(&step.sql());
            history.push(format!("{who}: {} gives {found:?}", step.sql()));
            match found {
                Ok(found) if found.rows.is_empty() && found.count > 0 => {
                    answers[*who].push(Answer::Changed(found.count));
                }
                Ok(found) => answers[*who].push(Answer::Rows(rows_of(&found.rows))),
                Err(e) if &*e.code == ABORTED => {}
                Err(e) => failed[*who] = Some(e.code.to_string()),
            }
        }
        let found = rows_of(&self.judge.run(&Read.sql()).unwrap().rows);
        let committed: Vec<_> = (0..transactions.len())
            .filter(|i| failed[*i].is_none())
            .collect();
        let is_like = |order: &[usize]| {
            let mut model = Model::new(&vec![false; transactions.len()]);
            let fits = order.iter().all(|who| {
                let expected = transactions[*who]
                    .iter()
                    .map(|step| model.step(*who, *step));
                let mut pairs = expected.zip(&answers[*who]);
                pairs.all(|(expected, found)| match (&expected, found) {
                    // A result without rows doesn't say which kind it is.
                    (Answer::Changed(0), Answer::Rows(rows)) => rows.is_empty(),
                    _ => expected == *found,
                })
            });
            fits && model.committed() == found
        };
        assert!(
            permutations(&committed).iter().any(|order| is_like(order)),
            "this isn't like any order of {committed:?}, with {found:?} at the end: {history:#?}"
        );
        let has_overlap = order.windows(2).filter(|w| w[0] != w[1]).count() >= transactions.len();
        for code in failed.iter().flatten() {
            assert!([CONFLICT, DUPLICATE].contains(&&**code), "{history:#?}");
            assert!(has_overlap || code == DUPLICATE, "{history:#?}");
        }
        failed.iter().flatten().count()
    }
}

fn permutations(of: &[usize]) -> Vec<Vec<usize>> {
    if of.is_empty() {
        return vec![Vec::new()];
    }
    let mut all = Vec::new();
    for (i, first) in of.iter().enumerate() {
        let rest = [&of[..i], &of[i + 1..]].concat();
        let rest = permutations(&rest).into_iter();
        all.extend(rest.map(|rest| [vec![*first], rest].concat()));
    }
    all
}

/// Decisions about other rows than those that they change, which `REPEATABLE READ` doesn't protect.
const DECISIONS: [&[Step]; 7] = [
    &[Look(1), Add(2, -5), Commit],
    &[Look(2), Add(1, -5), Commit],
    &[Look(3), Add(1, 7), Commit],
    &[Look(3), Insert(3, 1), Commit],
    &[Look(4), Insert(3, 2), Commit],
    &[Look(3), Insert(4, 2), Commit],
    &[Read, Insert(4, 3), Commit],
];

#[test]
fn serializable_transactions_are_like_one_after_the_other() {
    let mut count = 0;
    let mut failed = 0;
    let all: Vec<_> = TRANSACTIONS.iter().chain(&DECISIONS).collect();
    for (shards, on_disk) in [(1, false), (3, true)] {
        let mut setup = Setup::new(shards, on_disk, 2);
        for (i, a) in all.iter().enumerate() {
            for b in &all[i..] {
                for order in orders(a.len(), b.len()) {
                    failed += setup.run_serializable(&[a, b], &order);
                    count += 1;
                }
            }
        }
    }
    println!("{failed} transactions of {count} pairs failed");
    assert!(count > 10_000, "only {count}");
    // Most of them get in each other's way, but at most one of two may fail for that.
    assert!((count / 10..count).contains(&failed), "{failed} of {count}");
}

/// Statements that read `t` in all kinds of ways. The result of each depends on row 2 and on whether there is a row 3.
const WAYS_TO_READ: &[&str] = &[
    "SELECT (SELECT id FROM t WHERE g = x ORDER BY id DESC LIMIT 1) FROM generate_series(0, 5) x",
    "SELECT * FROM generate_series(0, 5) x CROSS JOIN LATERAL (SELECT n FROM t WHERE g = x ORDER BY id LIMIT 9) t",
    "SELECT * FROM t WHERE id IN (2, 3)",
    "SELECT * FROM t WHERE id > 1",
    "SELECT * FROM t WHERE g = 1",
    "SELECT * FROM t WHERE g IN (3, 1, 2)",
    "SELECT * FROM t WHERE g IN (-5, 1, 7)",
    "SELECT * FROM t WHERE n > 15",
    "SELECT * FROM t WHERE g + n > 20",
    "SELECT * FROM t WHERE n + 1 > 20 AND g > 0",
    "SELECT max(n + 1) FROM t WHERE g > 0",
    "SELECT * FROM t ORDER BY id DESC LIMIT 5",
    "SELECT * FROM t ORDER BY id OFFSET 1",
    "SELECT count(*) FROM t",
    "SELECT max(id) FROM t",
    "SELECT stddev(n), percentile_cont(0.5) WITHIN GROUP (ORDER BY n) FROM t",
    "SELECT g, sum(n) FROM t GROUP BY g",
    "SELECT g, sum(n) FROM t GROUP BY ROLLUP (g)",
    "SELECT g, n FROM t GROUP BY GROUPING SETS ((g), (n))",
    "SELECT DISTINCT ON (g) * FROM t ORDER BY g, n DESC",
    "SELECT id, sum(n) OVER (ORDER BY id) FROM t",
    "SELECT * FROM o JOIN t ON t.id = o.id",
    "SELECT * FROM o LEFT JOIN t ON t.g = o.id",
    "SELECT * FROM o WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.id = o.id AND n > 15)",
    "SELECT * FROM o WHERE id IN (SELECT id FROM t)",
    "SELECT id, (SELECT count(*) FROM t WHERE t.g = o.id) FROM o",
    "SELECT * FROM o, LATERAL (SELECT * FROM t WHERE t.id = o.id) x",
    "SELECT * FROM o LEFT JOIN LATERAL (SELECT max(n) FROM t WHERE t.g = o.id) x ON true",
    "SELECT ARRAY(SELECT n FROM t)",
    "WITH x AS (SELECT * FROM t) SELECT count(*) FROM x",
    "SELECT id FROM o EXCEPT SELECT id FROM t",
    "SELECT * FROM v",
    "SELECT * FROM t WHERE id IN (2, 3) FOR UPDATE",
    "SELECT * FROM t WHERE g = 1 FOR UPDATE SKIP LOCKED",
    "SELECT * FROM (SELECT * FROM t WHERE g = 1 FOR UPDATE NOWAIT) x",
    "INSERT INTO log SELECT n FROM t",
    "INSERT INTO log VALUES (1) RETURNING (SELECT sum(n) FROM t)",
    "UPDATE o SET n = t.n FROM t WHERE t.id = o.id",
    "DELETE FROM o USING t WHERE t.id = o.id",
    "MERGE INTO o USING t ON t.id = o.id WHEN MATCHED THEN UPDATE SET n = t.n",
    "DECLARE c CURSOR FOR SELECT * FROM t; FETCH ALL FROM c",
];

/// Whoever adds a new way to read rows has to note where it has looked, or the commit can't check it.
#[test]
fn every_way_to_read_is_checked_at_the_commit() {
    let changes = [
        "DELETE FROM t WHERE id = 2",
        "INSERT INTO t VALUES (3, 1, 30)",
        "TRUNCATE t",
    ];
    for shards in [1, 3] {
        let dir = tempfile::tempdir().unwrap();
        let database = Database::create(dir.path().join("db"), shards).unwrap();
        let database = Arc::new(database);
        let mut reader = database.connect().unwrap();
        let mut writer = database.connect().unwrap();
        writer
            .run(
                "CREATE TABLE t (id int PRIMARY KEY, g int, n int); CREATE INDEX ON t (g); \
                 CREATE INDEX ON t ((g + n)); CREATE INDEX ON t ((n + 1)) WHERE g > 0; \
                 CREATE TABLE o (id int PRIMARY KEY, n int); CREATE TABLE log (n int); \
                 CREATE VIEW v AS SELECT id, n FROM t WHERE g = 1",
            )
            .unwrap();
        for way in WAYS_TO_READ {
            for change in [None].into_iter().chain(changes.map(Some)) {
                writer
                    .run(
                        "DELETE FROM t; INSERT INTO t VALUES (1, 0, 10), (2, 1, 20); \
                         DELETE FROM o; INSERT INTO o VALUES (1, 0), (2, 0), (3, 0)",
                    )
                    .unwrap();
                reader.run("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
                reader.run(way).unwrap();
                if let Some(change) = change {
                    writer.run(change).unwrap();
                }
                reader.run("INSERT INTO log VALUES (0)").unwrap();
                let result = reader.run("COMMIT").map(|_| ());
                let code = result.map_err(|e| e.code.to_string());
                let expected = match change {
                    Some(_) => Err(CONFLICT.to_string()),
                    None => Ok(()),
                };
                assert_eq!(code, expected, "{way}, then {change:?}");
            }
        }
    }
}

fn database_in(dir: &tempfile::TempDir, shards: u16) -> Arc<Database> {
    Arc::new(Database::create(dir.path().join("db"), shards).unwrap())
}

/// The latest rows of each account come from an index, and the other rows aren't read. An account without rows has to stay so.
#[test]
fn looks_for_the_latest_rows_of_each_account_notice_new_ones() {
    let read = "SELECT * FROM generate_series(4, 9) a CROSS JOIN LATERAL \
                (SELECT id FROM t WHERE k = a ORDER BY id DESC LIMIT 1) t";
    for (change, matters) in [
        ("INSERT INTO t VALUES (8, 5)", true), // The first one of this account.
        ("INSERT INTO t VALUES (8, 4)", true),
        ("INSERT INTO t VALUES (8, 20)", false),
        ("DELETE FROM t WHERE id = 2", true),
        ("UPDATE t SET k = 7 WHERE id = 3", true),
        ("DELETE FROM t WHERE id = 3", false),
    ] {
        for shards in [1, 3] {
            let dir = tempfile::tempdir().unwrap();
            let database = database_in(&dir, shards);
            let mut reader = database.connect().unwrap();
            let mut writer = database.connect().unwrap();
            writer
                .run(
                    "CREATE TABLE t (id int PRIMARY KEY, k int); CREATE INDEX ON t (k); \
                     CREATE TABLE log (n int); INSERT INTO t VALUES (1, 4), (2, 4), (3, 20)",
                )
                .unwrap();
            reader.run("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
            reader.run(read).unwrap();
            writer.run(change).unwrap();
            reader.run("INSERT INTO log VALUES (0)").unwrap();
            let result = reader.run("COMMIT").map(|_| ());
            let expected = match matters {
                true => Err(CONFLICT.to_string()),
                false => Ok(()),
            };
            let code = result.map_err(|e| e.code.to_string());
            assert_eq!(code, expected, "{change}");
        }
    }
}

/// A row can also enter or leave an index with a condition, without a change of the values in it.
#[test]
fn looks_at_an_index_with_a_condition_notice_what_enters_and_leaves() {
    let read = "SELECT count(*) FROM t WHERE k = 5 AND is_open";
    for (change, matters) in [
        ("UPDATE t SET is_open = true WHERE id = 1", true),
        ("UPDATE t SET is_open = false WHERE id = 2", true),
        ("UPDATE t SET n = n + 1 WHERE id = 2", true),
        ("UPDATE t SET n = n + 1 WHERE id = 1", false),
        ("UPDATE t SET is_open = true WHERE id = 3", false),
        ("INSERT INTO t VALUES (4, 5, false, 0)", false),
        ("INSERT INTO t VALUES (4, 5, true, 0)", true),
        ("DELETE FROM t WHERE id = 1", false),
        ("DELETE FROM t WHERE id = 2", true),
    ] {
        for shards in [1, 3] {
            let dir = tempfile::tempdir().unwrap();
            let database = database_in(&dir, shards);
            let mut reader = database.connect().unwrap();
            let mut writer = database.connect().unwrap();
            writer
                .run(
                    "CREATE TABLE t (id int PRIMARY KEY, k int, is_open bool, n int); \
                     CREATE INDEX ON t (k) WHERE is_open; CREATE TABLE log (n int); \
                     INSERT INTO t VALUES (1, 5, false, 0), (2, 5, true, 0), (3, 6, false, 0)",
                )
                .unwrap();
            let mut attempt = |change: &str| {
                reader.run("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
                reader.run(read).unwrap();
                writer.run(change).unwrap();
                reader.run("INSERT INTO log VALUES (0)").unwrap();
                let result = reader.run("COMMIT").map(|_| ());
                result.map_err(|e| e.code.to_string())
            };
            // Until the index is filled, any change matters.
            let mut tries = 0;
            while attempt("UPDATE t SET n = n + 1 WHERE id = 1").is_err() {
                tries += 1;
                assert!(tries < 500, "the index isn't used");
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            let code = attempt(change);
            let expected = match matters {
                true => Err(CONFLICT.to_string()),
                false => Ok(()),
            };
            assert_eq!(code, expected, "{change}");
        }
    }
}

/// Without a savepoint, only the commit finds it.
#[test]
fn a_key_that_was_read_as_free_is_a_conflict_with_a_savepoint_too() {
    for (read, insert) in [
        (
            "SELECT * FROM t WHERE id = 2",
            "INSERT INTO t VALUES (2, 0)",
        ),
        ("SELECT * FROM t WHERE k = 7", "INSERT INTO t VALUES (3, 7)"),
    ] {
        for savepoint in ["", "SAVEPOINT a"] {
            let dir = tempfile::tempdir().unwrap();
            let database = database_in(&dir, 3);
            let mut one = database.connect().unwrap();
            let mut other = database.connect().unwrap();
            one.run(
                "CREATE TABLE t (id int PRIMARY KEY, k int UNIQUE); INSERT INTO t VALUES (1, 1)",
            )
            .unwrap();
            let mut attempt = |reads: bool| {
                one.run("BEGIN ISOLATION LEVEL SERIALIZABLE")?;
                one.run(if reads {
                    read
                } else {
                    "SELECT * FROM t WHERE id = 1"
                })?;
                if reads {
                    other.run("INSERT INTO t VALUES (2, 7)")?;
                }
                one.run(savepoint)?;
                let result = one.run(insert).and_then(|_| one.run("COMMIT"));
                if result.is_err() {
                    one.run("ROLLBACK")?;
                }
                result.map(|_| ())
            };
            let code = attempt(true).unwrap_err().code;
            assert_eq!(code, CONFLICT, "{insert} {savepoint}");
            // It was there all the time now.
            let code = attempt(false).unwrap_err().code;
            assert_eq!(code, "23505", "{insert} {savepoint}");
        }
    }
}

/// Several places in an index are read in one go, and neighbours as one. The commit checks each of them, also those without
/// a row, and nothing between them.
#[test]
fn places_without_rows_are_checked_at_the_commit() {
    for shards in [1, 3] {
        let dir = tempfile::tempdir().unwrap();
        let database = Database::create(dir.path().join("db"), shards).unwrap();
        let database = Arc::new(database);
        let mut reader = database.connect().unwrap();
        let mut writer = database.connect().unwrap();
        writer
            .run(
                "CREATE TABLE t (id int PRIMARY KEY, g int); CREATE INDEX ON t (g); \
                 CREATE TABLE o (id int PRIMARY KEY); CREATE TABLE log (n int); \
                 INSERT INTO o VALUES (1), (5), (6), (9)",
            )
            .unwrap();
        for way in [
            "SELECT * FROM t WHERE g IN (9, 6, 1, 5, 6)",
            "SELECT id, (SELECT count(*) FROM t WHERE t.g = o.id) FROM o",
        ] {
            for g in 0..=10 {
                let sql = "DELETE FROM t; INSERT INTO t VALUES (1, 1), (2, 3)";
                writer.run(sql).unwrap();
                reader.run("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
                reader.run(way).unwrap();
                let insert = format!("INSERT INTO t VALUES (3, {g})");
                writer.run(&insert).unwrap();
                reader.run("INSERT INTO log VALUES (0)").unwrap();
                let result = reader.run("COMMIT").map(|_| ());
                let code = result.map_err(|e| e.code.to_string());
                let expected = match [1, 5, 6, 9].contains(&g) {
                    true => Err(CONFLICT.to_string()),
                    false => Ok(()),
                };
                assert_eq!(code, expected, "{way}, then {g}, {shards} shards");
            }
        }
    }
}

/// Three transactions have too many orders to try them all.
#[test]
fn three_random_transactions_in_random_orders() {
    let mut setups = [(1, true), (3, false), (8, true)].map(|(n, disk)| Setup::new(n, disk, 3));
    for_seeds(400, |seed| {
        let mut rng = Rng(seed);
        let mut transactions = Vec::new();
        for _ in 0..3 {
            let mut steps = Vec::new();
            for _ in 0..1 + rng.below(4) {
                let id = 1 + rng.below(4) as i64;
                let n = 1 + rng.below(15) as i64;
                steps.push(match rng.below(17) {
                    0 => Read,
                    1 | 2 => Add(id, n),
                    3 => Take(id, n),
                    4 => Insert(id, n),
                    5 => Delete(id),
                    6 => AddAndShow(id, n),
                    7 | 8 => Upsert(id, n),
                    9 => UpsertAndShow(id, n),
                    10 => UpsertTake(id, n),
                    11..=13 => ReadForUpdate(id),
                    14 | 15 => Look(id),
                    // To another row, because one that stays isn't new.
                    _ => Move(id, id % 4 + 1),
                });
            }
            steps.push(if rng.below(6) == 0 { Rollback } else { Commit });
            transactions.push(steps);
        }
        let mut order = Vec::new();
        for (who, steps) in transactions.iter().enumerate() {
            order.extend(vec![who; steps.len()]);
        }
        for i in (1..order.len()).rev() {
            order.swap(i, rng.below(i + 1));
        }
        let transactions: Vec<_> = transactions.iter().map(|t| &**t).collect();
        setups[seed as usize % 3].run_serializable(&transactions, &order);
        let repeatable: Vec<_> = (0..3).map(|_| rng.below(2) == 0).collect();
        setups[seed as usize % 3].run_with(&transactions, &order, &repeatable);
    });
}

/// What `docs/guides/transactions.md` says about a `SELECT` before a change: it doesn't protect
/// anything, and a condition in the `UPDATE` does.
#[test]
fn only_the_condition_of_a_change_holds_at_the_commit() {
    let mut setup = Setup::new(2, false, 2);
    let unchecked: &[Step] = &[Read, Add(2, -15), Commit];
    let checked: &[Step] = &[Read, Take(2, 15), Commit];
    // Both have looked before either of them writes. The second one changes the row after the first one has
    // committed, or before that.
    for order in [[0, 1, 0, 0, 1, 1], [0, 1, 0, 1, 0, 1]] {
        for (steps, left) in [(unchecked, -10), (checked, 5)] {
            setup.run(&[steps, steps], &order);
            let found = setup.judge.run("SELECT n FROM t WHERE id = 2").unwrap();
            assert_eq!(found.rows, [[Value::Int(left)]]);
        }
    }
}

/// A client that goes away in the middle leaves nothing behind, and nobody waits for it.
#[test]
fn a_connection_that_ends_takes_its_transaction_with_it() {
    let mut setup = Setup::new(3, false, 1);
    setup
        .judge
        .run("INSERT INTO t VALUES (1, 10), (2, 20)")
        .unwrap();
    let mut gone = setup.connections.pop().unwrap();
    gone.run("BEGIN; DELETE FROM t; INSERT INTO t VALUES (3, 30)")
        .unwrap();
    drop(gone);
    setup.judge.run(&Add(1, 1).sql()).unwrap();
    let found = setup.judge.run(&Read.sql()).unwrap();
    assert_eq!(rows_of(&found.rows), Rows::from([(1, 11), (2, 20)]));
}

/// Each client counts with `MERGE`, which adds to a row or makes it, and turns other rows on and off.
#[test]
fn merges_at_the_same_time_lose_nothing() {
    const CLIENTS: usize = 6;
    let dir = tempfile::TempDir::new().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 3).unwrap());
    let mut connection = database.connect().unwrap();
    for sql in [
        "CREATE TABLE counts (id int PRIMARY KEY, n int NOT NULL)",
        "CREATE TABLE lights (id int PRIMARY KEY)",
    ] {
        connection.run(sql).unwrap();
    }
    let count = "MERGE INTO counts c USING generate_series($1::int, $1 + 2) AS i ON c.id = i
         WHEN MATCHED THEN UPDATE SET n = n + 1 WHEN NOT MATCHED THEN INSERT VALUES (i, 1)";
    let switch = "MERGE INTO lights l USING generate_series($1::int, $1 + 2) AS i ON l.id = i
         WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (i)";
    let done: Vec<[Rows; 2]> = std::thread::scope(|scope| {
        let work = |client: usize| {
            let database = &database;
            move || {
                let mut rng = Rng(client as u64 + 1);
                let mut connection = database.connect().unwrap();
                let mut done = [Rows::new(), Rows::new()];
                for _ in 0..150 {
                    let first = rng.below(6) as i64;
                    let kind = rng.below(2);
                    let sql = [count, switch][kind].replace("$1", &first.to_string());
                    let in_steps = rng.below(3) == 0;
                    loop {
                        if in_steps {
                            connection.run("BEGIN").unwrap();
                        }
                        let result = connection.run(&sql).and_then(|answer| {
                            assert_eq!(answer.count, 3);
                            match in_steps {
                                true => connection.run("COMMIT").map(|_| ()),
                                false => Ok(()),
                            }
                        });
                        let Err(e) = result else {
                            break;
                        };
                        // Somebody else has changed a row, or inserted it.
                        assert!(
                            ["40001", "23505"].contains(&e.code.to_string().as_str()),
                            "{e:?}"
                        );
                        let _ = connection.run("ROLLBACK");
                    }
                    for id in first..first + 3 {
                        *done[kind].entry(id).or_default() += 1;
                    }
                }
                done
            }
        };
        let threads: Vec<_> = (0..CLIENTS).map(|n| scope.spawn(work(n))).collect();
        let joined = threads.into_iter().map(|thread| thread.join().unwrap());
        joined.collect()
    });
    let mut wanted = [Rows::new(), Rows::new()];
    for (kind, rows) in done
        .into_iter()
        .flat_map(|done| done.into_iter().enumerate())
    {
        for (id, n) in rows {
            *wanted[kind].entry(id).or_default() += n;
        }
    }
    let [counts, mut lights] = wanted;
    let found = connection.run("SELECT id, n FROM counts").unwrap().rows;
    assert_eq!(rows_of(&found), counts);
    lights.retain(|_, n| *n % 2 == 1);
    let found = connection.run("SELECT id, 1 FROM lights").unwrap().rows;
    assert_eq!(
        rows_of(&found),
        lights.into_keys().map(|id| (id, 1)).collect()
    );
}

/// A column that is worked out from others is right whoever changes them, and also in rows from before it was there.
#[test]
fn generated_columns_follow_every_change() {
    const CLIENTS: i64 = 6;
    let dir = tempfile::TempDir::new().unwrap();
    let database = Arc::new(Database::create(dir.path().join("db"), 3).unwrap());
    let mut connection = database.connect().unwrap();
    for sql in [
        "CREATE TABLE t (id int PRIMARY KEY, n int NOT NULL, twice int GENERATED ALWAYS AS (n * 2) STORED)",
        "CREATE INDEX ON t (twice)",
        "INSERT INTO t SELECT i, 0 FROM generate_series(1, 8) i",
    ] {
        connection.run(sql).unwrap();
    }
    let added = std::thread::scope(|scope| {
        let work = |client: i64| {
            let database = &database;
            move || {
                let mut rng = Rng(client as u64 + 1);
                let mut connection = database.connect().unwrap();
                let mut added = 0;
                for _ in 0..200 {
                    let id = 1 + rng.below(8);
                    let sql = match rng.below(3) {
                        0 => format!("UPDATE t SET n = n + 1 WHERE id = {id}"),
                        1 => format!("UPDATE t SET n = n + 1 WHERE id = {id} RETURNING n, twice"),
                        _ => format!(
                            "INSERT INTO t VALUES ({id}, 0) ON CONFLICT (id) DO UPDATE SET n = t.n + 1"
                        ),
                    };
                    let is_in_steps = rng.below(2) == 0;
                    if is_in_steps {
                        connection.run("BEGIN").unwrap();
                    }
                    let mut result = connection.run(&sql);
                    if is_in_steps {
                        result = result.and_then(|_| connection.run("COMMIT"));
                    }
                    match result {
                        Ok(_) => added += 1,
                        Err(e) => {
                            assert_eq!(e.code, "40001", "{e:?}");
                            let _ = connection.run("ROLLBACK");
                        }
                    }
                }
                added
            }
        };
        let threads: Vec<_> = (0..CLIENTS).map(|n| scope.spawn(work(n))).collect();
        std::thread::sleep(std::time::Duration::from_millis(20));
        let later = "ALTER TABLE t ADD COLUMN more int GENERATED ALWAYS AS (n + 1) STORED";
        while let Err(e) = connection.run(later) {
            assert_eq!(e.code, "40001", "{e:?}");
        }
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .sum::<i64>()
    });
    let sql = "SELECT sum(n), count(*) FILTER (WHERE twice = n * 2 AND more = n + 1) FROM t";
    let found = connection.run(sql).unwrap().rows;
    assert_eq!(found, [[Value::Int(added), Value::Int(8)]]);
    let by_index =
        "SELECT count(*) FROM t a JOIN t b ON a.twice = b.n * 2 AND a.id = b.id WHERE a.twice >= 0";
    let found = connection.run(by_index).unwrap().rows;
    assert_eq!(found, [[Value::Int(8)]]);
}
