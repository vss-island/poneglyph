//! Random transactions, compared with a model that is too simple to be wrong.
//!
//! The model keeps rows in a map and runs one transaction after another. The database has shards,
//! messages, holds, a log and restarts, and must give the same answers.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::thread;

use common::book::{Book, Paid, Transfer, id};
use common::{LITTLE_MEMORY, Rng, for_seeds};
use poneglyph::*;

/// So few that they often meet.
const KEYS: usize = 12;

fn key(n: usize) -> Uuid {
    id(n as u16 * 3 % 7, n as u64)
}

type Items = BTreeMap<Uuid, i64>;

#[derive(Default)]
struct Model {
    committed: Items,
    /// The rows as the open transaction sees them.
    now: Items,
    /// Those that it has written itself. The others can still turn out to be there at COMMIT.
    written: BTreeMap<Uuid, bool>,
    /// It has made a row that was there already.
    is_doomed: bool,
}

/// How many rows a statement has changed, or an error's code.
type Answer = Result<usize, &'static str>;
const DUPLICATE: &str = "23505";

impl Model {
    fn begin(&mut self) {
        self.now = self.committed.clone();
        self.written.clear();
        self.is_doomed = false;
    }

    fn commit(&mut self) -> Answer {
        if self.is_doomed {
            return Err(DUPLICATE);
        }
        self.committed = self.now.clone();
        Ok(0)
    }

    fn write(&mut self, key: Uuid, n: Option<i64>) {
        self.written.insert(key, n.is_some());
        match n {
            Some(n) => self.now.insert(key, n),
            None => self.now.remove(&key),
        };
    }

    fn insert(&mut self, key: Uuid, n: i64) -> Answer {
        match self.written.get(&key) {
            Some(true) => return Err(DUPLICATE),
            Some(false) => {}
            None => self.is_doomed |= self.committed.contains_key(&key),
        }
        self.write(key, Some(n));
        Ok(1)
    }

    fn matching(&self, range: &Range) -> Items {
        let rows = self.now.iter().filter(|(key, _)| range.contains(**key));
        rows.map(|(key, n)| (*key, *n)).collect()
    }
}

/// Some of the rows, by their keys.
#[derive(Debug)]
enum Range {
    All,
    In(Vec<Uuid>),
    From(Uuid),
}

impl Range {
    fn random(rng: &mut Rng) -> Self {
        match rng.below(4) {
            0 => Self::All,
            1 => Self::From(key(rng.below(KEYS))),
            _ => Self::In((0..=rng.below(3)).map(|_| key(rng.below(KEYS))).collect()),
        }
    }

    fn contains(&self, key: Uuid) -> bool {
        match self {
            Self::All => true,
            Self::In(keys) => keys.contains(&key),
            Self::From(first) => key >= *first,
        }
    }

    fn sql(&self) -> String {
        match self {
            Self::All => "true".into(),
            Self::In(keys) => {
                let keys: Vec<_> = keys.iter().map(|key| format!("'{key}'")).collect();
                format!("id IN ({})", keys.join(", "))
            }
            Self::From(first) => format!("id >= '{first}'"),
        }
    }
}

/// Runs a random statement, and compares the answers. If it is `alone`, it is a transaction by itself.
fn step(rng: &mut Rng, model: &mut Model, client: &mut Connection, alone: bool) -> Answer {
    let (sql, expected) = match rng.below(10) {
        0..4 => {
            let (key, n) = (key(rng.below(KEYS)), rng.below(100) as i64);
            let sql = format!("INSERT INTO items VALUES ('{key}', {n})");
            (sql, model.insert(key, n))
        }
        4..6 => {
            let (range, by) = (Range::random(rng), rng.below(9) as i64 - 4);
            let rows = model.matching(&range);
            for (key, n) in &rows {
                model.write(*key, Some(n + by));
            }
            let sql = format!("UPDATE items SET n = n + ({by}) WHERE {}", range.sql());
            (sql, Ok(rows.len()))
        }
        6 => {
            let range = Range::random(rng);
            let rows = model.matching(&range);
            for key in rows.keys() {
                model.write(*key, None);
            }
            (
                format!("DELETE FROM items WHERE {}", range.sql()),
                Ok(rows.len()),
            )
        }
        7 => {
            // Another key, which is often on another shard.
            let (from, to) = (key(rng.below(KEYS)), key(rng.below(KEYS)));
            let sql = format!("UPDATE items SET id = '{to}' WHERE id = '{from}'");
            let expected = match model.now.get(&from).copied() {
                Some(n) if from != to => {
                    model.write(from, None);
                    model.insert(to, n)
                }
                found => {
                    if let Some(n) = found {
                        model.write(from, Some(n));
                    }
                    Ok(usize::from(found.is_some()))
                }
            };
            (sql, expected)
        }
        _ => {
            let range = Range::random(rng);
            let sql = format!("SELECT id, n FROM items WHERE {} ORDER BY id", range.sql());
            let rows = client.run(&sql).unwrap().rows;
            let expected: Vec<_> = model.matching(&range).into_iter().collect();
            assert_eq!(to_items(&rows), expected, "{sql}");
            return Ok(rows.len());
        }
    };
    let expected = match expected {
        Ok(count) if alone => model.commit().map(|_| count),
        expected => expected,
    };
    let result = client.run(&sql);
    let found = result.as_ref().map(|rows| rows.count);
    assert_eq!(found.map_err(|e| &*e.code), expected, "{sql}: {result:?}");
    expected
}

fn to_items(rows: &[Vec<Value>]) -> Vec<(Uuid, i64)> {
    let items = rows.iter().map(|row| match row[..] {
        [Value::Uuid(id), Value::Int(n)] => (id, n),
        _ => panic!("{row:?}"),
    });
    items.collect()
}

#[test]
fn one_client_gets_the_answers_of_the_model() {
    for_seeds(16, |seed| {
        let mut rng = Rng(seed);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let on_disk = rng.one_in(2);
        let open = || {
            let database = match on_disk {
                true => Database::open_with_memory(&path, LITTLE_MEMORY).unwrap(),
                false => Database::open(&path).unwrap(),
            };
            Arc::new(database).connect().unwrap()
        };
        drop(Database::create(&path, 1 + (seed % 6) as u16).unwrap());
        let mut client = open();
        client
            .run("CREATE TABLE items (id uuid PRIMARY KEY, n bigint NOT NULL)")
            .unwrap();
        let mut model = Model::default();
        let (mut committed, mut refused) = (0, 0);
        for _ in 0..250 {
            model.begin();
            let result = match rng.below(4) {
                0 => step(&mut rng, &mut model, &mut client, true),
                1 => {
                    // Only new rows count.
                    let keys: Vec<_> = (0..1 + rng.below(4))
                        .map(|_| key(rng.below(KEYS)))
                        .collect();
                    let rows: Vec<_> = keys.iter().map(|key| format!("('{key}', 5)")).collect();
                    let mut new = 0;
                    for key in keys {
                        new += usize::from(!model.now.contains_key(&key));
                        model.now.entry(key).or_insert(5);
                    }
                    let rows = rows.join(", ");
                    let sql = format!("INSERT INTO items VALUES {rows} ON CONFLICT DO NOTHING");
                    assert_eq!(client.run(&sql).unwrap().count, new, "{sql}");
                    model.commit()
                }
                _ => {
                    client.run("BEGIN").unwrap();
                    let steps = 1 + rng.below(6);
                    let result = (0..steps)
                        .try_for_each(|_| step(&mut rng, &mut model, &mut client, false).map(drop));
                    if result.is_err() || rng.one_in(8) {
                        client.run("ROLLBACK").unwrap();
                        result.map(|()| 0)
                    } else {
                        let result = model.commit();
                        let found = client.run("COMMIT").map(|_| 0);
                        assert_eq!(
                            found.as_ref().map_err(|e| &*e.code),
                            result.as_ref().map_err(|e| *e)
                        );
                        result
                    }
                }
            };
            match result {
                Ok(_) => committed += 1,
                Err(_) => refused += 1,
            }
            if rng.one_in(50) {
                drop(client);
                client = open();
            }
            let rows = client
                .run("SELECT id, n FROM items ORDER BY id")
                .unwrap()
                .rows;
            let expected: Vec<_> = model.committed.iter().map(|(id, n)| (*id, *n)).collect();
            assert_eq!(to_items(&rows), expected);
        }
        assert!(
            committed > 20 && refused > 20,
            "{committed} committed, {refused} refused"
        );
    });
}

/// Many clients at once. The order isn't known, so this checks what is true in every order.
#[test]
fn many_clients_never_see_an_impossible_balance() {
    const CLIENTS: usize = 6;
    const ACCOUNTS: usize = 9;
    for_seeds(6, |seed| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        drop(Database::create(&path, 1 + (seed % 4) as u16).unwrap());
        let database = Arc::new(Database::open_with_memory(&path, LITTLE_MEMORY).unwrap());
        let ids: Vec<_> = (0..ACCOUNTS).map(key).collect();
        let mut book = Book::new(&database);
        book.create();
        for (n, id) in ids.iter().enumerate() {
            book.open_account(*id, (n > 0).then_some(0));
        }
        // What was sent to each account, and what of that was confirmed. The truth is between them.
        let sent: Vec<_> = ids.iter().map(|_| AtomicI64::new(0)).collect();
        let confirmed: Vec<_> = ids.iter().map(|_| AtomicI64::new(0)).collect();
        let accepted = thread::scope(|s| {
            let clients: Vec<_> = (0..CLIENTS)
                .map(|client| {
                    let (database, ids, sent, confirmed) = (&database, &ids, &sent, &confirmed);
                    s.spawn(move || {
                        let mut book = Book::new(database);
                        let mut rng = Rng(seed << 8 | client as u64);
                        let mut accepted = Vec::new();
                        let mut last = vec![0; ids.len()];
                        for n in 0..80 {
                            let (from, mut to) = (rng.below(ACCOUNTS), rng.below(ACCOUNTS));
                            if from == to {
                                to = (to + 1) % ACCOUNTS;
                            }
                            let from = if rng.one_in(3) && to != 0 { 0 } else { from };
                            let amount = 1 + rng.below(20) as i64;
                            let transfer = Transfer {
                                id: id(rng.below(8) as u16, (client as u64) << 32 | n),
                                debit: ids[from],
                                credit: ids[to],
                                amount,
                            };
                            sent[to].fetch_add(amount, Ordering::SeqCst);
                            match book.pay(transfer) {
                                Paid::Now => {
                                    confirmed[to].fetch_add(amount, Ordering::SeqCst);
                                    accepted.push(transfer);
                                }
                                Paid::TooLittle(id) => assert_eq!(id, ids[from]),
                                Paid::Before => panic!("{transfer:?} is new"),
                            }
                            let look = rng.below(ACCOUNTS);
                            let at_least = confirmed[look].load(Ordering::SeqCst);
                            let (debits, credits) = book.balance(ids[look]);
                            let at_most = sent[look].load(Ordering::SeqCst);
                            assert!((at_least..=at_most).contains(&credits), "{credits}");
                            assert!(credits >= last[look], "a balance went back");
                            last[look] = credits;
                            assert!(look == 0 || debits <= credits, "{debits} of {credits}");
                        }
                        accepted
                    })
                })
                .collect();
            let results = clients.into_iter().map(|c| c.join().unwrap());
            results.collect::<Vec<_>>().concat()
        });
        let accepted: BTreeMap<_, _> = accepted.into_iter().map(|t| (t.id, t)).collect();
        assert_eq!(book.transfers().unwrap(), accepted);
        book.check();
    });
}
