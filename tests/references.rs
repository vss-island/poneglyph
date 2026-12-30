//! Foreign keys when several clients work at the same time. What one client gets is in
//! `tests/slt/references.slt`, whose answers are those of Postgres.

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use common::{LITTLE_MEMORY, Rng};
use poneglyph::{Connection, Database, Value};

const TABLES: &str = "
    CREATE TABLE parents (id int PRIMARY KEY, n int NOT NULL);
    CREATE TABLE children (id int PRIMARY KEY, parent int REFERENCES parents (id), n int NOT NULL)";

/// Foreign keys refer to a primary key or to another unique column. Then `parents` has a hidden key.
const KEYS: [&str; 2] = ["PRIMARY KEY", "UNIQUE"];

const START: &str = "
    DELETE FROM children;
    DELETE FROM parents;
    INSERT INTO parents VALUES (1, 0), (2, 0), (3, 0);
    INSERT INTO children VALUES (10, 1, 0)";

const PARENTS: &str = "SELECT id, n FROM parents ORDER BY id";
const CHILDREN: &str = "SELECT id, parent, n FROM children ORDER BY id";
const ORPHANS: &str = "SELECT c.id, c.parent FROM children c LEFT JOIN parents p ON p.id = c.parent \
                       WHERE p.id IS NULL AND c.parent IS NOT NULL";

/// Then the foreign key only has to hold at the commit.
const DEFERRED: &str = "
    ALTER TABLE children DROP CONSTRAINT children_parent_fkey;
    ALTER TABLE children ADD FOREIGN KEY (parent) REFERENCES parents (id) DEFERRABLE INITIALLY DEFERRED";

/// Then nothing keeps a row from being deleted.
const ACTIONS: [&str; 3] = [
    "ON DELETE CASCADE ON UPDATE CASCADE",
    "ON DELETE SET NULL ON UPDATE SET NULL",
    "ON DELETE CASCADE ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED",
];

fn with_action(action: &str) -> String {
    format!(
        "ALTER TABLE children DROP CONSTRAINT children_parent_fkey; \
         ALTER TABLE children ADD FOREIGN KEY (parent) REFERENCES parents (id) {action}"
    )
}

fn database(key: &str, shards: u16, on_disk: bool) -> (tempfile::TempDir, Arc<Database>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut database = Database::create(&path, shards).unwrap();
    if on_disk {
        drop(database);
        database = Database::open_with_memory(&path, LITTLE_MEMORY).unwrap();
    }
    let database = Arc::new(database);
    let tables = TABLES.replacen("PRIMARY KEY", key, 1);
    database.connect().unwrap().run(&tables).unwrap();
    (dir, database)
}

fn contents(connection: &mut Connection) -> [Vec<Vec<Value>>; 2] {
    [PARENTS, CHILDREN].map(|sql| connection.run(sql).unwrap().rows)
}

/// None of them can miss a row that another one adds.
const TRANSACTIONS: [&[&str]; 17] = [
    &["INSERT INTO children VALUES (11, 2, 0)"],
    &["INSERT INTO children VALUES (12, 1, 0), (13, 3, 0)"],
    &[
        "UPDATE parents SET n = n + 1 WHERE id = 2",
        "INSERT INTO children VALUES (14, 2, 0)",
    ],
    &["UPDATE children SET parent = 2 WHERE id = 10"],
    &["UPDATE children SET n = n + 1 WHERE id = 10"],
    &["DELETE FROM parents WHERE id = 2"],
    &["DELETE FROM parents WHERE id = 1"],
    &[
        "DELETE FROM children WHERE id = 10",
        "DELETE FROM parents WHERE id < 3",
    ],
    &["UPDATE parents SET id = 5 WHERE id = 2"],
    &[
        "UPDATE parents SET n = 7 WHERE id = 3",
        "SELECT n FROM parents",
    ],
    REPLACED,
    &[
        "INSERT INTO parents VALUES (4, 0)",
        "INSERT INTO children VALUES (16, 4, 0)",
    ],
    &[
        "INSERT INTO parents VALUES (2, 0) ON CONFLICT DO NOTHING",
        "INSERT INTO children VALUES (17, 2, 0)",
    ],
    &["INSERT INTO children VALUES (10, 3, 5) ON CONFLICT (id) DO UPDATE SET n = excluded.n"],
    &["INSERT INTO children VALUES (18, 2, 5) ON CONFLICT (id) DO UPDATE SET parent = 3"],
    &["DELETE FROM parents WHERE id IN (2, 3)"],
    // By the time of the DELETE, the child can have got another parent, which this one doesn't see.
    &[
        "UPDATE children SET n = n + 1 WHERE id = 10",
        "DELETE FROM parents WHERE id = 2",
    ],
];

/// Whether a row that refers to the old one is there while it is gone doesn't matter in the end.
const REPLACED: &[&str] = &[
    "DELETE FROM parents WHERE id = 2",
    "INSERT INTO parents VALUES (2, 9)",
    "INSERT INTO children VALUES (15, 2, 0)",
];
const REPLACED_AT_ONCE: &[&str] = &[
    "INSERT INTO parents VALUES (2, 9) ON CONFLICT (id) DO UPDATE SET n = 9",
    REPLACED[2],
];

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

/// These need a deferred foreign key.
const WAITING: [&[&str]; 4] = [
    &[
        "DELETE FROM parents WHERE id = 1",
        "DELETE FROM children WHERE id = 10",
    ],
    &[
        "DELETE FROM parents WHERE id = 1",
        "UPDATE children SET parent = 2 WHERE id = 10",
    ],
    &[
        "INSERT INTO children VALUES (19, 6, 0)",
        "INSERT INTO parents VALUES (6, 0)",
    ],
    &[
        "DELETE FROM parents WHERE id = 1",
        "INSERT INTO parents VALUES (1, 9)",
    ],
];

/// Whatever the order, the result is as if the transactions that were made had run one after another.
#[test]
fn two_transactions_in_every_order() {
    in_every_order(KEYS[0], &TRANSACTIONS, "");
}

#[test]
fn two_transactions_in_every_order_with_a_unique_column() {
    in_every_order(KEYS[1], &TRANSACTIONS, "");
}

#[test]
fn two_transactions_in_every_order_with_a_deferred_key() {
    let transactions = [&TRANSACTIONS[..], &WAITING].concat();
    in_every_order(KEYS[0], &transactions, DEFERRED);
}

#[test]
fn two_transactions_in_every_order_with_a_deferred_key_to_a_unique_column() {
    let transactions = [&TRANSACTIONS[..], &WAITING].concat();
    in_every_order(KEYS[1], &transactions, DEFERRED);
}

#[test]
fn two_transactions_in_every_order_with_deletions_of_both() {
    for key in KEYS {
        in_every_order(key, &TRANSACTIONS, &with_action(ACTIONS[0]));
    }
}

#[test]
fn two_transactions_in_every_order_with_references_that_become_null() {
    for key in KEYS {
        in_every_order(key, &TRANSACTIONS, &with_action(ACTIONS[1]));
    }
}

fn in_every_order(key: &str, transactions: &[&[&str]], change: &str) {
    let has_actions = ACTIONS.iter().any(|action| change.contains(action));
    let (mut made, mut refused) = (0, 0);
    for (shards, on_disk) in [(1, false), (3, true)] {
        let (_dir, database) = database(key, shards, on_disk);
        let mut clients = [(); 2].map(|()| database.connect().unwrap());
        let mut judge = database.connect().unwrap();
        judge.run(change).unwrap();
        for (i, a) in transactions.iter().enumerate() {
            for b in &transactions[i..] {
                for order in orders(a.len() + 1, b.len() + 1) {
                    judge.run(START).unwrap();
                    clients.iter_mut().for_each(|c| {
                        c.run("BEGIN").unwrap();
                    });
                    let mut steps = [a, b].map(|t| t.iter().chain(&["COMMIT"]));
                    let mut history = Vec::new();
                    let mut committed = Vec::new();
                    let mut failed = [false; 2];
                    for who in order {
                        let sql = steps[who].next().unwrap();
                        let result = clients[who].run(sql);
                        history.push(format!("{who}: {sql} gives {result:?}"));
                        match result {
                            Err(e) => {
                                let codes = ["23503", "23505", "40001", "25P02"];
                                assert!(codes.contains(&&*e.code), "{history:#?}");
                                failed[who] = true;
                            }
                            Ok(_) if *sql == "COMMIT" && !failed[who] => committed.push(who),
                            Ok(_) => {}
                        }
                    }
                    let found = contents(&mut judge);
                    assert!(judge.run(ORPHANS).unwrap().rows.is_empty(), "{history:#?}");
                    let mut replay = |order: &[usize]| {
                        judge.run(START).unwrap();
                        for who in order {
                            let mut statements = [a, b][*who];
                            if *statements == REPLACED && !has_actions {
                                statements = &REPLACED_AT_ONCE;
                            }
                            for sql in ["BEGIN"].iter().chain(statements.iter()).chain(&["COMMIT"])
                            {
                                let result = judge.run(sql);
                                assert!(
                                    result.is_ok(),
                                    "{sql} gives {result:?} after {history:#?}"
                                );
                            }
                        }
                        contents(&mut judge)
                    };
                    // A row that refers to the new one can be there before the old one is gone.
                    let is_replaced = has_actions && [a, b].iter().any(|t| **t == REPLACED);
                    if replay(&committed) != found {
                        assert!(
                            is_replaced && committed.len() == 2,
                            "{found:?} after {history:#?}"
                        );
                        committed.reverse();
                        assert_eq!(replay(&committed), found, "{history:#?}");
                    }
                    made += committed.len();
                    refused += 2 - committed.len();
                }
            }
        }
    }
    assert!(made > 1_000 && refused > 500, "{made} made, {refused} not");
}

/// New rows don't get in the way of each other, nor of changes of the row that they refer to.
#[test]
fn rows_can_refer_to_a_row_while_it_changes() {
    for key in KEYS {
        let (_dir, database) = database(key, 4, false);
        let mut judge = database.connect().unwrap();
        judge.run("INSERT INTO parents VALUES (1, 0)").unwrap();
        std::thread::scope(|scope| {
            for client in 0..8 {
                let mut connection = database.connect().unwrap();
                scope.spawn(move || {
                    for n in 0..200 {
                        let id = client * 1_000 + n;
                        let sql = format!(
                            "BEGIN; INSERT INTO children VALUES ({id}, 1, 5); \
                         UPDATE parents SET n = n + 5 WHERE id = 1; COMMIT"
                        );
                        connection.run(&sql).unwrap();
                    }
                });
            }
        });
        let sum = judge.run("SELECT sum(n) FROM children").unwrap().rows;
        let found = judge.run("SELECT n FROM parents").unwrap().rows;
        assert_eq!(found, [[Value::Int(8_000)]]);
        assert_eq!(sum[0][0].to_string(), "8000");
    }
}

/// Some clients make and delete rows that others refer to at the same time, also from tables that are new.
#[test]
fn nothing_refers_to_a_row_that_was_deleted() {
    changes_of_several_clients(KEYS[0]);
}

#[test]
fn nothing_refers_to_a_unique_value_that_was_deleted() {
    changes_of_several_clients(KEYS[1]);
}

fn changes_of_several_clients(key: &str) {
    let mut cases = vec![
        (1, false, String::new()),
        (5, true, String::new()),
        (5, false, DEFERRED.into()),
    ];
    cases.extend(ACTIONS.map(|action| (5, false, with_action(action))));
    for (shards, on_disk, change) in cases {
        let (_dir, database) = database(key, shards, on_disk);
        database.connect().unwrap().run(&change).unwrap();
        let is_deferred = change == DEFERRED;
        let is_done = AtomicBool::new(false);
        let counts = [(); 3].map(|()| AtomicUsize::new(0));
        std::thread::scope(|scope| {
            let (is_done, counts) = (&is_done, &counts);
            let workers: Vec<_> = (0..6u64)
                .map(|client| {
                    let mut c = database.connect().unwrap();
                    scope.spawn(move || {
                        let mut rng = Rng(client + 1);
                        for n in 0..400u64 {
                            let (id, new) = (rng.below(12), client * 10_000 + n);
                            let other = rng.below(12);
                            let (sql, count) = match rng.below(9) {
                                0 | 1 => (format!("INSERT INTO children VALUES ({new}, {id}, 0)"), 0),
                                2 => (format!("UPDATE children SET parent = {id} WHERE id IN (SELECT_ID)").replace("SELECT_ID", &(new - rng.below(5).min(n as usize) as u64).to_string()), 0),
                                3 => (format!("INSERT INTO parents VALUES ({id}, 0) ON CONFLICT DO NOTHING"), 1),
                                4 => (format!("BEGIN; INSERT INTO parents VALUES ({id}, 0) ON CONFLICT DO NOTHING; INSERT INTO children VALUES ({new}, {id}, 1); COMMIT"), 1),
                                5 => (format!("DELETE FROM parents WHERE id = {id}"), 2),
                                6 => (format!("DELETE FROM parents WHERE id IN ({id}, {other}, 9)"), 2),
                                7 => (format!("DELETE FROM children WHERE parent = {id}"), 1),
                                _ if is_deferred => (format!("BEGIN; DELETE FROM parents WHERE id = {id}; DELETE FROM children WHERE parent = {id}; COMMIT"), 2),
                                _ => (format!("BEGIN; DELETE FROM children WHERE parent = {id}; DELETE FROM parents WHERE id = {id}; COMMIT"), 2),
                            };
                            match c.run(&sql) {
                                Ok(_) => {
                                    counts[count].fetch_add(1, Ordering::Relaxed);
                                }
                                Err(e) => {
                                    let codes = ["23503", "23505", "40001"];
                                    assert!(codes.contains(&&*e.code), "{sql}: {e:?}");
                                    c.run("ROLLBACK").unwrap();
                                }
                            }
                        }
                    })
                })
                .collect();
            let mut c = database.connect().unwrap();
            let creator = scope.spawn(move || {
                let mut n = 0;
                // Whoever deletes a row has to look into all of them.
                while !is_done.load(Ordering::Relaxed) && n < 60 {
                    n += 1;
                    let table = format!("CREATE TABLE new_{n} (id int PRIMARY KEY, p int REFERENCES parents (id))");
                    c.run(&table).unwrap();
                    for id in 0..12 {
                        let _ = c.run(&format!("INSERT INTO new_{n} VALUES ({id}, {id})"));
                    }
                    let orphans = c.run(&format!(
                        "SELECT c.id FROM new_{n} c LEFT JOIN parents p ON p.id = c.p WHERE p.id IS NULL"
                    ));
                    assert_eq!(orphans.unwrap().rows.len(), 0, "in new_{n}");
                    assert_eq!(c.run(ORPHANS).unwrap().rows.len(), 0);
                    c.run(&format!("DELETE FROM new_{n}")).unwrap();
                }
                n
            });
            for worker in workers {
                worker.join().unwrap();
            }
            is_done.store(true, Ordering::Relaxed);
            assert!(creator.join().unwrap() > 1);
        });
        let mut judge = database.connect().unwrap();
        assert_eq!(judge.run(ORPHANS).unwrap().rows.len(), 0);
        let counts = counts.map(AtomicUsize::into_inner);
        // How many parents have no children when somebody deletes them is up to chance, usually 100 to 200.
        assert!(counts.iter().all(|n| *n > 20), "{counts:?}");
    }
}

/// A transaction makes a table together with rows, while somebody else deletes the row that these refer to.
#[test]
fn a_deletion_finds_the_rows_that_come_with_a_new_table() {
    for key in KEYS {
        let (_dir, database) = database(key, 4, false);
        let mut a = database.connect().unwrap();
        let mut b = database.connect().unwrap();
        let barrier = std::sync::Barrier::new(2);
        let mut refused = [0; 2];
        for n in 0..500 {
            a.run(&format!("INSERT INTO parents VALUES ({n}, 0)"))
                .unwrap();
            let sql = format!(
                "BEGIN; CREATE TABLE new (id int PRIMARY KEY, parent int REFERENCES parents (id)); \
             INSERT INTO new VALUES (1, {n})"
            );
            a.run(&sql).unwrap();
            let results = std::thread::scope(|scope| {
                let made = scope.spawn(|| {
                    barrier.wait();
                    a.run("COMMIT")
                });
                barrier.wait();
                // The new table is there before its client hears of it.
                std::thread::sleep(std::time::Duration::from_micros(n % 50 * 40));
                let deleted = b.run(&format!("DELETE FROM parents WHERE id = {n}"));
                [made.join().unwrap(), deleted]
            });
            for (result, refused) in results.iter().zip(&mut refused) {
                if let Err(e) = result {
                    assert!(["23503", "40001"].contains(&&*e.code), "{e:?}");
                    *refused += 1;
                }
            }
            let is_left = results[1].is_err();
            assert!(is_left || results[0].is_err(), "row {n} is missing");
            a.run("ROLLBACK; DROP TABLE IF EXISTS new").unwrap();
        }
        // Who is first is up to chance.
        println!("refused: {refused:?}");
    }
}

/// With many rows at once, the rows that refer to them are found in another way.
#[test]
fn many_rows_can_be_deleted_at_once() {
    for key in KEYS {
        let (_dir, database) = database(key, 3, false);
        let mut c = database.connect().unwrap();
        let rows = |rows: &mut dyn Iterator<Item = String>| rows.collect::<Vec<_>>().join(", ");
        let parents = rows(&mut (0..500).map(|n| format!("({n}, 0)")));
        let children = rows(&mut (0..1_000).map(|n| format!("({n}, {}, 0)", n % 2 * (n % 250))));
        c.run(&format!("INSERT INTO parents VALUES {parents}"))
            .unwrap();
        c.run(&format!("INSERT INTO children VALUES {children}"))
            .unwrap();
        let used: BTreeSet<_> = (0..1_000).map(|n| n % 2 * (n % 250)).collect();
        let e = c.run("DELETE FROM parents").unwrap_err();
        assert_eq!(e.code, "23503", "{e:?}");
        let e = c.run("DELETE FROM parents WHERE id > 248").unwrap_err();
        assert!(
            e.message
                .ends_with("which refers to \"parents\" (id)=(249)"),
            "{e:?}"
        );
        assert_eq!(
            c.run("DELETE FROM parents WHERE id > 249").unwrap().count,
            250
        );
        let unused = "DELETE FROM parents WHERE id % 2 = 0 AND id > 0";
        assert_eq!(c.run(unused).unwrap().count, 124);
        let left = c.run("SELECT count(*) FROM parents").unwrap();
        assert_eq!(left.rows, [[Value::Int(used.len() as i64)]]);
    }
}

/// A shard forgets which rows were referred to when it closes, and then doesn't trust anybody who has looked
/// before that.
#[test]
fn a_deletion_works_after_a_restart() {
    for key in KEYS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let run = |db: &Arc<Database>, sql: &str| db.connect().unwrap().run(sql).map(|o| o.count);
        let database = Arc::new(Database::create(&path, 3).unwrap());
        run(&database, &TABLES.replacen("PRIMARY KEY", key, 1)).unwrap();
        run(&database, START).unwrap();
        drop(database);
        for _ in 0..2 {
            let database = Arc::new(Database::open_with_memory(&path, LITTLE_MEMORY).unwrap());
            let code = run(&database, "DELETE FROM parents WHERE id = 1")
                .unwrap_err()
                .code;
            assert_eq!(code, "23503");
            run(&database, "INSERT INTO parents VALUES (7, 0)").unwrap();
            run(&database, "INSERT INTO children VALUES (70, 7, 0)").unwrap();
            run(&database, "DELETE FROM children WHERE id = 70").unwrap();
            assert_eq!(
                run(&database, "DELETE FROM parents WHERE id = 7").unwrap(),
                1
            );
        }
    }
}
