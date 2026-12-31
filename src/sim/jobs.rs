//! What others do between the steps of a large change, see `src/shard/job.rs`.

use super::*;
use crate::looks::Look;
use crate::types::Redefined;

impl Cluster {
    /// Lets a shard begin with the next message in its inbox as a job.
    fn begin_job(&mut self, shard: usize, now: Time) {
        let input = self.inboxes[shard].pop_front().unwrap();
        let ready = Ready::new(input, self.shard_count());
        self.batch(shard, |shard| shard.begin_unwritten(ready, now))
            .unwrap();
        assert!(self.shards[shard].has_job());
        self.end_step(shard).unwrap();
    }

    /// Does one step of it.
    fn go_on(&mut self, shard: usize, now: Time) {
        self.batch(shard, |shard| shard.go_on_unwritten(now))
            .unwrap();
        self.end_step(shard).unwrap();
    }

    fn take(&mut self, shard: usize, input: Input<Token>, now: Time) {
        self.shards[shard].handle([input], now).unwrap();
        self.end_step(shard).unwrap();
    }
}

/// The hold of a job can be older than what others have confirmed since. Once the job makes its rows, a read that waited for
/// something else must still see that.
#[test]
fn a_read_that_waits_beside_a_job_sees_what_was_confirmed_before_it() {
    let mut c = Cluster::new(1, 2);
    c.submit(all_of([insert(0, 1, 10), insert(1, 1, 10)]));
    c.step(0, 1).unwrap();
    c.step(1, 1).unwrap();
    c.step(0, 1).unwrap();
    // Shard 0 has decided, and shard 1 will only hear of it later.
    let decision = c.inboxes[1].pop_front().unwrap();
    assert!(c.shards[1].state().has_holds());

    let now = Time::new(1_000_000);
    c.submit(all_of([2, 3, 4].map(|n| insert(1, n, 10))));
    c.begin_job(1, now);
    c.go_on(1, now);
    let (_, small) = c.send(all_of([insert(1, 5, 10)]));
    c.take(1, small, now);
    assert!(c.acknowledged.contains_key(&row_key(1, 5)));

    let seen = Arc::new(Mutex::new(None));
    let result = Arc::clone(&seen);
    let run = Box::new(move |state: Result<&State, ShardId>, _: &Pace| {
        let state = state.unwrap();
        let at = state.latest_time(None);
        let is_there = |n| state.row_at(&row_key(1, n), at).unwrap().is_some();
        *lock(&result) = Some([1, 2, 3, 4, 5].map(is_there));
        None
    });
    let scope = Scope::All;
    c.take(1, Input::Read { scope, run }, now);
    while !c.shards[1].state().is_posting() {
        c.go_on(1, now);
    }
    c.go_on(1, now);
    assert!(c.shards[1].state().is_posting() && lock(&seen).is_none());
    c.take(1, decision, now);
    while c.shards[1].has_job() {
        c.go_on(1, now);
    }
    let [first, large @ .., small] = lock(&seen).take().expect("nothing is left to wait for");
    assert!(first && small, "{first} {small}");
    assert!(large == [true; 3] || large == [false; 3], "{large:?}");
}

/// Makes two tables, `a` and `b`.
fn with_tables(shards: usize) -> Cluster {
    let mut c = Cluster::new(1, shards);
    let tables = ["a", "b"].map(|name| Write::CreateTable {
        number: None,
        name: name.into(),
        definition: [1].into(),
        needs: Vec::new(),
    });
    c.submit(all_of(tables));
    c.settle();
    c
}

/// A new row of one of them.
fn row_of(table: u32, place: u16, n: u8) -> Write {
    Write::InsertRow {
        key: RowKey {
            table: TableNumber::new(table),
            place: RowPlace::new(place),
            key: [n].into(),
        },
        value: numbers(&[0, i64::from(n), 1]),
    }
}

/// Gives table `a` a new definition.
fn alter_a(c: &Cluster) -> Transaction {
    let changes = (0..c.shards.len() as u16).map(|shard| Write::ChangeTables {
        shard: ShardId(shard),
        dropped: Vec::new(),
        redefined: vec![Redefined {
            number: TableNumber::new(0),
            name: "a".into(),
            definition: [2].into(),
        }],
        changes: crate::state::changes(c.shards[0].state().tables()),
    });
    all_of(changes.collect::<Vec<_>>())
}

/// Whoever adds a constraint to a table looks at its rows once all transactions have ended that knew only the old definition. A
/// job that has only checked its rows of that table must not make them after that.
#[test]
fn a_job_notices_a_table_that_changes_between_its_steps() {
    let mut c = with_tables(1);
    let now = Time::new(1_000_000);
    let token = c.sent.len();
    c.submit(all_of([row_of(0, 0, 1), row_of(1, 0, 1), row_of(1, 0, 2)]));
    c.begin_job(0, now);
    c.go_on(0, now);
    let change = alter_a(&c);
    let (_, change) = c.send(change);
    c.take(0, change, now);
    assert!(matches!(c.answers.get(&(token + 1)), Some(Ok(_))));
    while c.shards[0].has_job() {
        c.go_on(0, now);
    }
    assert_eq!(c.answers.get(&token), Some(&Err(Reject::Outdated(0))));
    assert!(!c.shards[0].state().has_holds());
}

/// A `SERIALIZABLE` transaction asks whether anything has changed where it has looked. It must wait for a job that has only
/// checked its rows there, because it would come before the job otherwise, and may not have seen it.
#[test]
fn a_look_at_many_rows_waits_for_a_job_that_holds_some_of_them() {
    let mut c = Cluster::new(1, 2);
    // Each shard first has to go through its log.
    c.settle();
    c.step(0, 1).unwrap();
    c.step(1, 1).unwrap();
    let now = Time::new(1_000_000);
    let since = c.shards[1].seen().unwrap();
    let large = c.sent.len();
    c.submit(all_of([1, 2, 3].map(|n| insert(1, n, 10))));
    c.begin_job(1, now);
    c.go_on(1, now);
    // Only the first row is held, and the look isn't about the others.
    let reread = Write::Reread {
        shard: ShardId(1),
        since,
        looks: [Look::Rows {
            table: ROWS,
            range: RowRange {
                start: [].into(),
                end: Some(row_key(1, 2).key.to_vec()),
            },
        }]
        .into(),
    };
    let small = c.sent.len();
    let (_, input) = c.send(all_of([insert(0, 1, 10), reread]));
    c.take(0, input, now);
    let prepare = c.inboxes[1].pop_front().unwrap();
    c.take(1, prepare, now);
    while c.shards[1].has_job() {
        c.go_on(1, now);
    }
    c.settle();
    assert!(matches!(c.answers.get(&large), Some(Ok(_))));
    assert_eq!(c.answers.get(&small), Some(&Err(Reject::ReadChanged(1))));
}

/// Only the coordinator has rows of the table, and the other shard gets its part after the change and finds nothing wrong with it.
/// So the transaction is made, but whoever has changed the table can wait for that.
#[test]
fn whoever_changes_a_table_can_wait_for_what_its_coordinator_holds() {
    for is_large in [false, true] {
        let mut c = with_tables(2);
        let now = Time::new(1_000_000);
        let token = c.sent.len();
        c.submit(all_of([
            row_of(0, 0, 1),
            row_of(0, 0, 2),
            row_of(0, 0, 3),
            row_of(1, 1, 1),
        ]));
        c.step(0, 1).unwrap();
        let part = c.inboxes[1].pop_front().unwrap();
        let change = alter_a(&c);
        c.submit(change);
        c.drain();
        assert!(matches!(c.answers.get(&(token + 1)), Some(Ok(_))));

        c.take(1, part, now);
        assert!(c.shards[1].state().has_holds(), "it has nothing against it");
        let vote = c.inboxes[0].pop_front().unwrap();
        // This is what `HoldsHaveEnded` waits for.
        assert!(c.shards[0].settled(&Scope::All).is_none());
        match is_large {
            false => c.take(0, vote, now),
            true => {
                let ready = Ready::new(vote, c.shard_count());
                c.batch(0, |shard| shard.begin_unwritten(ready, now))
                    .unwrap();
                assert!(c.shards[0].has_job());
                c.end_step(0).unwrap();
                while c.shards[0].has_job() {
                    c.go_on(0, now);
                }
            }
        }
        c.settle();
        assert!(matches!(c.answers.get(&token), Some(Ok(_))));
        assert!(c.shards[0].settled(&Scope::All).is_some());
        assert!(c.shards.iter().all(|shard| !shard.state().has_holds()));
    }
}
