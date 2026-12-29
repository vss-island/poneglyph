//! The undecided transactions that all want to add to the same row.
//!
//! Each of them has limits, such as a balance that must be enough. They must be right in the order in
//! which the transactions are posted. Nobody knows that order yet, or which of them will be called off.
//! So another one may join only if the limits of all of them hold whichever of the others are made
//! before. Of the two numbers that the column could then have at most and at least, neither can get
//! worse when a transaction ends.

use std::collections::{BTreeMap, BTreeSet};

use bigdecimal::BigDecimal;
use bigdecimal::num_bigint::Sign;

use crate::numbers::Time;
use crate::record::Attempt;
use crate::sql::addition::{Addition, number};
use crate::sql::value::Value;

#[derive(Default)]
pub(crate) struct Adders {
    /// With the time when each attempt was started, so that the latest is at the end.
    attempts: BTreeSet<(Time, Attempt)>,
    columns: BTreeMap<u16, Column>,
    /// Somebody waits for all of them to end. Without this, others could always come first.
    is_closed: bool,
}

/// What the transactions can do to a column.
#[derive(Default)]
struct Column {
    /// All amounts below zero together.
    taken: BigDecimal,
    /// All amounts above zero together.
    given: BigDecimal,
    /// For each transaction, how low the number can be once all have taken their amounts, itself
    /// included.
    floors: BTreeSet<(BigDecimal, Attempt)>,
    /// The same for how high it can be with everything that is given.
    ceilings: BTreeSet<(BigDecimal, Attempt)>,
}

/// An [`Addition`] as numbers.
struct Numbers {
    taken: BigDecimal,
    given: BigDecimal,
    at_least: BigDecimal,
    at_most: BigDecimal,
}

impl Numbers {
    /// `None` if the values are not numbers. They always are, unless a log is wrong.
    fn of(addition: &Addition) -> Option<Self> {
        let amount = number(&addition.amount)?;
        let (taken, given) = match amount.sign() {
            Sign::Minus => (amount, BigDecimal::default()),
            _ => (BigDecimal::default(), amount),
        };
        Some(Self {
            taken,
            given,
            at_least: number(&addition.at_least)?,
            at_most: number(&addition.at_most)?,
        })
    }

    fn floor(&self) -> BigDecimal {
        &self.at_least + &self.taken
    }

    fn ceiling(&self) -> BigDecimal {
        &self.at_most + &self.given
    }
}

/// Whether a transaction can add to a row now. `row` has all changes that are posted.
///
/// If it can't and there are no others, its limits don't hold.
pub(crate) fn fits(adders: Option<&Adders>, row: &[Value], additions: &[Addition]) -> bool {
    let fits = |addition: &Addition| {
        let now = number(row.get(usize::from(addition.column))?)?;
        let own = Numbers::of(addition)?;
        let Some(column) = adders.and_then(|a| a.columns.get(&addition.column)) else {
            return Some((&own.at_least..=&own.at_most).contains(&&now));
        };
        let (low, high) = (&now + &column.taken, now + &column.given);
        let is_right = own.at_least <= low && high <= own.at_most;
        let (low, high) = (low + &own.taken, high + &own.given);
        let floor = column.floors.last().is_none_or(|(floor, _)| *floor <= low);
        let ceiling = column.ceilings.first();
        let ceiling = ceiling.is_none_or(|(ceiling, _)| high <= *ceiling);
        Some(is_right && floor && ceiling)
    };
    additions.iter().all(|a| fits(a).unwrap_or(false))
}

impl Adders {
    /// Returns `false` if the log must be wrong.
    #[must_use]
    pub fn add(&mut self, prepared_at: Time, attempt: Attempt, additions: &[Addition]) -> bool {
        for addition in additions {
            let Some(own) = Numbers::of(addition) else {
                return false;
            };
            let column = self.columns.entry(addition.column).or_default();
            column.taken += &own.taken;
            column.given += &own.given;
            column.floors.insert((own.floor(), attempt));
            column.ceilings.insert((own.ceiling(), attempt));
        }
        self.attempts.insert((prepared_at, attempt))
    }

    /// Must get the same as [`Self::add`].
    pub fn remove(&mut self, prepared_at: Time, attempt: Attempt, additions: &[Addition]) {
        for addition in additions {
            if let Some(own) = Numbers::of(addition)
                && let Some(column) = self.columns.get_mut(&addition.column)
            {
                column.taken -= &own.taken;
                column.given -= &own.given;
                column.floors.remove(&(own.floor(), attempt));
                column.ceilings.remove(&(own.ceiling(), attempt));
            }
        }
        self.attempts.remove(&(prepared_at, attempt));
    }

    pub fn is_empty(&self) -> bool {
        self.attempts.is_empty()
    }

    pub fn attempts(&self) -> impl Iterator<Item = Attempt> {
        self.attempts.iter().map(|(_, attempt)| *attempt)
    }

    /// The attempt that was started last. If something may wait for this one, it may wait for all.
    pub fn latest(&self) -> Option<Attempt> {
        self.attempts.last().map(|(_, attempt)| *attempt)
    }

    pub fn is_closed(&self) -> bool {
        self.is_closed
    }

    /// Lets nobody join any more until all have ended.
    pub fn close(&mut self) {
        self.is_closed = true;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::log::{LogIdentity, Replay};
    use crate::numbers::{AttemptNumber, Lsn, RowPlace, ShardCount, StepNumber, TableNumber};
    use crate::record::{Entry, LoggedWrite, Record};
    use crate::sim::{MemDirectory, Rng};
    use crate::sql::addition::load_row;
    use crate::sql::catalog::encode_row;
    use crate::sql::change::{Step, work_out};
    use crate::state::{Hold, Problem, State};
    use crate::types::{RowKey, ShardId, Steps, Unreferenced, Versions, Write};

    const START: i64 = 100;

    fn key() -> RowKey {
        RowKey {
            table: TableNumber::new(4),
            place: RowPlace::new(0),
            key: [1].into(),
        }
    }

    /// A row of its own shard, and everything that was written down about it.
    struct Test {
        state: State,
        entries: Vec<Entry>,
        clock: Time,
        /// The changes that were made, by their posting time.
        made: Vec<(Time, Change)>,
    }

    #[derive(Clone, Debug)]
    enum Change {
        Step(Arc<Step>),
        Row(Arc<[u8]>),
    }

    impl Test {
        fn open(entries: &[Entry]) -> State {
            let identity = LogIdentity {
                database: 7,
                shard: ShardId(0),
                shard_count: ShardCount::new(1).unwrap(),
            };
            let directory = Box::new(MemDirectory::default());
            let (mut state, _) = State::open(directory, &identity, 1 << 20).unwrap();
            for (i, entry) in entries.iter().enumerate() {
                state.record(Lsn::FIRST.after(i), entry).unwrap();
            }
            state
        }

        fn write(&mut self, record: Record) -> Time {
            self.clock = self.clock.next();
            let at = self.clock;
            let entry = Entry { at, record };
            self.entries.push(entry.clone());
            let lsn = Lsn::FIRST.after(self.entries.len() - 1);
            self.state.apply(lsn, &entry).unwrap();
            at
        }

        /// The row as it must be after everything up to a time.
        fn expected(&self, at: Time) -> (Time, Arc<[u8]>) {
            let mut row = (
                Time::new(1),
                encode_row(&[Value::Int(START), Value::Int(0), Value::Int(0)]),
            );
            for (posted_at, change) in &self.made {
                if *posted_at > at {
                    break;
                }
                let value = match change {
                    Change::Step(step) => {
                        let step = [Some(&**step)].into_iter();
                        let new = work_out(step, &row.1, row.0).flatten();
                        new.expect("the limits hold in the order of the times")
                    }
                    Change::Row(value) => value.clone(),
                };
                row = (*posted_at, value);
            }
            row
        }
    }

    /// Transactions add to a row, and are posted or called off in any order and with any time that is
    /// possible. The result must be as if they had run one after another, in the order of these times.
    #[test]
    fn many_can_add_to_a_row_at_the_same_time() {
        let (mut most, mut posted, mut waited, mut past, mut replaced) = (0, 0, 0, 0, 0);
        for seed in 0..4_000 {
            let mut rng = Rng(seed);
            let mut t = Test {
                state: Test::open(&[]),
                entries: Vec::new(),
                clock: Time::ZERO,
                made: Vec::new(),
            };
            let value = encode_row(&[Value::Int(START), Value::Int(0), Value::Int(0)]);
            let writes = vec![LoggedWrite::InsertRow { key: key(), value }];
            t.write(Record::Applied { writes });
            let mut open = BTreeMap::new();
            // What reads have seen, with their time. Nothing may change that later.
            let mut seen = Vec::<(Time, Time, Arc<[u8]>)>::new();
            for number in 1..80 {
                match rng.below(7) {
                    0..3 => {
                        let amount = rng.below(60) as i64 - 35;
                        // What the row must have before. The check asks for more if some is reserved.
                        let limit = (0, (-amount).max(0) + rng.below(20) as i64);
                        let step = match rng.below(12) {
                            0 => {
                                let amount = rng.below(30) as i64 - 15;
                                let limit = (2, (-amount).max(0));
                                Step::adding(3, &[(2, amount), (1, 1)], limit)
                            }
                            _ => Step::adding(3, &[(0, amount), (1, 1)], limit),
                        };
                        let step = Arc::new(step.with_check("c0 - c2 >= 0"));
                        let first = StepNumber::new(0);
                        let steps = Steps::from([(first, step.clone())]);
                        let update = Write::Update {
                            key: key(),
                            steps: vec![first],
                            otherwise: None,
                        };
                        let checked = t
                            .state
                            .check(
                                &[(0, update)],
                                &steps,
                                &Unreferenced::new(),
                                &Versions::new(),
                            )
                            .unwrap();
                        let writes = match checked {
                            Ok((_, writes)) => writes,
                            Err(Problem::HeldBy(_)) => {
                                waited += 1;
                                continue;
                            }
                            Err(_) => continue,
                        };
                        let attempt = Attempt {
                            coordinator: ShardId(1 + rng.below(3) as u16),
                            number: AttemptNumber::new(number),
                        };
                        let prepared_at = t.clock;
                        let held_at = t.write(Record::Held {
                            attempt,
                            prepared_at,
                            writes,
                        });
                        open.insert(attempt, (held_at, step));
                        most = most.max(open.len());
                    }
                    3 | 4 if !open.is_empty() => {
                        let i = rng.below(open.len() as u64) as usize;
                        let attempt = *open.keys().nth(i).unwrap();
                        let (held_at, step) = open.remove(&attempt).unwrap();
                        if rng.below(4) == 0 {
                            t.write(Record::Released { attempt });
                            continue;
                        }
                        // The other shards are ahead or behind, but have heard of the hold.
                        t.clock = t.clock + rng.below(5);
                        let since = t.clock.get() - held_at.get();
                        let posted_at = held_at + 1 + rng.below(since + 1);
                        t.clock = t.clock.max(posted_at);
                        posted += 1;
                        past += usize::from(t.made.iter().any(|(at, _)| *at > posted_at));
                        t.write(Record::Posted { attempt, posted_at });
                        t.made.push((posted_at, Change::Step(step)));
                        t.made.sort_by_key(|(at, _)| *at);
                    }
                    5 => {
                        // Like a restart, but the clock never goes back.
                        t.state = Test::open(&t.entries);
                    }
                    _ => {
                        let at = t.state.latest_time(Some(&key())).min(t.clock);
                        // A read waits for the holds that will replace the row.
                        let replaces = |hold: &&Hold| {
                            matches!(hold.writes[..], [LoggedWrite::ChangeRow { .. }])
                        };
                        let holds = t.state.holds();
                        let waits = holds.values().any(replaces);
                        if waits || !t.state.has_rows_at(at) {
                            continue;
                        }
                        let row = t.state.row_at(&key(), at).unwrap().unwrap();
                        seen.push((at, row.posted_at, row.value.clone()));
                        // Later the clock is past it.
                        t.clock = t.clock.next();
                        // A client sets the row to something else, from what it has seen before.
                        let i = rng.below(seen.len() as u64) as usize;
                        let (_, version, value) = seen[i].clone();
                        let mut value = load_row(&value).unwrap();
                        value[0] = Value::Int(START);
                        value[2] = Value::Int(0);
                        let value = encode_row(&value);
                        let change = Write::ChangeRow {
                            key: key(),
                            expected: Some(version),
                            value: Some(value.clone()),
                        };
                        let checked = t
                            .state
                            .check(
                                &[(0, change)],
                                &Steps::new(),
                                &Unreferenced::new(),
                                &Versions::new(),
                            )
                            .unwrap();
                        if let Ok((_, writes)) = checked {
                            let at = t.write(Record::Applied { writes });
                            t.made.push((at, Change::Row(value)));
                            replaced += 1;
                        }
                    }
                }
            }
            for (attempt, _) in open {
                t.write(Record::Released { attempt });
            }
            // Two with the same time can have been in any order. Then the version says little.
            let end = t.state.row(&key()).unwrap().unwrap();
            assert_eq!((end.posted_at, end.value), t.expected(Time::MAX), "{seed}");
            for (at, version, value) in seen {
                assert_eq!((version, value), t.expected(at), "seed {seed} at {at}");
            }
            for at in (1..=t.clock.get()).map(Time::new) {
                if t.state.has_rows_at(at) {
                    let row = t.state.row_at(&key(), at).unwrap().unwrap();
                    assert_eq!((row.posted_at, row.value), t.expected(at), "{seed} at {at}");
                }
            }
            // Each change counts itself, so one that got lost shows.
            let row = load_row(&t.expected(Time::MAX).1).unwrap();
            let all = t.made.iter().filter(|(_, c)| matches!(c, Change::Step(_)));
            assert_eq!(row[1], Value::Int(all.count() as i64), "seed {seed}");
            assert!(!t.state.has_holds());
        }
        println!("{posted} posted, up to {most} at once, {past} of them before others");
        println!("{waited} had to wait, {replaced} rows were replaced");
        assert!(most >= 8 && posted > 20_000 && past > 5_000);
        assert!(waited > 5_000 && replaced > 5_000);
    }
}
