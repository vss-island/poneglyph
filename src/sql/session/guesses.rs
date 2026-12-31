//! Changes whose rows a transaction has only seen in a copy that can be behind, see [`change::guess`].
//!
//! The commit makes such a change of the row that is there then, so nobody has to know that row before. But as soon as a statement
//! could look at it, the client must not get to see something old, or an error that is about old values. And if nobody else is
//! changing the row, the transaction must not fail only because the copy was behind. So before such a statement, the
//! transaction asks for the rows as they are now, and makes its changes of those again.

use tokio::task::block_in_place;

use super::*;
use crate::sql::change::{OwnRow, OwnRows, Step, Version};

/// Whether this can look at rows that the transaction has changed, apart from whether they are there. An UPDATE or DELETE finds
/// that out itself.
pub(super) fn can_look(plan: &Plan) -> bool {
    match plan {
        Plan::Commit | Plan::Rollback | Plan::Change(_) => false,
        Plan::Insert(insert) => {
            let query = &insert.query;
            // Which row has a `UNIQUE` value can have changed too.
            insert.table.uniques().next().is_some()
                || insert.values.is_none()
                || !matches!(insert.on_conflict, OnConflict::Fail)
                || !(query.with.is_empty() && query.subqueries.is_empty())
        }
        _ => true,
    }
}

/// A guess, with everything that it takes to make it again.
struct Guess {
    key: RowKey,
    write: usize,
    steps: Vec<Arc<Step>>,
    source: Source,
}

impl Open {
    /// Notes that these rows come from a copy that can be behind.
    pub(super) fn note_guesses(&mut self, keys: Vec<RowKey>) {
        self.guessed.extend(keys);
    }

    /// Makes the changes of such rows again, with the rows as they are now. Waits for the shards if there are any.
    pub(super) fn settle_guesses(&mut self, db: &Database) -> Result<(), SqlError> {
        if self.guessed.is_empty() {
            return Ok(());
        }
        let keys = std::mem::take(&mut self.guessed);
        block_in_place(|| self.settle(db, keys))
    }

    fn settle(&mut self, db: &Database, keys: Vec<RowKey>) -> Result<(), SqlError> {
        let mut by_table = BTreeMap::<_, (Arc<Table>, Vec<Guess>)>::new();
        for key in keys {
            let Some((table, guess)) = self.guess_of(key) else {
                continue;
            };
            let of_table = by_table.entry(guess.key.table);
            of_table
                .or_insert_with(|| (table, Vec::new()))
                .1
                .push(guess);
        }
        for (table, guesses) in by_table.into_values() {
            let values = guesses.iter().map(|guess| match &guess.source {
                Source::Row(_, old) => values_of(&table.key, old),
                _ => unreachable!("only rows are guessed"),
            });
            // Not what the transaction has made of them.
            let nothing = OwnRows::default();
            let found = select::present_rows_with_keys(db, &table, values.collect(), &nothing)?;
            let mut found: HashMap<_, _> = found
                .into_iter()
                .map(|row| (table.row_key(&row), row))
                .collect();
            for guess in guesses {
                let result = self.make_again(&guess, found.remove(&guess.key));
                if result.is_err() {
                    // If the client tries again soon, the copy may still be behind.
                    db.ledger.doubt(&guess.key);
                }
                result?;
            }
        }
        Ok(())
    }

    /// `None` if the transaction has already looked at the row in another way.
    fn guess_of(&self, key: RowKey) -> Option<(Arc<Table>, Guess)> {
        let own = self.own.get(&key).filter(|own| own.open.is_some())?;
        let Write::Update { steps, .. } = &self.writes.writes[own.write] else {
            return None;
        };
        let steps = steps.iter().map(|step| self.writes.steps[step].clone());
        let source = self.sources[own.write].clone();
        let Source::Row(table, _) = &source else {
            return None;
        };
        let table = table.clone();
        let guess = Guess {
            key,
            write: own.write,
            steps: steps.collect(),
            source,
        };
        Some((table, guess))
    }

    /// `row` is as it is now, with its posting time, or `None` if it is gone.
    fn make_again(&mut self, guess: &Guess, row: Option<Vec<Value>>) -> Result<(), SqlError> {
        // The client has heard that there is one.
        let gone = || row_changed(&guess.source.describe());
        let mut row = row.ok_or_else(gone)?;
        let posted_at = match row.pop() {
            Some(Value::Int(at)) => Time::new(at as u64),
            _ => return Err(gone()),
        };
        let old: Arc<[Value]> = row.clone().into();
        for step in &guess.steps {
            row = step
                .apply(&row, Some(posted_at))?
                .flatten()
                .ok_or_else(gone)?;
        }
        let own = OwnRow {
            write: guess.write,
            value: Some(encode_row(&row)),
            open: Some(Version::PostedAt(posted_at)),
        };
        self.put_own(guess.key.clone(), own, &guess.source);
        // The commit compares the values of `UNIQUE` constraints with these.
        if let Source::Row(table, _) = &guess.source {
            let source = Source::Row(table.clone(), old);
            self.sources.set(guess.write, source);
        }
        Ok(())
    }
}
