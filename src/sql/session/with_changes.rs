//! Runs statements with an INSERT, UPDATE or DELETE in their `WITH`.

use super::*;
use crate::sql::memory::size_of_values;
use crate::sql::plan::{Kept, WithChanges};

/// What a transaction remembers while such a statement runs.
pub(super) struct Parts {
    /// Its rows from before the statement. All parts read these.
    before: OwnRows,
    /// The rows that its parts have written.
    pub written: HashSet<RowKey>,
    /// What foreign keys have to follow in the end, because one part can change what refers to a row of another one.
    pub gone: Vec<Gone>,
    /// The same for [`Open::check_now`], because one part can write what another one needs.
    unchecked: Vec<(Arc<Table>, Vec<ChangedRow>)>,
}

impl Session {
    pub(super) async fn run_with_changes(
        &mut self,
        all: &WithChanges,
        params: &[Value],
    ) -> Result<Outcome, SqlError> {
        let alone = self.transaction.is_none();
        let started = Instant::now();
        let settings = self.numbers.shown_settings();
        let last_numbers = self.numbers.last();
        let mut was_there = false;
        // A part can need what another one has found, so none may guess.
        let can_guess = std::mem::replace(&mut self.can_guess, false);
        let result = loop {
            let open = self
                .transaction
                .get_or_insert_with(|| Open::new(true, &self.numbers));
            // Otherwise somebody else could change a row between two parts of a `MERGE`, and none of them would act.
            let needs_one_time = all.is_merge && open.own.as_of.is_none();
            let has_time = match needs_one_time {
                true => self.read_as_of_now(),
                false => Ok(()),
            };
            if let Some(open) = &mut self.transaction {
                open.parts = Some(Parts {
                    before: open.own.clone(),
                    written: HashSet::new(),
                    gone: Vec::new(),
                    unchecked: Vec::new(),
                });
            }
            let mut result = match has_time {
                Ok(()) => self.run_parts(all, params).await,
                Err(e) => Err(e),
            };
            let mut open = self.transaction.as_mut();
            if let Some(open) = &mut open
                && needs_one_time
            {
                open.own.as_of = None;
            }
            if let Some((open, parts)) = open.and_then(|open| open.parts.take().map(|p| (open, p)))
                && result.is_ok()
            {
                let checked = block_in_place(|| {
                    open.follow(&self.db, parts.gone)?;
                    open.check_followed(&self.db, parts.unchecked)
                });
                result = checked.and(result);
            }
            if alone && result.is_ok() {
                result = self.commit().await.and(result);
            }
            match result {
                Err(e) if alone && can_try_again(&e, started) => self.transaction = None,
                // Somebody else may have inserted the row at the same time. Then it is there now.
                Err(e) if alone && all.is_merge && e.code == code::UNIQUE && !was_there => {
                    was_there = true;
                    self.transaction = None;
                }
                result => break result,
            }
            // Without what this try has set with `set_config`, and without its numbers.
            self.numbers.show_again(settings.clone());
            self.numbers.set_last(last_numbers.clone());
        };
        self.can_guess = can_guess;
        result
    }

    async fn run_parts(
        &mut self,
        all: &WithChanges,
        params: &[Value],
    ) -> Result<Outcome, SqlError> {
        let time = Value::Timestamptz(chrono::Utc::now().timestamp_micros());
        let mut known = Vec::new();
        let mut total = 0;
        for (named, plan) in &all.parts {
            // They never have such parts themselves.
            let outcome = Box::pin(self.run_plan(&plan.with_rows(&known, &time), params)).await;
            let rows = match outcome {
                Ok(Outcome::Rows { rows, .. }) => Ok(rows),
                Ok(Outcome::Changed { count, .. }) => {
                    total += count;
                    Ok(Vec::new())
                }
                Ok(_) => Ok(Vec::new()),
                // It matters only if somebody reads it.
                Err(e) if matches!(plan, Plan::Select(_)) && select::is_of_values(&e) => Err(e),
                Err(e) => return Err(e),
            };
            let size = |row: &Vec<Value>| size_of::<Vec<Value>>() + size_of_values(row);
            let size = rows.iter().flatten().map(size).sum();
            let kept = Kept {
                rows,
                _memory: Some(self.db.join_memory.reserve(size)?),
            };
            known.push((named.clone(), Arc::new(kept)));
        }
        let last = Box::pin(self.run_plan(&all.last.with_rows(&known, &time), params)).await?;
        if !all.is_merge {
            return Ok(last);
        }
        if let Outcome::Changed { count, .. } = last {
            total += count;
        }
        Ok(Outcome::Changed {
            tag: "MERGE",
            count: total,
        })
    }
}

impl Open {
    /// The rows of the transaction that a statement reads. They don't have the changes of its own parts.
    pub(super) fn before(&self) -> &OwnRows {
        self.parts.as_ref().map_or(&self.own, |parts| &parts.before)
    }

    /// After reading [`Self::before`].
    pub(super) fn note_looks(&mut self) {
        if let Some(parts) = &mut self.parts {
            self.own.add_looks(&mut parts.before);
        }
    }

    /// Whether another part of the statement has written the row.
    pub(super) fn has_changed_since(&self, key: &RowKey) -> bool {
        let parts = self.parts.as_ref();
        parts.is_some_and(|parts| parts.written.contains(key))
    }

    /// Does the same as [`Self::check_followed`], but after all parts of the statement.
    pub(super) fn check_changed(
        &mut self,
        db: &Database,
        table: &Arc<Table>,
        rows: Vec<ChangedRow>,
    ) -> Result<(), SqlError> {
        if let Some(parts) = &mut self.parts {
            parts.unchecked.push((table.clone(), rows));
            return Ok(());
        }
        self.check_followed(db, vec![(table.clone(), rows)])
    }
}
