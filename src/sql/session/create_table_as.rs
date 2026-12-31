//! Running `CREATE TABLE … AS SELECT …`.

use std::time::Instant;

use super::{Open, Outcome, Session, can_try_again};
use crate::sql::error::SqlError;
use crate::sql::plan::CreateTableAs;

impl Session {
    /// Makes a table and fills it in one transaction, so nobody ever sees it without its rows.
    pub(super) async fn create_table_as(
        &mut self,
        plan: &CreateTableAs,
    ) -> Result<Outcome, SqlError> {
        let alone = self.transaction.is_none();
        let started = Instant::now();
        let locks = self.numbers.locks.mark();
        loop {
            let open = self
                .transaction
                .get_or_insert_with(|| Open::new(true, &self.numbers));
            let is_first = open.implicit && open.writes.is_empty();
            // The table would be there at once otherwise.
            let was_implicit = std::mem::replace(&mut open.implicit, false);
            let result = self.make_and_fill(plan).await;
            if let Some(open) = &mut self.transaction {
                open.implicit = was_implicit;
            }
            let outcome = result?;
            if !is_first {
                return Ok(outcome);
            }
            // Like CREATE TABLE, because what comes next in a script often needs it.
            let settings = self.transaction.as_ref().and_then(|t| t.settings.clone());
            match self.commit().await {
                // Somebody else has made a table meanwhile.
                Err(e) if can_try_again(&e, started) => {
                    self.transaction = (!alone).then(|| self.open_with(settings));
                    self.numbers.locks.go_back(locks);
                }
                result => return result.map(|_| outcome),
            }
        }
    }

    async fn make_and_fill(&mut self, plan: &CreateTableAs) -> Result<Outcome, SqlError> {
        // Only this knows the newest tables, if there are other nodes.
        let is_made = self
            .create_table(
                &plan.table,
                &[],
                (&[], &[]),
                plan.if_not_exists,
                plan.on_commit,
            )
            .await?;
        if !is_made {
            return Ok(Outcome::Done("CREATE TABLE AS"));
        }
        let Some(fill) = plan.plan_to_fill(&self.catalog())? else {
            return Ok(Outcome::Done("CREATE TABLE AS"));
        };
        match Box::pin(self.run_plan(&fill, &[])).await? {
            Outcome::Changed { count, .. } => Ok(Outcome::Changed {
                tag: "SELECT",
                count,
            }),
            other => Ok(other),
        }
    }
}
