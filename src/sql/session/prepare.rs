//! `PREPARE`, `EXECUTE` and `DEALLOCATE`. The statements that a client prepares with messages of the protocol have names
//! of their own, which only the server knows.

use std::sync::Arc;

use sqlparser::ast::Statement;

use super::{Outcome, Prepared, Session, Status, result_has_changed};
use crate::sql::bind::{name_of, split_name};
use crate::sql::error::{SqlError, code};
use crate::sql::plan::{
    ExecutePlan, Plan, check_preparable, parameter_types, plan_arguments, plan_explain,
};
use crate::sql::value::{Type, Value};

impl Session {
    /// Plans a statement that needs to know the prepared ones, or the cursors. `None` if it is another one.
    pub(super) fn plan_prepared(
        &self,
        statement: &Statement,
        params: &mut Vec<Option<Type>>,
    ) -> Option<Result<Plan, SqlError>> {
        match statement {
            Statement::Prepare {
                name,
                data_types,
                statement,
            } => Some(self.plan_prepare(&name_of(name), data_types, statement)),
            Statement::Execute { .. } => Some(self.plan_execute(statement, params)),
            Statement::Explain {
                statement: inner, ..
            } if matches!(**inner, Statement::Execute { .. }) => {
                let plan = |inner: &Statement| self.plan_execute(inner, params);
                Some(plan_explain(statement, plan))
            }
            _ => self.plan_fetch(statement),
        }
    }

    fn plan_prepare(
        &self,
        name: &str,
        types: &[sqlparser::ast::DataType],
        statement: &Statement,
    ) -> Result<Plan, SqlError> {
        check_preparable(statement)?;
        let types = parameter_types(types, &self.catalog().types)?;
        let prepared = self.prepare_parsed(Some(&Arc::new(statement.clone())), &types)?;
        Ok(Plan::Prepare(name.into(), Arc::new(prepared)))
    }

    fn plan_execute(
        &self,
        statement: &Statement,
        params: &mut Vec<Option<Type>>,
    ) -> Result<Plan, SqlError> {
        let Statement::Execute {
            name: Some(name),
            parameters,
            immediate: false,
            into,
            using,
            output: false,
            default: false,
            ..
        } = statement
        else {
            return Err(SqlError::unsupported("this EXECUTE"));
        };
        let (None, name) = split_name(name)? else {
            return Err(SqlError::unsupported("this EXECUTE"));
        };
        if !into.is_empty() || !using.is_empty() {
            return Err(SqlError::unsupported("this EXECUTE"));
        }
        let prepared = self.named.get(&name).ok_or_else(|| {
            let message = format!("prepared statement \"{name}\" does not exist");
            SqlError::new(code::NO_STATEMENT, message)
        })?;
        let catalog = self.catalog();
        let types = self.newest_types(&prepared.params);
        let args = plan_arguments(&name, parameters, &types, &catalog, params)?;
        Ok(Plan::Execute(Arc::new(ExecutePlan {
            prepared: prepared.clone(),
            args,
        })))
    }

    /// Plans an `EXECUTE` or `FETCH` again that the client has prepared itself, because another statement or cursor can have the name by now.
    pub(super) fn renewed(&self, prepared: &Prepared) -> Result<Option<Prepared>, SqlError> {
        if !prepared.needs_session() || self.status() == Status::Failed {
            return Ok(None);
        }
        let types: Vec<_> = prepared.params.iter().copied().map(Some).collect();
        let newer = self.prepare_parsed(prepared.statement.as_ref(), &types)?;
        // Like in Postgres, a `FETCH` returns what the cursor has now. Drivers ask for the columns of each portal.
        if newer.fetched_cursor().is_none() && newer.columns() != prepared.columns() {
            return Err(result_has_changed());
        }
        Ok(Some(newer))
    }

    pub(super) fn keep_prepared(
        &mut self,
        name: &str,
        prepared: &Arc<Prepared>,
    ) -> Result<Outcome, SqlError> {
        if self.named.contains_key(name) {
            let message = format!("prepared statement \"{name}\" already exists");
            return Err(SqlError::new(code::DUPLICATE_STATEMENT, message));
        }
        self.named.insert(name.into(), prepared.clone());
        Ok(Outcome::Done("PREPARE"))
    }

    pub(super) async fn execute_prepared(
        &mut self,
        execute: &ExecutePlan,
        params: &[Value],
    ) -> Result<Outcome, SqlError> {
        let args = self.arguments(execute, params).await?;
        Box::pin(self.run(&execute.prepared, &args)).await
    }

    /// The values that an `EXECUTE` gives the parameters.
    pub(super) async fn arguments(
        &mut self,
        execute: &ExecutePlan,
        params: &[Value],
    ) -> Result<Vec<Value>, SqlError> {
        let mut rows = self.select(&execute.args, params).await?;
        if self.transaction.is_none() {
            self.numbers.locks.keep_for_statement();
        }
        Ok(rows.pop().unwrap_or_default())
    }

    /// Without a name, all of them. Nobody can tell here whether the client has prepared another name with a message.
    pub(super) fn forget_prepared(&mut self, name: Option<&str>) {
        match name {
            Some(name) => {
                self.named.remove(name);
            }
            None => self.named.clear(),
        }
    }
}
