//! What can be asked of a shard, as data. So a question can also go to a shard on another machine.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::shard::Scope;
use crate::sql::error::SqlError;
use crate::sql::select::{PartResult, Scan};
use crate::state::{State, Table};
use crate::storage::StorageError;
use crate::types::{
    AccountBalance, AccountId, PostedTransfer, ShardId, ShardSummary, Totals, TransferId,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Question {
    Account(AccountId),
    TotalsAt(AccountId, u64),
    Transfer(TransferId),
    Summary,
    Tables,
    /// A shard's part of a SELECT.
    Scan(Arc<Scan>),
}

/// Each variant answers the question with the same name.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Answer {
    Account(Option<AccountBalance>),
    TotalsAt(Option<Totals>),
    Transfer(Option<PostedTransfer>),
    Summary(ShardSummary),
    Tables(Vec<Table>),
    Scan(Result<PartResult, SqlError>),
}

impl Question {
    pub fn scope(&self) -> Scope {
        match self {
            Self::Account(id) => Scope::Account(*id),
            Self::TotalsAt(id, at) => Scope::Past(*id, *at),
            Self::Transfer(id) => Scope::Transfer(*id),
            Self::Summary => Scope::Unsettled,
            Self::Tables => Scope::All,
            Self::Scan(scan) => scan.scope(),
        }
    }

    /// Answers all but a [`Scan`], which can take long. Runs on the shard's thread.
    pub fn answer(&self, state: &State) -> Result<Answer, StorageError> {
        Ok(match self {
            Self::Account(id) => Answer::Account(state.account(*id).copied()),
            Self::TotalsAt(id, at) => Answer::TotalsAt(state.totals_at(*id, *at)?),
            Self::Transfer(id) => Answer::Transfer(state.transfer(*id)?),
            Self::Summary => Answer::Summary(state.summary()),
            Self::Tables => Answer::Tables(state.tables().to_vec()),
            Self::Scan(_) => unreachable!("a scan is run step by step"),
        })
    }

    /// The shard to ask, if there is only one that knows.
    pub fn shard(&self, shard_count: u16) -> Option<ShardId> {
        match self {
            Self::Account(id) | Self::TotalsAt(id, _) => Some(id.shard(shard_count)),
            Self::Transfer(id) => Some(id.shard(shard_count)),
            Self::Tables => Some(crate::record::TABLES_SHARD),
            Self::Summary | Self::Scan(_) => None,
        }
    }
}
