//! What can be asked of a shard, as data. So a question can also go to a shard on another machine.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::shard::Scope;
use crate::sql::error::SqlError;
use crate::sql::select::{PartResult, Scan};
use crate::state::{State, Table};
use crate::storage::StorageError;
use crate::types::ShardId;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Question {
    Tables,
    /// A shard's part of a SELECT.
    Scan(Arc<Scan>),
}

/// Each variant answers the question with the same name.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Answer {
    Tables(Vec<Table>),
    Scan(Result<PartResult, SqlError>),
}

impl Question {
    pub fn scope(&self) -> Scope {
        match self {
            Self::Tables => Scope::All,
            Self::Scan(scan) => scan.scope(),
        }
    }

    /// Answers all but a [`Scan`], which can take long. Runs on the shard's thread.
    pub fn answer(&self, state: &State) -> Result<Answer, StorageError> {
        Ok(match self {
            Self::Tables => Answer::Tables(state.tables().to_vec()),
            Self::Scan(_) => unreachable!("a scan is run step by step"),
        })
    }

    /// The shard to ask, if there is only one that knows.
    pub fn shard(&self) -> Option<ShardId> {
        match self {
            Self::Tables => Some(crate::record::TABLES_SHARD),
            Self::Scan(_) => None,
        }
    }
}
