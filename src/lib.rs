#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod actor;
mod backup;
mod cluster;
mod entry;
mod ledger;
mod log;
mod old_rows;
mod pace;
mod question;
mod record;
// The server doesn't use it yet, only the simulation.
#[allow(dead_code)]
mod replica;
mod server;
mod shard;
#[cfg(test)]
mod sim;
mod sql;
mod state;
mod storage;
mod store;
mod types;

pub use backup::{Backup, BackupReceipt};
pub use cluster::{Cluster, ShardPlace};
pub use ledger::Ledger;
pub use server::serve;
pub use sql::Database;
pub use types::{
    Account, AccountBalance, AccountId, BalanceLimit, CommitReceipt, Duplicate, Error, LedgerCode,
    PostedTransfer, Receipt, Reject, ShardId, ShardSummary, Totals, Transaction, Transfer,
    TransferId,
};
pub use uuid::Uuid;
