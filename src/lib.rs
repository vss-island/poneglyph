// The statements of a view are in what a connection keeps, and their types are deep.
#![recursion_limit = "256"]
#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod actor;
mod adders;
mod at_once;
mod backup;
mod cluster;
mod connection;
mod entry;
mod indexes;
mod journal;
mod keyed;
mod ledger;
mod log;
mod looks;
mod numbers;
mod old_rows;
mod pace;
mod positions;
mod question;
mod recent;
mod record;
mod references;
mod replica;
mod server;
mod shard;
#[cfg(test)]
mod sim;
mod sql;
mod state;
mod storage;
mod store;
mod together;
mod types;
mod watchers;

pub use backup::{Backup, BackupReceipt};
pub use cluster::{Cluster, ShardPlace};
pub use connection::{Connection, Rows};
pub use server::{ServeOptions, Tls, serve, serve_until, serve_with};
pub use sql::Database;
pub use sql::error::SqlError;
pub use sql::float::{Double, Real};
pub use sql::interval::Interval;
pub use sql::json::Jsonb;
pub use sql::value::{Type, Value};
pub use types::{Error, Reject, ShardId};
pub use uuid::Uuid;

/// Runs the examples of the documentation as tests.
#[cfg(doctest)]
#[doc = include_str!("../docs/rust.md")]
mod documentation {}
