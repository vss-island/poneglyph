//! SQL on top of the ledger: parsing, planning and running statements.
//!
//! A statement passes through `plan` (names and types), which uses `bind` for expressions, and then
//! `session`, which keeps transactions and calls `select`, `insert` and `change`. Those turn it into
//! reads and writes of the ledger.

mod bind;
mod catalog;
mod change;
pub(crate) mod error;
mod expr;
mod insert;
mod join;
mod memory;
mod plan;
pub(crate) mod select;
pub(crate) mod session;
pub(crate) mod value;

use std::net::TcpListener;
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use crate::cluster::Cluster;
use crate::ledger::Ledger;
use crate::question::{Answer, Question};
use crate::record::TABLES_SHARD;
use crate::types::{Error, Reject};
use catalog::{Catalog, Table};
use error::{SqlError, code};

/// Drivers read the leading number to decide which features they can use.
pub(crate) const SERVER_VERSION: &str = "16.0 (Poneglyph)";
pub(crate) const VERSION: &str = concat!(
    "PostgreSQL 16.0 compatible, Poneglyph ",
    env!("CARGO_PKG_VERSION")
);
/// There is only one user, because there are no passwords yet.
pub(crate) const USER: &str = "poneglyph";

/// A ledger that can be used with SQL. Share it between connections in an `Arc`.
///
/// [`serve`](crate::serve) lets Postgres clients connect to it. The functions of the
/// [`Ledger`] can be used at the same time.
pub struct Database {
    ledger: Ledger,
    catalog: RwLock<Arc<Catalog>>,
    /// Whether a table can be made without this node noticing.
    has_other_nodes: bool,
    /// What the joins that are running use.
    join_memory: memory::Meter,
}

impl Database {
    /// Creates a database in `dir`. See [`Ledger::create`].
    pub fn create(dir: impl AsRef<Path>, shard_count: u16) -> Result<Self, Error> {
        Self::new(Ledger::create(dir, shard_count)?, false)
    }

    /// Opens an existing database, which can also be one that was made with [`Ledger::create`].
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, Error> {
        Self::new(Ledger::open(dir)?, false)
    }

    /// See [`Ledger::open_with_memory`].
    pub fn open_with_memory(dir: impl AsRef<Path>, bytes_per_shard: usize) -> Result<Self, Error> {
        Self::new(Ledger::open_with_memory(dir, bytes_per_shard)?, false)
    }

    /// Creates one node of a database on several machines. See [`Ledger::create_node`].
    ///
    /// Waits until the node with the list of tables is connected, which is the one with shard 0.
    pub fn create_node(
        dir: impl AsRef<Path>,
        cluster: &Cluster,
        node: u16,
        listener: TcpListener,
    ) -> Result<Self, Error> {
        Self::new(Ledger::create_node(dir, cluster, node, listener)?, true)
    }

    /// Opens one node of a database on several machines. See [`Ledger::open_node`].
    ///
    /// Waits until the node with the list of tables is connected, which is the one with shard 0.
    pub fn open_node(
        dir: impl AsRef<Path>,
        cluster: &Cluster,
        node: u16,
        listener: TcpListener,
    ) -> Result<Self, Error> {
        Self::new(Ledger::open_node(dir, cluster, node, listener)?, true)
    }

    fn new(ledger: Ledger, has_other_nodes: bool) -> Result<Self, Error> {
        let catalog = loop {
            match load_catalog(&ledger) {
                Err(Error::Unavailable { shard, .. }) if !ledger.has_shard(shard) => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                catalog => break catalog?,
            }
        };
        Ok(Self {
            ledger,
            catalog: RwLock::new(Arc::new(catalog)),
            has_other_nodes,
            join_memory: memory::Meter::default(),
        })
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    fn catalog(&self) -> Arc<Catalog> {
        let catalog = self.catalog.read();
        catalog.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Must be called after a commit that made tables.
    fn reload_catalog(&self) -> Result<(), Error> {
        let new = load_catalog(&self.ledger)?;
        let mut catalog = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
        // Another connection may have loaded a newer one in the meantime.
        if new.len() > catalog.len() {
            *catalog = Arc::new(new);
        }
        Ok(())
    }
}

fn load_catalog(ledger: &Ledger) -> Result<Catalog, Error> {
    let Answer::Tables(tables) = ledger.ask(Question::Tables)? else {
        unreachable!("it asked for tables");
    };
    // A row must get a later time than the table that it is for, or a backup could end between them.
    ledger.catch_up_with(TABLES_SHARD)?;
    let tables = tables.iter().zip(0..).map(|(t, number)| {
        Table::decode(number, &t.name, &t.definition)
            .ok_or_else(|| Error::UnknownTableFormat(t.name.to_string()))
    });
    Ok(Catalog::new(tables.collect::<Result<Vec<_>, _>>()?))
}

/// Translates an error from committing. Errors about one write are translated by `session`, which
/// knows where the write came from.
fn ledger_error(e: Error) -> SqlError {
    let code = match &e {
        Error::Rejected(reject) => match reject {
            Reject::AccountNotFound(_) => code::FOREIGN_KEY,
            Reject::AccountConflict(_) | Reject::TransferConflict(_) | Reject::AlreadyExists(_) => {
                code::UNIQUE
            }
            Reject::LedgerMismatch
            | Reject::ZeroAmount
            | Reject::SameAccount
            | Reject::LimitExceeded(_) => code::CHECK,
            Reject::BalanceOverflow(_) => code::OUT_OF_RANGE,
            Reject::RowChanged(_) => code::SERIALIZATION,
            Reject::TransactionTooLarge => code::TOO_LARGE,
            Reject::ShardUnavailable(_) => code::UNAVAILABLE,
            Reject::UnknownShard(_) | Reject::EmptyTransaction => code::INTERNAL,
        },
        Error::Unavailable { .. } => code::OUTCOME_UNKNOWN,
        Error::Backup(_) => code::NOT_POSSIBLE_NOW,
        Error::Corrupt { .. } => code::CORRUPT,
        Error::Io(_) => code::IO,
        _ => code::INTERNAL,
    };
    match e {
        Error::Rejected(reject @ Reject::TransactionTooLarge) => {
            SqlError::new(code, reject.to_string())
                .hint("Write fewer rows at a time, such as those with a certain range of keys.")
        }
        Error::Rejected(reject) => SqlError::new(code, reject.to_string()),
        e => SqlError::new(code, e.to_string()),
    }
}

fn read_error(e: Error) -> SqlError {
    match e {
        Error::Unavailable { shard, cause } => {
            let cause = cause.map(|c| format!(": {c}")).unwrap_or_default();
            let message = format!("shard {} is unavailable{cause}", shard.0);
            SqlError::new(code::UNAVAILABLE, message)
        }
        e => ledger_error(e),
    }
}
