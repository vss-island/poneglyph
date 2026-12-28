//! SQL on top of the ledger: parsing, planning and running statements.
//!
//! A statement passes through `plan` (names and types), which uses `bind` for expressions, and then
//! `session`, which keeps transactions and calls `select` and `insert`. The last two turn it into
//! reads and writes of the ledger.

mod bind;
mod catalog;
pub(crate) mod error;
mod expr;
mod insert;
mod plan;
mod select;
pub(crate) mod session;
pub(crate) mod value;

use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};

use crate::ledger::Ledger;
use crate::record::TABLES_SHARD;
use crate::shard::Scope;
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
}

impl Database {
    /// Creates a database in `dir`. See [`Ledger::create`].
    pub fn create(dir: impl AsRef<Path>, shard_count: u16) -> Result<Self, Error> {
        Self::new(Ledger::create(dir, shard_count)?)
    }

    /// Opens an existing database, which can also be one that was made with [`Ledger::create`].
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, Error> {
        Self::new(Ledger::open(dir)?)
    }

    /// See [`Ledger::open_with_memory`].
    pub fn open_with_memory(dir: impl AsRef<Path>, bytes_per_shard: usize) -> Result<Self, Error> {
        Self::new(Ledger::open_with_memory(dir, bytes_per_shard)?)
    }

    fn new(ledger: Ledger) -> Result<Self, Error> {
        let catalog = RwLock::new(Arc::new(load_catalog(&ledger)?));
        Ok(Self { ledger, catalog })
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
    let tables = ledger.read_all([TABLES_SHARD], &Scope::All, |state| {
        let tables = state.tables().iter().zip(0..);
        let tables = tables.map(|(t, number)| {
            Table::decode(number, &t.name, &t.definition).ok_or_else(|| t.name.clone())
        });
        tables.collect::<Result<Vec<_>, _>>()
    })?;
    let tables = tables.into_iter().collect::<Result<Vec<_>, _>>();
    let tables = tables.map_err(|name| Error::UnknownTableFormat(name.to_string()))?;
    Ok(Catalog::new(tables.into_iter().flatten()))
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
            Reject::TransactionTooLarge => code::TOO_LARGE,
            Reject::ShardUnavailable(_) => code::UNAVAILABLE,
            Reject::UnknownShard(_) | Reject::EmptyTransaction => code::INTERNAL,
        },
        Error::Unavailable { .. } => code::OUTCOME_UNKNOWN,
        _ => code::INTERNAL,
    };
    match e {
        Error::Rejected(reject @ Reject::TransactionTooLarge) => {
            SqlError::new(code, reject.to_string()).hint("Insert fewer rows at a time.")
        }
        Error::Rejected(reject) => SqlError::new(code, reject.to_string()),
        e => SqlError::new(code, e.to_string()),
    }
}

fn read_error(e: Error) -> SqlError {
    match e {
        Error::Unavailable { shard, cause } => {
            let cause = cause.map(|c| format!(": {c}")).unwrap_or_default();
            let message = format!("shard {} has stopped{cause}", shard.0);
            SqlError::new(code::UNAVAILABLE, message)
        }
        e => ledger_error(e),
    }
}
