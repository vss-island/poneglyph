//! SQL on top of the shards: parsing, planning and running statements.
//!
//! A statement passes through `plan` (names and types), which uses `bind` for expressions, and then
//! `session`, which keeps transactions and calls `select`, `insert` and `change`. Those turn it into
//! reads and writes of the shards.

mod about;
mod actor;
pub(crate) mod addition;
mod advisory;
mod bind;
pub(crate) mod catalog;
pub(crate) mod change;
pub(crate) mod channels;
pub(crate) mod clients;
pub(crate) mod copy;
mod encoding;
mod enums;
pub(crate) mod error;
mod expr;
pub(crate) mod float;
mod format;
mod functions;
mod generated;
mod helpers;
mod insert;
pub(crate) mod interrupt;
pub(crate) mod interval;
mod join;
pub(crate) mod json;
mod logarithm;
mod memory;
mod moves;
mod name;
mod needs;
mod pattern;
pub(crate) mod plan;
pub(crate) mod rights;
mod schema;
pub(crate) mod select;
mod sequence;
pub(crate) mod session;
mod settings;
mod system;
mod templates;
#[cfg(test)]
mod testing;
mod undo;
pub(crate) mod user;
pub(crate) mod value;
mod view;

use std::net::TcpListener;
use std::panic::resume_unwind;
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};
use std::thread;
use std::time::Duration;

use tokio::task::block_in_place;

use crate::actor::STACK_SIZE;
use crate::backup::BackupReceipt;
use crate::cluster::Cluster;
use crate::ledger::Ledger;
use crate::numbers::Time;
use crate::record::TABLES_SHARD;
use crate::state;
use crate::types::{Error, Reject, Transaction, Write};
use actor::Actor;
use catalog::{Catalog, Table, TableIndex};
use error::{SqlError, code};
use rights::{Kind, Rights, Role};

/// Drivers read the leading number to decide which features they can use.
pub(crate) const SERVER_VERSION: &str = "16.0 (Poneglyph)";
pub(crate) const VERSION: &str = concat!(
    "PostgreSQL 16.0 compatible, Poneglyph ",
    env!("CARGO_PKG_VERSION")
);
/// The user that is always there.
pub(crate) const USER: &str = "poneglyph";

/// An open database. [`connect`](Self::connect) gives a connection that runs SQL, and
/// [`serve`](crate::serve) lets Postgres clients connect to it. Both can be used at the same time.
pub struct Database {
    pub(crate) ledger: Ledger,
    catalog: RwLock<Arc<Catalog>>,
    /// The number of this node, if there are others. Then a table can be made without this one noticing.
    node: Option<u16>,
    /// The schemas for the temporary tables of the clients here.
    taken_schemas: session::TakenSchemas,
    /// What the joins that are running use.
    join_memory: memory::Meter,
    large_places: select::LargePlaces,
    templates: templates::Templates,
    /// The numbers of sequences that this node can hand out.
    blocks: sequence::Blocks,
    advisory: advisory::Advisory,
    channels: channels::Channels,
    /// Those of a server.
    pub(crate) clients: clients::Clients,
}

impl Database {
    /// Creates a database in `dir`. The number of shards can't be changed later, so choose more than you
    /// have machines: shards can move between machines but not split.
    pub fn create(dir: impl AsRef<Path>, shard_count: u16) -> Result<Self, Error> {
        Self::new(Ledger::create(dir, shard_count)?, None)
    }

    /// Opens an existing database. Anything that a crash interrupted is finished before this returns.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, Error> {
        Self::new(Ledger::open(dir)?, None)
    }

    /// Like [`Self::open`], but each shard keeps only about this many bytes of new data in memory. No
    /// answer depends on it. With very little, a test reaches the code for data on disk soon.
    pub fn open_with_memory(dir: impl AsRef<Path>, bytes_per_shard: usize) -> Result<Self, Error> {
        Self::new(Ledger::open_with_memory(dir, bytes_per_shard)?, None)
    }

    /// Creates one node of a database on several machines. Do this once for every node, and use
    /// [`Self::open_node`] from then on. Other nodes connect to `listener`. They need to reach it at the
    /// node's address in the cluster file.
    ///
    /// Waits until the node with the list of tables is connected, which is the one with shard 0.
    pub fn create_node(
        dir: impl AsRef<Path>,
        cluster: &Cluster,
        node: u16,
        listener: TcpListener,
    ) -> Result<Self, Error> {
        Self::new(
            Ledger::create_node(dir, cluster, node, listener)?,
            Some(node),
        )
    }

    /// Opens one node of a database on several machines, which [`Self::create_node`] made. Until another
    /// node is connected, its shards count as unavailable.
    ///
    /// Waits until the node with the list of tables is connected, which is the one with shard 0.
    pub fn open_node(
        dir: impl AsRef<Path>,
        cluster: &Cluster,
        node: u16,
        listener: TcpListener,
    ) -> Result<Self, Error> {
        Self::new(Ledger::open_node(dir, cluster, node, listener)?, Some(node))
    }

    /// Shards may be moving, and other nodes may come and go. So this tries again until there is an
    /// answer, unless one of the shards here has failed, because that doesn't get better.
    fn new(ledger: Ledger, node: Option<u16>) -> Result<Self, Error> {
        let has_other_nodes = node.is_some();
        let load = || loop {
            match load_catalog(&ledger, None, has_other_nodes) {
                // Without a cause, the shard has failed just now, and the next try says why.
                Err(Error::Unavailable { shard, cause })
                    if cause.is_none() || !ledger.has_failed(shard) =>
                {
                    thread::sleep(Duration::from_millis(50));
                }
                catalog => break catalog,
            }
        };
        // The conditions of `CHECK` are parsed again, which can take more stack space than the caller has. Then the
        // database could never be opened again.
        let catalog = thread::scope(|scope| {
            let loading = thread::Builder::new()
                .name("load-tables".into())
                .stack_size(STACK_SIZE)
                .spawn_scoped(scope, load)?;
            loading.join().unwrap_or_else(|panic| resume_unwind(panic))
        })?;
        Ok(Self {
            ledger,
            catalog: RwLock::new(Arc::new(catalog)),
            node,
            taken_schemas: session::TakenSchemas::default(),
            join_memory: memory::Meter::default(),
            large_places: select::LargePlaces::default(),
            templates: templates::Templates::default(),
            blocks: sequence::Blocks::default(),
            advisory: advisory::Advisory::default(),
            channels: channels::Channels::default(),
            clients: clients::Clients::default(),
        })
    }

    pub fn shard_count(&self) -> u16 {
        self.ledger.shard_count().get()
    }

    /// Makes a backup in the folder `dir` while the database is in use, like `BACKUP TO`. If the folder has
    /// an older backup of this database, only what is new gets copied. [`Backup`](crate::Backup) makes a
    /// new database from it.
    pub fn back_up(&self, dir: impl AsRef<Path>) -> Result<BackupReceipt, Error> {
        self.ledger.back_up(dir)
    }

    /// Whether clients need a password to connect. With several nodes, this waits for the one with the list of users, so
    /// don't call it in an async task.
    pub fn has_passwords(&self) -> bool {
        self.users().need_password()
    }

    /// What clients get who name a user that can't connect.
    pub(crate) fn decoy(&self) -> user::Decoy {
        user::Decoy::new(self.ledger.identity.database)
    }

    /// Fails if a user can't connect, although it knows the password.
    pub(crate) fn check_may_connect(&self, name: &str, role: Role) -> Result<(), SqlError> {
        let catalog = self.catalog();
        let actor = Actor::of(&catalog.users, role, name.into());
        if !actor.flags.has(user::Flags::LOGIN) {
            let message = format!("role \"{name}\" is not permitted to log in");
            return Err(SqlError::new(code::NOT_ALLOWED, message));
        }
        let database = &catalog.common.database;
        let title = "database";
        actor.check(
            database,
            Kind::Database,
            Rights::CONNECT,
            title,
            catalog::DATABASE_NAME,
        )
    }

    /// Whoever can connect now.
    pub(crate) fn users(&self) -> user::Users {
        if self.has_other_nodes() {
            // If the shard with the list of tables is away, those that were there last can still connect.
            let _ = block_in_place(|| self.reload_catalog());
        }
        self.catalog().users.clone()
    }

    fn catalog(&self) -> Arc<Catalog> {
        let catalog = self.catalog.read();
        catalog.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Tells all shards about an index. Those that know it already ignore that. Nobody waits for it, and a
    /// shard that doesn't get it is told again by the first query that needs the index.
    ///
    /// Each shard has a transaction of its own, so that one that is away doesn't keep the others from the index.
    fn build_index(&self, table: &Table, index: &TableIndex) {
        let columns: Arc<[u16]> = index.columns.iter().map(|i| *i as u16).collect();
        let known = table.known_by(index);
        for shard in self.ledger.shard_count().shards() {
            let write = Write::BuildIndex {
                shard,
                index: index.number,
                table: table.number,
                columns: columns.clone(),
                missing: known.bytes().clone(),
            };
            self.ledger.commit_unseen(Transaction {
                writes: vec![write],
                ..Transaction::new()
            });
        }
    }

    /// Tells the shards about the indexes of a table again, because one of them doesn't know them all. This
    /// happens if a node stops just after it has made an index, or if the shard was away then.
    fn build_again(&self, table: &Table) {
        for index in &table.indexes {
            self.build_index(table, index);
        }
    }

    pub(crate) fn has_other_nodes(&self) -> bool {
        self.node.is_some()
    }

    /// Loads the list of tables again if another node has changed it.
    pub(crate) fn hear_of_changes(&self) -> Result<(), Error> {
        let now = self.ledger.catch_up_with(TABLES_SHARD)?;
        // Most of the time, this is all.
        if state::changes(&self.ledger.tables(Some(now), None)?) > self.catalog().changes {
            self.reload_catalog()?;
        }
        Ok(())
    }

    /// Must be called after a commit that made or dropped tables.
    fn reload_catalog(&self) -> Result<(), Error> {
        self.reload_catalog_at(None)
    }

    /// Makes sure that the catalog has all tables from before now, by the clock that is ahead of all others. A
    /// shard that has stopped doesn't count, or a deletion that needs a newer catalog would always fail.
    fn refresh_catalog(&self) -> Result<(), Error> {
        self.reload_catalog_at(Some(self.ledger.latest_known_clock()?))
    }

    /// A time that a clock has reached, and a catalog with every table that can ever have a row from before it.
    fn time_and_catalog(&self) -> Result<(Time, Arc<Catalog>), Error> {
        let at = self.ledger.snapshot()?;
        // The clocks of some shards can be behind that time. So a table that somebody makes from now on could
        // still get rows with an earlier one.
        if self.has_other_nodes() {
            self.reload_catalog_at(Some(at))?;
        } else {
            // Whoever writes later to a table that isn't in the catalog yet does that after this.
            self.ledger.saw(at);
            // But a transaction can have made a table together with rows, and not have told the catalog yet.
            let tables = self.ledger.tables(Some(at), None)?;
            if state::changes(&tables) > self.catalog().changes {
                self.reload_catalog_at(Some(at))?;
            }
        }
        Ok((at, self.catalog()))
    }

    fn reload_catalog_at(&self, as_of: Option<Time>) -> Result<(), Error> {
        let new = load_catalog(&self.ledger, as_of, self.has_other_nodes())?;
        let mut catalog = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
        // Another connection may have loaded a newer one in the meantime.
        if (new.changes, new.as_of) > (catalog.changes, catalog.as_of) {
            self.blocks.keep_those_in(&new);
            *catalog = Arc::new(new);
        }
        Ok(())
    }
}

/// Loads all tables from before `as_of`, or from before now. There can be later ones too.
///
/// Now is by the clock that is ahead of all others. After a restart, a shard refuses to delete rows for a
/// catalog from before its last records. With other nodes it is by the clock of the shard that has the tables,
/// because the others can be away.
fn load_catalog(
    ledger: &Ledger,
    as_of: Option<Time>,
    has_other_nodes: bool,
) -> Result<Catalog, Error> {
    let as_of = match as_of {
        Some(as_of) => as_of,
        None if has_other_nodes => ledger.catch_up_with(TABLES_SHARD)?,
        // A shard that has failed must not keep the others from getting new tables.
        None => ledger.latest_known_clock()?,
    };
    let tables = ledger.tables(Some(as_of), None)?;
    // A row must get a later time than the table that it is for, or a backup could end between them.
    ledger.catch_up_with(TABLES_SHARD)?;
    Catalog::load(&tables, as_of)
}

/// Translates an error from committing. Errors about one write are translated by `session`, which
/// knows where the write came from.
fn ledger_error(e: Error) -> SqlError {
    let code = match &e {
        Error::Rejected(reject) => match reject {
            Reject::AlreadyExists(_) => code::UNIQUE,
            Reject::RowChanged(_) | Reject::ReadChanged(_) | Reject::Referenced(_) => {
                code::SERIALIZATION
            }
            Reject::Missing(_) => code::REFERENCE,
            Reject::TransactionTooLarge => code::TOO_LARGE,
            Reject::ShardUnavailable(_) => code::UNAVAILABLE,
            Reject::Outdated(_) => code::NO_TABLE,
            Reject::TablesChanged(_) => code::SERIALIZATION,
            Reject::EmptyTransaction => code::INTERNAL,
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
    // Then nobody has waited for the shard any more.
    if let (Error::Unavailable { .. }, Err(ended)) = (&e, interrupt::check()) {
        return ended;
    }
    match e {
        Error::Unavailable { shard, cause } => {
            let cause = cause.map(|c| format!(": {c}")).unwrap_or_default();
            let message = format!("shard {} is unavailable{cause}", shard.0);
            SqlError::new(code::UNAVAILABLE, message)
        }
        e => ledger_error(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::wire::{Frame, ReadError, Request, Response};
    use crate::numbers::Epoch;
    use crate::question::{Answer, Question, Tables};
    use crate::types::ShardId;

    /// Node 2 of two, which has shard 1. The list of tables is on shard 0.
    fn second_node(dir: &Path) -> Ledger {
        let cluster = Cluster::generate(&["a:1".into(), "b:1".into()], 2).unwrap();
        let cluster = Cluster::parse(&cluster).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        Ledger::create_node(dir, &cluster, 2, listener).unwrap()
    }

    /// Shard 0 may have to wait for a shard that is on its way to or from this node. It says that this
    /// one has stopped, while it is already or still here.
    #[test]
    fn a_node_starts_while_one_of_its_shards_moves() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = second_node(dir.path());
        let places = ledger.actors.places();
        let link = places.link(1).unwrap().clone();
        let (outgoing, mut frames) = tokio::sync::mpsc::unbounded_channel();
        let (keep, _kept) = tokio::sync::oneshot::channel();
        places.connected(&link, outgoing.clone(), keep);
        places.running_on(&link, &outgoing, &[(ShardId(0), Epoch::FIRST)]);
        let node_1 = std::thread::spawn(move || {
            let mut answers = vec![
                Response::Clock(Time::new(1)),
                Response::Read(Ok(Answer::Tables(std::sync::Arc::default()))),
                Response::Clock(Time::new(1)),
                Response::Read(Err(ReadError::Stopped(ShardId(1)))),
                Response::Clock(Time::new(1)),
            ];
            while let Some(answer) = answers.pop() {
                let id = loop {
                    match frames.blocking_recv() {
                        Some(Frame::Request { id, request, .. }) => {
                            assert!(match answer {
                                Response::Clock(_) => matches!(request, Request::Clock),
                                _ => matches!(request, Request::Read(Question::Tables(_))),
                            });
                            break id;
                        }
                        Some(_) => {}
                        None => return false,
                    }
                };
                link.on_response(&outgoing, id, answer);
            }
            true
        });
        let database = Database::new(ledger, Some(1));
        assert!(database.is_ok(), "{:?}", database.err());
        drop(database);
        assert!(node_1.join().unwrap(), "it didn't ask again");
    }

    #[test]
    fn a_node_does_not_start_with_a_failed_shard() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = Ledger::create(dir.path(), 1).unwrap();
        let places = ledger.actors.places();
        places.ask(ShardId(0), Tables { until: None }, |_| panic!("a bug"));
        let error = Database::new(ledger, None).err().unwrap().to_string();
        assert!(error.contains("shard 0 gave no answer"), "{error}");
        assert!(error.contains("hit a bug"), "{error}");
    }

    /// Clients decide by the code whether to try again, so each cause needs the right one.
    #[test]
    fn errors_have_the_code_that_clients_look_for() {
        let shard = ShardId(3);
        let io = || std::io::Error::other("disk");
        let unavailable = |cause: Option<&str>| Error::Unavailable {
            shard,
            cause: cause.map(Into::into),
        };
        for (error, expected) in [
            (Reject::AlreadyExists(0).into(), code::UNIQUE),
            (Reject::RowChanged(0).into(), code::SERIALIZATION),
            (Reject::Referenced(0).into(), code::SERIALIZATION),
            (Reject::Missing(0).into(), code::REFERENCE),
            (Reject::Outdated(0).into(), code::NO_TABLE),
            (Reject::TablesChanged(0).into(), code::SERIALIZATION),
            (Reject::TransactionTooLarge.into(), code::TOO_LARGE),
            (Reject::ShardUnavailable(shard).into(), code::UNAVAILABLE),
            (unavailable(None), code::OUTCOME_UNKNOWN),
            (Error::Backup("no".into()), code::NOT_POSSIBLE_NOW),
            (Error::Io(io()), code::IO),
        ] {
            let text = error.to_string();
            assert_eq!(ledger_error(error).code, expected, "{text}");
        }
        // A read has no outcome, so it can just be sent again.
        let read = read_error(unavailable(Some("no disk")));
        assert_eq!(read.code, code::UNAVAILABLE);
        assert_eq!(read.message, "shard 3 is unavailable: no disk");
        assert_eq!(read_error(Error::Io(io())).code, code::IO);
        assert!(
            ledger_error(Reject::TransactionTooLarge.into())
                .hint
                .is_some()
        );
        let corrupt = crate::storage::StorageError::Corrupt("x".into());
        assert_eq!(SqlError::from(corrupt).code, code::CORRUPT);
    }
}
