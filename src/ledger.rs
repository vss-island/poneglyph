//! The public handle: it lays out the files, starts the shard actors and sends them requests.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use tokio::task::block_in_place;

use crate::actor::{ActorSystem, CantLook, Looker, Places, ReplyTo, now};
use crate::cluster::Cluster;
use crate::cluster::link::{self, Link, MAX_CLOCK_DIFFERENCE, Network};
use crate::cluster::moving::MoverThreads;
use crate::cluster::node_file::{self, LogEnd, NodeFile, OwnFile};
use crate::journal::Journal;
use crate::log::{FILE_HEADER_LEN, Log, LogIdentity, RESERVE};
use crate::numbers::{Epoch, ShardCount, Time};
use crate::pace::Pace;
use crate::question::{Ask, EndsBefore, HoldsHaveEnded, ReadFailure, Tables};
use crate::recent::{Changed, Recent};
use crate::record::{Copies, TABLES_SHARD};
use crate::replica::{Files, Members, OpenDirectory, Remedy, Replica, Settings, Vote, VoteFile};
use crate::shard::{Scope, Shard, recover_all};
use crate::sql::error::SqlError;
use crate::sql::interrupt;
use crate::sql::select::{PartResult, Running, Scan};
use crate::state::{State, Table};
use crate::storage::{Directory, FsDirectory, StorageError, StoredFile, sync_dir};
use crate::types::{CommitReceipt, Error, Reject, RowKey, ShardId, Transaction};

/// The manifest is a log header under this shard number. It is written last, so its presence
/// means that every shard's log was created. No shard can have this number, because the count is a
/// `u16` and numbering starts at zero.
pub(crate) const MANIFEST_SHARD: ShardId = ShardId(u16::MAX);

/// How much new data all shards together keep in memory before it goes to their stores, roughly. One
/// shard needs up to twice its part, because it takes in more while it writes.
pub(crate) const MEMORY: usize = 256 << 20;
/// A shard with more than this would take too long to restart, and to prepare what it writes.
const MAX_MEMORY_PER_SHARD: usize = 16 << 20;
/// The file of the [`Journal`].
const JOURNAL: &str = "JOURNAL";
const MIN_MEMORY_PER_SHARD: usize = 1 << 20;

/// The files and shards of an open database, below SQL.
pub(crate) struct Ledger {
    network: Option<Network>,
    pub(crate) movers: Option<MoverThreads>,
    pub(crate) actors: Arc<ActorSystem>,
    pub(crate) identity: LogIdentity,
    pub(crate) dir: PathBuf,
    /// The latest time that this node has seen in an answer. What it sends from then on happens later,
    /// even if the clock of the next shard is behind. So a backup, which ends at some time, can't have
    /// a row without having the table that it was meant for.
    seen: AtomicU64,
    /// Which rows it has changed.
    recent: Recent,
    _lock: DirectoryLock,
}

impl Drop for Ledger {
    fn drop(&mut self) {
        // First nothing new arrives from other nodes, then no more shards come or go, then the actors
        // stop, and only after this can another process get in.
        self.network = None;
        self.movers = None;
        self.actors.stop_all();
    }
}

impl Ledger {
    /// Creates a ledger in `dir`. The number of shards can't be changed later, so choose more than
    /// you have machines: shards can move between machines but not split.
    pub fn create(dir: impl AsRef<Path>, shard_count: u16) -> Result<Self, Error> {
        let shard_count = ShardCount::new(shard_count).ok_or(Error::InvalidShardCount)?;
        let mut database = [0; 16];
        getrandom::fill(&mut database).map_err(io::Error::other)?;
        let manifest = LogIdentity {
            database: u128::from_le_bytes(database),
            shard: MANIFEST_SHARD,
            shard_count,
        };
        let dir = dir.as_ref();
        let lock = Self::make_files(dir, &manifest, None, make_empty_logs)?;
        Self::start(dir, lock, None, None)
    }

    /// Creates the part of a ledger that belongs to one node of a cluster, and connects to the
    /// other nodes. Do this once for every node, and use [`Ledger::open_node`] from then on.
    ///
    /// Other nodes connect to `listener`. They need to reach it at the node's address in the
    /// cluster file.
    pub fn create_node(
        dir: impl AsRef<Path>,
        cluster: &Cluster,
        node: u16,
        listener: TcpListener,
    ) -> Result<Self, Error> {
        let manifest = LogIdentity {
            database: cluster.database,
            shard: MANIFEST_SHARD,
            shard_count: cluster.shard_count,
        };
        let file = NodeFile::new(node, cluster.first_shards(node)?)?;
        if cluster.restored.is_some() && !file.shards.is_empty() {
            return Err(Error::Cluster(format!(
                "this cluster is restored from a backup, so node {node} needs the backup too"
            )));
        }
        let dir = dir.as_ref();
        let lock = Self::make_files(dir, &manifest, Some(file), make_empty_logs)?;
        Self::start(dir, lock, None, Some((cluster, node, listener)))
    }

    /// Makes all files of a new ledger. With a `node`, only its shards. `make_logs` gets the directory,
    /// the identity of any shard, and the shards whose logs it has to make.
    pub(crate) fn make_files(
        dir: &Path,
        identity: &LogIdentity,
        node: Option<NodeFile>,
        make_logs: impl FnOnce(&Path, &LogIdentity, &[ShardId]) -> Result<(), Error>,
    ) -> Result<DirectoryLock, Error> {
        // It can be the folder of something else too, which others may need.
        let is_own = fs::read_dir(dir).map_or(true, |mut files| files.next().is_none());
        fs::create_dir_all(dir)?;
        let lock = lock(dir)?;
        if is_own {
            make_private(dir);
        }
        let manifest = manifest_path(dir);
        if manifest.try_exists()? {
            return Err(Error::AlreadyExists(dir.into()));
        }

        refuse_existing_history(dir)?;

        // What a crash during an earlier attempt left may be for something else.
        for name in [node_file::NAME, JOURNAL] {
            match fs::remove_file(dir.join(name)) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        let shards: Vec<_> = match &node {
            Some(node) => node.shards.iter().map(|h| h.shard).collect(),
            None => identity.shard_count.shards().collect(),
        };
        make_logs(dir, identity, &shards)?;
        if let Some(node) = node {
            for (shard, voters) in node.copies() {
                let identity = LogIdentity { shard, ..*identity };
                let copies = Copies::only(&voters);
                let members = Members { since: 0, copies };
                let directory = vote_directory(dir)?;
                let created = VoteFile::create(directory, identity, Vote::default(), members);
                created.map_err(|e| storage_error(dir, shard, e))?;
            }
            node.write(dir)?;
        }
        sync_dir(dir)?;

        let tmp = dir.join("MANIFEST.tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(&identity.encode())?;
        file.sync_all()?;
        fs::rename(&tmp, &manifest)?;
        sync_dir(dir)?;
        if let Some(parent) = fs::canonicalize(dir)?.parent() {
            sync_dir(parent)?;
        }
        Ok(lock)
    }

    /// Opens an existing ledger. Anything that a crash interrupted is finished before this returns.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, Error> {
        Self::open_in(dir.as_ref(), None, None)
    }

    /// Like [`Ledger::open`], but each shard keeps only about this many bytes of new data in memory.
    /// No answer depends on it. With very little, a test reaches the code for data on disk soon.
    pub fn open_with_memory(dir: impl AsRef<Path>, bytes_per_shard: usize) -> Result<Self, Error> {
        Self::open_in(dir.as_ref(), Some(bytes_per_shard), None)
    }

    /// Opens one node of a cluster, which [`Ledger::create_node`] made. This doesn't wait for the
    /// other nodes. Until one of them is connected, its shards count as unavailable.
    pub fn open_node(
        dir: impl AsRef<Path>,
        cluster: &Cluster,
        node: u16,
        listener: TcpListener,
    ) -> Result<Self, Error> {
        Self::open_in(dir.as_ref(), None, Some((cluster, node, listener)))
    }

    fn open_in(dir: &Path, memory: Option<usize>, node: Option<OwnNode>) -> Result<Self, Error> {
        if !manifest_path(dir).try_exists()? {
            return Err(Error::NotFound(dir.into()));
        }
        let lock = lock(dir)?;
        Self::start(dir, lock, memory, node)
    }

    fn start(
        dir: &Path,
        lock: DirectoryLock,
        memory: Option<usize>,
        node: Option<OwnNode>,
    ) -> Result<Self, Error> {
        let path = manifest_path(dir);
        let manifest = fs::read(&path)?
            .as_slice()
            .try_into()
            .map_err(|_| "it has the wrong size".to_string())
            .and_then(LogIdentity::decode)
            .and_then(|m| {
                if m.shard == MANIFEST_SHARD {
                    Ok(m)
                } else {
                    Err("it is not a ledger's manifest".into())
                }
            })
            .map_err(|detail| Error::Corrupt { path, detail })?;

        let node_file = own_node_file(dir, &manifest, node.as_ref())?;
        let own_shards = match &node_file {
            Some(file) => file.running(),
            None => {
                let shards = manifest.shard_count.shards();
                shards.map(|shard| (shard, Epoch::FIRST)).collect()
            }
        };

        let journal = open_journal(dir, &manifest)?;
        // Open every log before starting any thread, so a damaged one leaves nothing running.
        let copies = node_file.as_ref().map_or(Vec::new(), NodeFile::copies);
        let count = own_shards.len() + copies.len();
        let part = memory.unwrap_or_else(|| memory_per_shard(count));
        let shards = own_shards.iter().map(|(id, epoch)| {
            let mut shard = open_shard(dir, &manifest, *id, part)?;
            let set = shard.set_epoch(*epoch);
            set.map_err(|e| storage_error(dir, *id, e))?;
            Ok(shard)
        });
        let mut shards = shards.collect::<Result<Vec<_>, Error>>()?;
        recover_all(&mut shards).map_err(|(shard, e)| storage_error(dir, shard, e))?;

        let links = node.iter().flat_map(|(cluster, own, _)| {
            let others = cluster.nodes.iter().filter(move |n| n.number != *own);
            others.map(|n| Arc::new(Link::new(n.number)))
        });
        let shards = shards.into_iter().zip(own_shards);
        let shards = shards.map(|(shard, (_, epoch))| (shard, epoch));
        let actors = ActorSystem::start(
            shards.collect(),
            manifest.shard_count,
            links.collect(),
            Some(journal),
        )?;
        let actors = Arc::new(actors);
        if let Some(file) = &node_file {
            learn_members(dir, &manifest, file, actors.places())?;
        }
        for (shard, copies) in copies {
            let own = node_file.as_ref().expect("it has the copies").node;
            let replica = open_copy(dir, &manifest, shard, (own, &copies), part, false);
            actors.add_copy(shard, replica)?;
        }
        let (mut movers, mut network) = (None, None);
        if let (Some((cluster, _, listener)), Some(mut file)) = (node, node_file) {
            file.count_start()?;
            file.write(dir)?;
            let file = Arc::new(OwnFile::new(dir.into(), file));
            let threads = MoverThreads::start(file.clone(), manifest, memory, actors.clone())?;
            let mover = threads.mover.clone();
            // A crash may have come before a copy that isn't needed any more was deleted.
            mover.members_changed(manifest.shard_count.shards().collect());
            movers = Some(threads);
            let places = actors.places().clone();
            network = Some(link::start(cluster.clone(), listener, places, file, mover)?);
        }
        Ok(Self {
            network,
            movers,
            actors,
            identity: manifest,
            dir: dir.into(),
            seen: AtomicU64::new(0),
            recent: Recent::default(),
            _lock: lock,
        })
    }

    pub(crate) fn places(&self) -> &Places {
        self.actors.places()
    }

    pub fn shard_count(&self) -> ShardCount {
        self.identity.shard_count
    }

    /// Notes a time that somebody may know of from now on.
    pub(crate) fn saw(&self, at: Time) {
        self.seen.fetch_max(at.get(), Ordering::SeqCst);
    }

    fn send(
        &self,
        shard: ShardId,
        mut transaction: Transaction,
        reply_to: ReplyTo,
        can_wait: bool,
    ) {
        transaction.after = Time::new(self.seen.load(Ordering::SeqCst));
        self.places().commit(shard, transaction, reply_to, can_wait);
    }

    /// Whether a shard is on this node and can't run until the node is restarted.
    pub(crate) fn has_failed(&self, shard: ShardId) -> bool {
        self.places().has_failed(shard)
    }

    /// Whether a shard is on this node.
    #[cfg(test)]
    pub(crate) fn has_shard(&self, shard: ShardId) -> bool {
        self.places().has(shard)
    }

    /// Makes every change in the transaction at the same moment, or none of them.
    ///
    /// Rows that were already there are reported as duplicates and not made again.
    ///
    /// `can_wait` means that this thread has nothing else to do and may wait for the disk.
    pub(crate) async fn commit(
        &self,
        transaction: Transaction,
        can_wait: bool,
    ) -> Result<CommitReceipt, Error> {
        let (shard, changed, reply) = self.start_commit(transaction, can_wait);
        let reply = reply.await.ok();
        self.end_commit(&shard, changed, reply)
    }

    /// The same for a thread that can wait.
    pub(crate) fn commit_and_wait(&self, transaction: Transaction) -> Result<CommitReceipt, Error> {
        let (shard, changed, reply) = self.start_commit(transaction, true);
        self.end_commit(&shard, changed, reply.blocking_recv().ok())
    }

    fn start_commit(
        &self,
        transaction: Transaction,
        can_wait: bool,
    ) -> (
        Arc<AtomicU16>,
        Option<Changed>,
        oneshot::Receiver<Result<CommitReceipt, Reject>>,
    ) {
        let shard = self.places().coordinator(&transaction);
        let has_copies = self.places().has_copies();
        let changed = has_copies.then(|| Changed::by(&transaction, &self.recent));
        let (channel, reply) = oneshot::channel();
        let coordinator = Arc::new(AtomicU16::new(shard.0));
        let reply_to = ReplyTo::Client {
            channel,
            coordinator: coordinator.clone(),
        };
        self.send(shard, transaction, reply_to, can_wait);
        (coordinator, changed, reply)
    }

    fn end_commit(
        &self,
        coordinator: &AtomicU16,
        changed: Option<Changed>,
        reply: Option<Result<CommitReceipt, Reject>>,
    ) -> Result<CommitReceipt, Error> {
        if let Some(changed) = changed {
            let at = match &reply {
                Some(Ok(receipt)) => receipt.posted_at,
                // It may have been made anyway, or was refused because of something that a copy here doesn't know yet. If the
                // client tries again soon, it should hear of that.
                _ => trust_again(),
            };
            self.recent.note(&changed, at);
        }
        let result = reply.ok_or_else(|| {
            // Another shard can have taken it over meanwhile.
            self.unavailable(ShardId(coordinator.load(Ordering::Acquire)))
        })?;
        let receipt = result.map_err(Error::Rejected)?;
        self.saw(receipt.posted_at);
        Ok(receipt)
    }

    /// The same, but nobody hears of the outcome.
    pub(crate) fn commit_unseen(&self, transaction: Transaction) {
        let shard = self.places().coordinator(&transaction);
        self.send(
            shard,
            transaction,
            ReplyTo::client(oneshot::channel().0, shard),
            false,
        );
    }

    /// All tables. If there is `until`, all later calls return no others from before that time, which must be
    /// one that a clock has reached. Fails if there is no answer by `deadline`.
    pub(crate) fn tables(
        &self,
        until: Option<Time>,
        deadline: Option<Instant>,
    ) -> Result<Arc<Vec<Table>>, Error> {
        let mut answers = self.ask_each_until([(TABLES_SHARD, Tables { until })], deadline)?;
        Ok(answers.pop().expect("one answer per shard"))
    }

    /// Asks one shard, without blocking the thread until it answers.
    pub(crate) async fn ask<Q: Ask>(
        &self,
        shard: ShardId,
        question: Q,
    ) -> Result<Q::Answer, Error> {
        let (channel, reply) = oneshot::channel();
        self.places().ask(shard, question, move |answer| {
            let _ = channel.send(answer);
        });
        match reply.await {
            Ok(result) => result.map_err(|e| self.read_failed(shard, e)),
            Err(_) => Err(self.unavailable(shard)),
        }
    }

    /// Answers these scans on this thread, as of the same moment, if all shards are here and have nothing else to do, and
    /// it doesn't take long. See [`Places::look`].
    ///
    /// The scans must be of the same query, and [`Latest`](crate::sql::select::ReadAt::Latest). If they take too long, that is an error, as
    /// when a shard is asked.
    pub(crate) fn look(
        &self,
        scans: &[(ShardId, Arc<Scan>)],
    ) -> Result<Result<Vec<PartResult>, SqlError>, CantLook> {
        let shards = scans.iter().map(|(shard, scan)| (*shard, scan.scope()));
        let shards: Vec<_> = shards.collect();
        let read = |states: &[(&State, Option<Time>)]| {
            let pace = Pace::strict_time(LOOKING_TIME);
            let scans = scans.iter().zip(states);
            let shards = scans.map(|((_, scan), (state, at))| (scan, *state, *at));
            Running::run_all(shards, &pace)
        };
        self.places().look(&shards, read)
    }

    /// See [`Places::wait_to_look`].
    pub(crate) fn wait_to_look(&self, shard: ShardId) -> Option<Looker> {
        self.places().wait_to_look(shard)
    }

    /// Looks at a single shard, see [`Places::look`].
    pub(crate) fn look_at<R>(
        &self,
        shard: ShardId,
        scope: &Scope,
        read: impl FnOnce(&State, Option<Time>) -> R,
    ) -> Result<R, CantLook> {
        self.places().look_at(shard, scope, read)
    }

    /// Gives `read` what the copy on this node has of a shard that another node leads, if it knows of all changes of this row that
    /// clients of this node have made. It may not know of those of others yet, so whoever uses this must check the row at the
    /// commit. Returns nothing if the leader has to be asked.
    pub(crate) fn look_behind<R>(
        &self,
        shard: ShardId,
        key: &RowKey,
        read: impl FnOnce(&State) -> Option<R>,
    ) -> Option<R> {
        let latest = self.recent.latest(key);
        self.places().look_behind(shard, key, latest, read)
    }

    /// For a while, [`Self::look_behind`] doesn't use a copy for this row, because it has just been found to be behind.
    pub(crate) fn doubt(&self, key: &RowKey) {
        self.recent.note(&self.recent.only(key), trust_again());
    }

    /// Looks at some shards at the same moment, see [`Places::look`].
    pub(crate) fn look_at_all<R>(
        &self,
        shards: &[(ShardId, Scope)],
        read: impl FnOnce(&[(&State, Option<Time>)]) -> R,
    ) -> Result<R, CantLook> {
        self.places().look(shards, read)
    }

    /// Runs scans of the same query that read as of a time. Looks at those shards itself that have nothing else to do. What
    /// takes longer goes on in the shards, at the same time. Also returns whether nothing had to.
    pub(crate) fn scan_each(
        &self,
        scans: Vec<(ShardId, Arc<Scan>)>,
    ) -> Result<(Vec<Result<PartResult, SqlError>>, bool), Error> {
        let pace = Pace::strict_time(STARTING_TIME);
        let mut parts = Vec::new();
        let mut rest = Vec::new();
        let mut has_time = true;
        // What was found in some shards comes together at once, which is faster than merging it.
        let mut found: Option<Running> = None;
        for (shard, scan) in scans {
            let scope = scan.scope();
            // Others couldn't pause.
            if !has_time || !matches!(scope, Scope::Snapshot(_) | Scope::RowAt(..)) {
                rest.push((shard, Running::new(scan)));
                continue;
            }
            let look = self.look_at(shard, &scope, |state, _| {
                let mut running = match found.take() {
                    Some(mut running) => {
                        running.go_to(scan.clone());
                        running
                    }
                    None => Running::new(scan.clone()),
                };
                let end = running.look(state, &pace);
                (running, end)
            });
            match look {
                Ok((running, Some(Ok(())))) if running.is_by_shard() => {
                    parts.extend(running.end().map(Ok));
                }
                Ok((running, Some(Ok(())))) => found = Some(running),
                Ok((_, Some(Err(e)))) => parts.push(Err(e)),
                Ok((running, None)) => {
                    has_time = false;
                    rest.push((shard, running));
                }
                Err(_) => rest.push((shard, Running::new(scan))),
            }
        }
        parts.extend(found.and_then(Running::end).map(Ok));
        let was_quick = rest.is_empty();
        if !was_quick {
            // The other clients of this thread shouldn't have to wait too.
            parts.extend(block_in_place(|| self.ask_each(rest))?);
        }
        Ok((parts, was_quick))
    }

    /// Asks each of these shards at the same time. The answers come in any order. If this is for a statement that has to
    /// end, it stops waiting, and then the error says nothing.
    pub(crate) fn ask_each<Q: Ask>(
        &self,
        questions: impl IntoIterator<Item = (ShardId, Q)>,
    ) -> Result<Vec<Q::Answer>, Error> {
        self.ask_each_until(questions, None)
    }

    fn ask_each_until<Q: Ask>(
        &self,
        questions: impl IntoIterator<Item = (ShardId, Q)>,
        deadline: Option<Instant>,
    ) -> Result<Vec<Q::Answer>, Error> {
        let (channel, replies) = channel();
        let mut waiting = BTreeSet::new();
        for (shard, question) in questions {
            waiting.insert(shard);
            let channel = channel.clone();
            self.places().ask(shard, question, move |answer| {
                let _ = channel.send((shard, answer));
            });
        }
        drop(channel);
        let mut answers = Vec::new();
        // Without the limit, this would sleep once more until the channel is closed.
        for (shard, result) in until(&replies, deadline).take(waiting.len()) {
            waiting.remove(&shard);
            answers.push(result.map_err(|e| self.read_failed(shard, e))?);
        }
        match waiting.first() {
            Some(shard) => Err(self.unavailable(*shard)),
            None => Ok(answers),
        }
    }

    /// Waits until all transactions have ended that hold something on any shard now.
    pub(crate) fn wait_for_holds(&self) -> Result<(), Error> {
        let shards = self.shard_count().shards();
        let questions = shards.map(|shard| (shard, HoldsHaveEnded));
        self.ask_each(questions)?;
        Ok(())
    }

    /// The time of now for a snapshot of all shards. It is not before anything that was
    /// confirmed until now.
    pub(crate) fn snapshot(&self) -> Result<Time, Error> {
        self.latest_clock(self.shard_count().shards(), None)
    }

    /// Like [`Self::snapshot`], but if nothing changes, this can be long ago. So it is only for reading.
    pub(crate) fn time_to_read(&self) -> Result<Time, Error> {
        let mut latest = Time::ZERO;
        let mut others = Vec::new();
        for shard in self.shard_count().shards() {
            match self.places().seen(shard) {
                Some(at) => latest = latest.max(at),
                None => others.push(shard),
            }
        }
        if others.is_empty() {
            return Ok(latest);
        }
        let clock = block_in_place(|| self.latest_clock(others, None))?;
        Ok(latest.max(clock))
    }

    /// Like [`Self::snapshot`], for several reads one after the other. Whatever is sent to any shard after this has a later
    /// time, also if its clock is behind that of another one.
    pub(crate) fn lasting_snapshot(&self, has_other_nodes: bool) -> Result<Time, Error> {
        let at = self.snapshot()?;
        self.saw(at);
        // Other nodes don't know of it.
        if has_other_nodes {
            let shards = self.shard_count().shards();
            self.ask_each(shards.map(|shard| (shard, EndsBefore(at))))?;
        }
        Ok(at)
    }

    /// The same without waiting for anything, if this node has all shards and they can be looked at.
    pub(crate) fn quick_snapshot(&self) -> Option<Time> {
        let at = self.places().look_at_clocks().ok()?;
        self.saw(at);
        Some(at)
    }

    /// Like [`Self::snapshot`], but fails if a shard doesn't answer by `deadline`.
    pub(crate) fn snapshot_before(&self, deadline: Instant) -> Result<Time, Error> {
        self.latest_clock(self.shard_count().shards(), Some(deadline))
    }

    /// Makes sure that whatever this node sends from now on happens after all that one shard has done.
    /// Returns the time of that shard.
    pub(crate) fn catch_up_with(&self, shard: ShardId) -> Result<Time, Error> {
        let at = self.latest_clock([shard], None)?;
        self.saw(at);
        Ok(at)
    }

    /// Like [`Self::snapshot`], but without the shards that have stopped. So those can have confirmed something
    /// later. Fails only if none is left.
    pub(crate) fn latest_known_clock(&self) -> Result<Time, Error> {
        let (clocks, stopped) = self.collect_known(self.shard_count().shards(), None, self.clock());
        match (clocks.into_values().max(), stopped.first()) {
            // Those that are missing may not have stopped if the statement has to end.
            (_, Some(shard)) if interrupt::check().is_err() => Err(self.unavailable(*shard)),
            (None, Some(shard)) => Err(self.unavailable(*shard)),
            (latest, _) => Ok(latest.unwrap_or(Time::ZERO)),
        }
    }

    fn latest_clock(
        &self,
        shards: impl IntoIterator<Item = ShardId>,
        deadline: Option<Instant>,
    ) -> Result<Time, Error> {
        let clocks = self.collect(shards, deadline, self.clock())?;
        Ok(clocks.into_values().max().unwrap_or(Time::ZERO))
    }

    /// Asks a shard for its clock, for [`Self::collect`].
    fn clock(&self) -> impl Fn(ShardId, Sender<(ShardId, Time)>) {
        |shard, channel| {
            self.places().clock(shard, move |clock| {
                let _ = channel.send((shard, clock));
            });
        }
    }

    /// Waits until everything has ended that a shard has held since before this time. Fails if a shard doesn't answer by
    /// `deadline`.
    pub(crate) fn wait_for_holds_before(&self, at: Time, deadline: Instant) -> Result<(), Error> {
        let shards = self.shard_count().shards();
        self.ask_each_until(shards.map(|shard| (shard, EndsBefore(at))), Some(deadline))?;
        Ok(())
    }

    /// Where the logs of these shards end once they have every record up to a time. See
    /// [`crate::shard::Input::End`]. Fails if a shard doesn't answer by `deadline`.
    pub(crate) fn ends(
        &self,
        shards: impl IntoIterator<Item = ShardId>,
        at: Time,
        deadline: Instant,
    ) -> Result<BTreeMap<ShardId, LogEnd>, Error> {
        self.collect(shards, Some(deadline), |shard, channel| {
            self.places().end(shard, at, move |end| {
                let _ = channel.send((shard, end));
            });
        })
    }

    /// Asks each shard with `ask`, at the same time, and waits for all answers, or until `deadline`.
    fn collect<T>(
        &self,
        shards: impl IntoIterator<Item = ShardId>,
        deadline: Option<Instant>,
        ask: impl Fn(ShardId, Sender<(ShardId, T)>),
    ) -> Result<BTreeMap<ShardId, T>, Error> {
        let (answers, waiting) = self.collect_known(shards, deadline, ask);
        match waiting.first() {
            Some(shard) => Err(self.unavailable(*shard)),
            None => Ok(answers),
        }
    }

    /// The same, but also returns the shards that gave no answer instead of failing.
    fn collect_known<T>(
        &self,
        shards: impl IntoIterator<Item = ShardId>,
        deadline: Option<Instant>,
        ask: impl Fn(ShardId, Sender<(ShardId, T)>),
    ) -> (BTreeMap<ShardId, T>, BTreeSet<ShardId>) {
        let (channel, replies) = channel();
        let mut waiting: BTreeSet<_> = shards.into_iter().collect();
        for shard in &waiting {
            ask(*shard, channel.clone());
        }
        drop(channel);
        let mut answers = BTreeMap::new();
        for (shard, answer) in until(&replies, deadline).take(waiting.len()) {
            waiting.remove(&shard);
            answers.insert(shard, answer);
        }
        (answers, waiting)
    }

    fn read_failed(&self, shard: ShardId, failure: ReadFailure) -> Error {
        match failure {
            ReadFailure::Stopped(stopped) => self.unavailable(stopped),
            ReadFailure::Remote(detail) => Error::Remote { shard, detail },
        }
    }

    fn unavailable(&self, shard: ShardId) -> Error {
        Error::Unavailable {
            shard,
            cause: self.places().failure(shard),
        }
    }
}

#[cfg(test)]
impl Ledger {
    /// Makes a row in the table of the simulation.
    pub(crate) fn insert(&self, place: u16, local: u64) -> Result<(), Error> {
        let row = crate::sim::insert(place.into(), local, 0);
        futures::executor::block_on(self.commit(crate::sim::all_of([row]), true)).map(drop)
    }

    /// Whether that row is there.
    pub(crate) fn has_row(&self, place: u16, local: u64) -> Result<bool, Error> {
        let latest = crate::sql::select::ReadAt::Latest;
        let scan = crate::sql::select::Scan::rows(crate::sim::ROWS, 3, None, latest);
        let shard = self
            .shard_count()
            .shard_of(crate::numbers::RowPlace::new(place));
        let answers = self.ask_each([(shard, Arc::new(scan))])?;
        let mut rows = answers
            .into_iter()
            .flat_map(|part| part.unwrap().into_values());
        let row = [i64::from(place), local as i64, 0].map(crate::sql::value::Value::Int);
        Ok(rows.any(|r| r == row))
    }
}

/// What arrives until the channel is closed, `deadline` is over, or the statement that asks has to end.
fn until<T>(replies: &Receiver<T>, deadline: Option<Instant>) -> impl Iterator<Item = T> {
    /// How long to wait before looking whether it has to.
    const STEP: Duration = Duration::from_millis(10);
    std::iter::from_fn(move || {
        loop {
            let left = deadline.map(|end| end.saturating_duration_since(Instant::now()));
            match replies.recv_timeout(left.map_or(STEP, |left| left.min(STEP))) {
                Ok(reply) => return Some(reply),
                Err(RecvTimeoutError::Disconnected) => return None,
                Err(RecvTimeoutError::Timeout) => {
                    if interrupt::check().is_err() || left.is_some_and(|left| left <= STEP) {
                        return None;
                    }
                }
            }
        }
    })
}

/// The cluster, the number of this node, and where the others connect to it.
type OwnNode<'a> = (&'a Cluster, u16, TcpListener);

/// The file that says which shards are here, or `None` if all are. Fails if this isn't the directory
/// of this node.
fn own_node_file(
    dir: &Path,
    manifest: &LogIdentity,
    node: Option<&OwnNode>,
) -> Result<Option<NodeFile>, Error> {
    let place = dir.display();
    let detail = match (NodeFile::read(dir)?, node) {
        (None, None) => return Ok(None),
        (Some(file), None) => {
            format!("{place} belongs to node {} of a cluster", file.node)
        }
        (None, Some(_)) => {
            format!("{place} has a whole database, which can't be a node of a cluster")
        }
        (Some(_), Some((cluster, ..)))
            if (cluster.database, cluster.shard_count)
                != (manifest.database, manifest.shard_count) =>
        {
            format!("{place} belongs to another cluster than the one in the cluster file")
        }
        (Some(file), Some((_, own, _))) if file.node != *own => {
            format!("{place} belongs to node {}, not to node {own}", file.node)
        }
        (Some(file), Some(_)) if file.is_refused => {
            format!(
                "another node has said that {place} isn't the newest directory of node {}, so what it \
                 has can't be used",
                file.node
            )
        }
        (Some(file), Some((cluster, own, _))) => {
            cluster.node(*own)?;
            return Ok(Some(file));
        }
    };
    Err(Error::Cluster(detail))
}

fn make_empty_logs(dir: &Path, identity: &LogIdentity, shards: &[ShardId]) -> Result<(), Error> {
    for shard in shards {
        let mut file = File::create(log_path(dir, *shard))?;
        let shard = *shard;
        Log::create(&mut file, &LogIdentity { shard, ..*identity })?;
    }
    Ok(())
}

/// How much new data each of `count` shards keeps in memory.
pub(crate) fn memory_per_shard(count: usize) -> usize {
    (MEMORY / count.max(1)).clamp(MIN_MEMORY_PER_SHARD, MAX_MEMORY_PER_SHARD)
}

/// For so long after a copy was opened, or after a change of a row has failed, nobody trusts what a copy says that may be behind.
pub(crate) const TRUST_AGAIN: Duration = Duration::from_secs(1);

/// A copy must know of everything until then before anybody looks at it for such a row again. That is in the future for the clock of
/// every node, or a copy could know of it at once.
fn trust_again() -> Time {
    let wait = MAX_CLOCK_DIFFERENCE + TRUST_AGAIN;
    Time::new(now().get() + wait.as_nanos() as u64)
}

/// How long a thread looks at shards itself before it leaves the rest to them.
const STARTING_TIME: Duration = Duration::from_micros(200);
/// The same for what can't pause. If it isn't done then, all of that was for nothing.
pub(crate) const LOOKING_TIME: Duration = Duration::from_millis(1);

/// A shard with its log in a real file.
pub(crate) type FileShard = Shard<File, ReplyTo>;

/// Opens the files of a shard. `identity` is that of any shard of the same ledger.
pub(crate) fn open_shard(
    dir: &Path,
    identity: &LogIdentity,
    shard: ShardId,
    memory: usize,
) -> Result<FileShard, Error> {
    let file = open_log(dir, shard)?;
    let identity = LogIdentity { shard, ..*identity };
    let directory = FsDirectory::open(store_path(dir, shard))?;
    let opened = Shard::open(file, Box::new(directory), &identity, memory);
    let mut opened = opened.map_err(|e| storage_error(dir, shard, e))?;
    opened.reserve_ahead(RESERVE);
    Ok(opened)
}

/// Why the copy of a shard on this node doesn't run.
#[derive(Clone, Debug)]
pub(crate) struct CopyFailure {
    pub reason: String,
    /// What the node can do about it by itself.
    pub remedy: Option<Remedy>,
}

/// Opens the files of a copy of a shard, and repairs them if necessary. With `check`, reads all of them.
/// `own` is the number of this node, and `first` is [`Holding::copies`](node_file::Holding).
pub(crate) fn open_copy(
    dir: &Path,
    identity: &LogIdentity,
    shard: ShardId,
    (own, first): (u16, &[u16]),
    memory: usize,
    check: bool,
) -> Result<Replica<File, ReplyTo>, CopyFailure> {
    let identity = LogIdentity { shard, ..*identity };
    let settings = Settings {
        identity,
        id: own.into(),
        memory,
        patience: None,
    };
    let directory = |path: PathBuf| -> OpenDirectory {
        Arc::new(move || Ok(Box::new(FsDirectory::open(path.clone())?)))
    };
    let files = Files {
        log: || {
            open_log(dir, shard).map_err(|e| match e {
                Error::Io(e) => StorageError::Io(e),
                e => StorageError::Corrupt(e.to_string()),
            })
        },
        directory: directory(dir.into()),
        store: directory(store_path(dir, shard)),
    };
    let opened = files.open(&settings, first, check);
    opened.map_err(|(e, remedy)| CopyFailure {
        reason: storage_error(dir, shard, e).to_string(),
        remedy,
    })
}

/// Lets `places` know what the files on this node say about who has the copies. This includes shards
/// whose copy here was deleted, because other nodes may not have heard of that yet.
fn learn_members(
    dir: &Path,
    identity: &LogIdentity,
    node: &NodeFile,
    places: &Places,
) -> Result<(), Error> {
    for shard in identity.shard_count.shards() {
        let first = node.get(shard).map_or(&[][..], |h| &h.copies);
        let shard_identity = LogIdentity { shard, ..*identity };
        let known = VoteFile::known_members(vote_directory(dir)?, shard_identity, first);
        let known = known.unwrap_or_else(|e| {
            eprintln!("can't tell who has the copies of shard {}: {e}", shard.0);
            None
        });
        let is_first = !first.is_empty();
        // Without a copy here, the first ones can only be from an attempt to share the shard that a crash
        // ended, so they don't count. The shard may even have moved to another node since.
        let known = known.filter(|members| is_first || members.since > 0);
        let first = || Members {
            since: 0,
            copies: Copies::only(first),
        };
        if let Some(members) = known.or_else(|| is_first.then(first)) {
            places.learn_members(shard, members);
        }
    }
    Ok(())
}

/// Keeps other users of the machine from the files in `dir`, which would tell them more than the server does.
fn make_private(dir: &Path) {
    #[cfg(unix)]
    {
        let permissions = std::os::unix::fs::PermissionsExt::from_mode(0o700);
        // Somebody else can own the folder, such as one that a container gets. Then it is up to them.
        let _ = fs::set_permissions(dir, permissions);
    }
}

/// Where the votes of the copies are.
pub(crate) fn vote_directory(dir: &Path) -> io::Result<Box<dyn Directory>> {
    Ok(Box::new(FsDirectory::open(dir.into())?))
}

fn open_log(dir: &Path, shard: ShardId) -> Result<File, Error> {
    let path = log_path(dir, shard);
    match OpenOptions::new().read(true).write(true).open(&path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Err(Error::Corrupt {
            path,
            detail: "the shard's log is missing".into(),
        }),
        other => Ok(other?),
    }
}

/// Finishes the logs of a node, if a crash came before what is in its journal was synced there too.
fn open_journal(dir: &Path, identity: &LogIdentity) -> Result<Journal, Error> {
    let path = dir.join(JOURNAL);
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    let is_new = !path.try_exists()?;
    let file = options.open(&path)?;
    if is_new {
        sync_dir(dir)?;
    }
    let logs = dir.to_path_buf();
    let open_log = move |shard| -> io::Result<StoredFile> {
        let path = log_path(&logs, shard);
        Ok(Box::new(
            OpenOptions::new().read(true).write(true).open(path)?,
        ))
    };
    let journal = Journal::open(Box::new(file), identity.database, open_log);
    journal.map_err(|e| match e {
        StorageError::Io(e) => Error::Io(e),
        e => Error::Corrupt {
            path,
            detail: e.to_string(),
        },
    })
}

/// Checks every log in `dir` before a new ledger touches any of them.
///
/// A store is only made once there is a manifest. Logs without records are left over from a crash
/// during creation. Anything more is history whose manifest went missing.
fn refuse_existing_history(dir: &Path) -> Result<(), Error> {
    for file in fs::read_dir(dir)? {
        let file = file?;
        let name = file.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("shard-")
            && (file.file_type()?.is_dir()
                || name.ends_with(".log") && file.metadata()?.len() > FILE_HEADER_LEN as u64)
        {
            return Err(Error::Corrupt {
                path: file.path(),
                detail: "it holds records, but the ledger's manifest is missing".into(),
            });
        }
    }
    Ok(())
}

pub(crate) fn storage_error(dir: &Path, shard: ShardId, e: StorageError) -> Error {
    match e {
        StorageError::Io(e) => Error::Io(e),
        StorageError::Corrupt(detail) => Error::Corrupt {
            path: log_path(dir, shard),
            detail,
        },
        StorageError::CorruptStore { file, detail } => Error::Corrupt {
            path: store_path(dir, shard),
            detail: format!(
                "{file}: {detail}. Everything in this directory can be made again from the log. \
                 Move the directory away while the database is stopped, and start it again"
            ),
        },
    }
}

fn manifest_path(dir: &Path) -> PathBuf {
    dir.join("MANIFEST")
}

pub(crate) fn log_path(dir: &Path, shard: ShardId) -> PathBuf {
    dir.join(format!("shard-{:05}.log", shard.0))
}

/// The directory of a shard's store.
pub(crate) fn store_path(dir: &Path, shard: ShardId) -> PathBuf {
    dir.join(format!("shard-{:05}", shard.0))
}

/// Keeps other processes out of a directory until it is dropped.
pub(crate) struct DirectoryLock(File);

impl Drop for DirectoryLock {
    /// Closing the file isn't enough. When this process starts another one, that one has the file open
    /// too for a moment, and the lock would stay until then.
    fn drop(&mut self) {
        // If this fails, closing the file still gives the lock back.
        let _ = self.0.unlock();
    }
}

pub(crate) fn lock(dir: &Path) -> Result<DirectoryLock, Error> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("LOCK"))?;
    match file.try_lock() {
        Ok(()) => Ok(DirectoryLock(file)),
        Err(TryLockError::WouldBlock) => Err(Error::Locked(dir.into())),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_that_never_came_to_be_do_not_count() {
        let identity = LogIdentity {
            database: 42,
            shard: ShardId(0),
            shard_count: ShardCount::new(1).unwrap(),
        };
        // What the file with the vote says since which frame, and whether the node has a copy.
        for (since, has_copy, counts) in [
            (0, false, false), // From a crash while the shard was being shared.
            (0, true, true),
            (5, false, true), // The copy was deleted.
            (5, true, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let copies = Copies::only(&[1]);
            let members = Members { since, copies };
            let votes = vote_directory(dir.path()).unwrap();
            VoteFile::create(votes, identity, Vote::default(), members.clone()).unwrap();
            let shards = match has_copy {
                true => vec![(ShardId(0), vec![1])],
                false => Vec::new(),
            };
            let node = NodeFile::new(1, shards).unwrap();
            let actors = ActorSystem::start::<File>(
                Vec::new(),
                ShardCount::new(1).unwrap(),
                Vec::new(),
                None,
            )
            .unwrap();
            learn_members(dir.path(), &identity, &node, actors.places()).unwrap();
            let known = actors.places().members(ShardId(0));
            assert_eq!(known, counts.then_some(members));
        }
    }
}
