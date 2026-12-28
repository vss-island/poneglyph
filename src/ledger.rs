//! The public handle: it lays out the files, starts the shard actors and sends them requests.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Instant;

use tokio::sync::oneshot;

use crate::actor::{ActorSystem, Places, ReadFailure, ReplyTo};
use crate::cluster::Cluster;
use crate::cluster::link::{self, Link, Network};
use crate::cluster::moving::MoverThreads;
use crate::cluster::node_file::{self, LogEnd, NodeFile, OwnFile};
use crate::log::{FILE_HEADER_LEN, FIRST_EPOCH, Log, LogIdentity};
use crate::question::{Answer, Question};
use crate::replica::{Replica, Settings, VoteFile};
use crate::shard::{Shard, recover_all};
use crate::storage::{Directory, FsDirectory, StorageError, sync_dir};
use crate::types::{
    Account, AccountBalance, AccountId, CommitReceipt, Error, PostedTransfer, Receipt, Reject,
    ShardId, ShardSummary, Totals, Transaction, Transfer, TransferId,
};

/// The manifest is a log header under this shard number. It is written last, so its presence
/// means that every shard's log was created. No shard can have this number, because the count is a
/// `u16` and numbering starts at zero.
pub(crate) const MANIFEST_SHARD: ShardId = ShardId(u16::MAX);

/// How much new data all shards together keep in memory before it goes to their stores, roughly. One
/// shard needs up to twice its part, because it takes in more while it writes.
const MEMORY: usize = 256 << 20;
/// A shard with more than this would take too long to restart, and to prepare what it writes.
const MAX_MEMORY_PER_SHARD: usize = 16 << 20;
const MIN_MEMORY_PER_SHARD: usize = 1 << 20;

/// An open ledger. Share it between threads by reference or in an `Arc`.
///
/// Every call returns after its effect is on disk. Requests that arrive together share one disk
/// sync, so throughput grows with the number of concurrent callers and with
/// [`transfer_many`](Self::transfer_many).
pub struct Ledger {
    network: Option<Network>,
    pub(crate) movers: Option<MoverThreads>,
    pub(crate) actors: Arc<ActorSystem>,
    pub(crate) identity: LogIdentity,
    pub(crate) dir: PathBuf,
    /// The latest time that this node has seen in an answer. What it sends from then on happens later,
    /// even if the clock of the next shard is behind. So a backup, which ends at some time, can't have
    /// a row without having the table that it was meant for.
    seen: AtomicU64,
    _lock: File,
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
        if shard_count == 0 {
            return Err(Error::InvalidShardCount);
        }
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
    ) -> Result<File, Error> {
        fs::create_dir_all(dir)?;
        let lock = lock(dir)?;
        let manifest = manifest_path(dir);
        if manifest.try_exists()? {
            return Err(Error::AlreadyExists(dir.into()));
        }

        refuse_existing_history(dir)?;

        // What a crash during an earlier attempt left may be for something else.
        match fs::remove_file(dir.join(node_file::NAME)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        let shards: Vec<_> = match &node {
            Some(node) => node.shards.iter().map(|h| h.shard).collect(),
            None => (0..identity.shard_count).map(ShardId).collect(),
        };
        make_logs(dir, identity, &shards)?;
        if let Some(node) = node {
            for (shard, _) in node.copies() {
                let identity = LogIdentity { shard, ..*identity };
                let created = VoteFile::create(vote_directory(dir)?, identity);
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
        lock: File,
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
                if m.shard == MANIFEST_SHARD && m.shard_count > 0 {
                    Ok(m)
                } else {
                    Err("it is not a ledger's manifest".into())
                }
            })
            .map_err(|detail| Error::Corrupt { path, detail })?;

        let node_file = own_node_file(dir, &manifest, node.as_ref())?;
        let own_shards = match &node_file {
            Some(file) => file.running(),
            None => (0..manifest.shard_count)
                .map(|n| (ShardId(n), FIRST_EPOCH))
                .collect(),
        };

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
        let actors = ActorSystem::start(shards.collect(), manifest.shard_count, links.collect())?;
        let actors = Arc::new(actors);
        for (shard, copies) in copies {
            let own = node_file.as_ref().expect("it has the copies").node;
            let replica = open_copy(dir, &manifest, shard, (own, &copies), part);
            actors.add_copy(shard, replica.map_err(|e| e.to_string()))?;
        }
        let (mut movers, mut network) = (None, None);
        if let (Some((cluster, _, listener)), Some(mut file)) = (node, node_file) {
            file.count_start()?;
            file.write(dir)?;
            let file = Arc::new(OwnFile::new(dir.into(), file));
            let threads = MoverThreads::start(file.clone(), manifest, memory, actors.clone())?;
            let mover = threads.mover.clone();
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
            _lock: lock,
        })
    }

    pub(crate) fn places(&self) -> &Places {
        self.actors.places()
    }

    pub fn shard_count(&self) -> u16 {
        self.identity.shard_count
    }

    /// Notes a time that somebody may know of from now on.
    fn saw(&self, at: u64) {
        self.seen.fetch_max(at, Ordering::SeqCst);
    }

    fn send(&self, shard: ShardId, mut transaction: Transaction, reply_to: ReplyTo) {
        transaction.after = self.seen.load(Ordering::SeqCst);
        self.places().commit(shard, transaction, reply_to);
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

    /// The shard that an account id belongs to, whether or not the account exists.
    pub fn shard_of(&self, id: AccountId) -> ShardId {
        id.shard(self.shard_count())
    }

    /// Makes every change in the transaction at the same moment, or none of them.
    ///
    /// Sending the same transaction again is safe. Changes that were already made are reported as
    /// duplicates and not made again, whichever transaction made them.
    pub fn commit(&self, transaction: Transaction) -> Result<CommitReceipt, Error> {
        self.commit_many(vec![transaction]).pop().unwrap()
    }

    /// Like [`Self::commit`], but doesn't block the thread.
    pub(crate) async fn commit_async(
        &self,
        transaction: Transaction,
    ) -> Result<CommitReceipt, Error> {
        let shard = transaction.coordinator(self.shard_count());
        let (channel, reply) = oneshot::channel();
        let reply_to = ReplyTo::Task(channel);
        self.send(shard, transaction, reply_to);
        match reply.await {
            Ok(result) => {
                let receipt = result.map_err(Error::Rejected)?;
                self.saw(receipt.posted_at);
                Ok(receipt)
            }
            Err(_) => Err(self.unavailable(shard)),
        }
    }

    /// Opens an account on the shard that its id belongs to. Repeating the same call is harmless.
    pub fn open_account(&self, account: Account) -> Result<(), Error> {
        let mut transaction = Transaction::new();
        transaction.open_account(account);
        self.commit(transaction).map(drop)
    }

    /// Posts a transfer, or finds that it was already posted.
    pub fn transfer(&self, transfer: Transfer) -> Result<Receipt, Error> {
        self.transfer_many(&[transfer]).pop().unwrap()
    }

    /// Posts independent transfers together, which is much faster than one at a time. Results are
    /// in the order of `transfers`, and one that fails does not stop the others. To post them all
    /// or not at all, use [`commit`](Self::commit).
    pub fn transfer_many(&self, transfers: &[Transfer]) -> Vec<Result<Receipt, Error>> {
        let transactions = transfers.iter().map(|transfer| {
            let mut transaction = Transaction::new();
            transaction.transfer(*transfer);
            transaction
        });
        let results = self.commit_many(transactions.collect());
        results
            .into_iter()
            .map(|result| {
                result.map(|receipt| Receipt {
                    posted_at: receipt.posted_at,
                    duplicate: !receipt.duplicates.is_empty(),
                })
            })
            .collect()
    }

    fn commit_many(&self, transactions: Vec<Transaction>) -> Vec<Result<CommitReceipt, Error>> {
        let (channel, replies) = channel();
        let mut shards = Vec::new();
        for (index, transaction) in transactions.into_iter().enumerate() {
            let shard = transaction.coordinator(self.shard_count());
            shards.push(shard);
            let channel = channel.clone();
            let reply_to = ReplyTo::Here { index, channel };
            self.send(shard, transaction, reply_to);
        }
        drop(channel);
        let mut results: Vec<_> = shards.iter().map(|_| None).collect();
        // Ends early if every shard has replied or dropped its copy of the channel.
        for (index, result) in replies.iter().take(shards.len()) {
            if let Ok(receipt) = &result {
                self.saw(receipt.posted_at);
            }
            results[index] = Some(result.map_err(Error::Rejected));
        }
        shards
            .into_iter()
            .zip(results)
            .map(|(shard, result)| result.unwrap_or_else(|| Err(self.unavailable(shard))))
            .collect()
    }

    /// An account with its balance, which includes every transfer confirmed before this call.
    pub fn account(&self, id: AccountId) -> Result<Option<AccountBalance>, Error> {
        match self.ask(Question::Account(id))? {
            Answer::Account(account) => Ok(account),
            other => unreachable!("{other:?} is not about an account"),
        }
    }

    /// What an account had received and spent at a time in the past, in nanoseconds since the Unix
    /// epoch. `None` if it wasn't open yet. A time in the future gives the totals of now.
    ///
    /// This is one lookup, however long the account's history is. The answer for a time in the past
    /// never changes.
    pub fn totals_at(&self, id: AccountId, at: u64) -> Result<Option<Totals>, Error> {
        match self.ask(Question::TotalsAt(id, at))? {
            Answer::TotalsAt(totals) => Ok(totals),
            other => unreachable!("{other:?} is not about the past"),
        }
    }

    pub fn posted_transfer(&self, id: TransferId) -> Result<Option<PostedTransfer>, Error> {
        match self.ask(Question::Transfer(id))? {
            Answer::Transfer(transfer) => Ok(transfer),
            other => unreachable!("{other:?} is not about a transfer"),
        }
    }

    /// Totals for one shard as it is now. Summaries of different shards are not taken at the same
    /// instant, so they only add up while no transaction across shards is running.
    pub fn summary(&self, shard: ShardId) -> Result<ShardSummary, Error> {
        if shard.0 >= self.shard_count() {
            return Err(Reject::UnknownShard(shard).into());
        }
        match self.ask_all([shard], &Question::Summary)?.pop() {
            Some(Answer::Summary(summary)) => Ok(summary),
            other => unreachable!("{other:?} is not a summary"),
        }
    }

    /// Asks the one shard that knows the answer.
    pub(crate) fn ask(&self, question: Question) -> Result<Answer, Error> {
        self.ask_until(question, None)
    }

    /// Like [`Self::ask`], but fails if there is no answer by `deadline`.
    pub(crate) fn ask_before(
        &self,
        question: Question,
        deadline: Instant,
    ) -> Result<Answer, Error> {
        self.ask_until(question, Some(deadline))
    }

    fn ask_until(&self, question: Question, deadline: Option<Instant>) -> Result<Answer, Error> {
        let shard = question.shard(self.shard_count());
        let shard = shard.expect("only one shard has the answer");
        let mut answers = self.ask_each_until([(shard, question)], deadline)?;
        Ok(answers.pop().expect("one answer per shard"))
    }

    /// Asks each of these shards at the same time. The answers come in any order.
    pub(crate) fn ask_all(
        &self,
        shards: impl IntoIterator<Item = ShardId>,
        question: &Question,
    ) -> Result<Vec<Answer>, Error> {
        self.ask_each(shards.into_iter().map(|shard| (shard, question.clone())))
    }

    /// Asks each shard something else, at the same time. The answers come in any order.
    pub(crate) fn ask_each(
        &self,
        questions: impl IntoIterator<Item = (ShardId, Question)>,
    ) -> Result<Vec<Answer>, Error> {
        self.ask_each_until(questions, None)
    }

    fn ask_each_until(
        &self,
        questions: impl IntoIterator<Item = (ShardId, Question)>,
        deadline: Option<Instant>,
    ) -> Result<Vec<Answer>, Error> {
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
            answers.push(result.map_err(|e| match e {
                ReadFailure::Stopped(stopped) => self.unavailable(stopped),
                ReadFailure::Storage(e) => storage_error(&self.dir, shard, e),
                ReadFailure::Remote(detail) => Error::Remote { shard, detail },
            })?);
        }
        match waiting.first() {
            Some(shard) => Err(self.unavailable(*shard)),
            None => Ok(answers),
        }
    }

    /// The time of now for a snapshot of all shards. It is not before anything that was
    /// confirmed until now.
    pub(crate) fn snapshot(&self) -> Result<u64, Error> {
        self.latest_clock((0..self.shard_count()).map(ShardId), None)
    }

    /// Like [`Self::snapshot`], but fails if a shard doesn't answer by `deadline`.
    pub(crate) fn snapshot_before(&self, deadline: Instant) -> Result<u64, Error> {
        self.latest_clock((0..self.shard_count()).map(ShardId), Some(deadline))
    }

    /// Makes sure that whatever this node sends from now on happens after all that one shard has done.
    pub(crate) fn catch_up_with(&self, shard: ShardId) -> Result<(), Error> {
        self.saw(self.latest_clock([shard], None)?);
        Ok(())
    }

    fn latest_clock(
        &self,
        shards: impl IntoIterator<Item = ShardId>,
        deadline: Option<Instant>,
    ) -> Result<u64, Error> {
        let clocks = self.collect(shards, deadline, |shard, channel| {
            self.places().clock(shard, move |clock| {
                let _ = channel.send((shard, clock));
            });
        })?;
        Ok(clocks.into_values().max().unwrap_or(0))
    }

    /// Where the logs of these shards end once they have every record up to a time. See
    /// [`crate::shard::Input::End`]. Fails if a shard doesn't answer by `deadline`.
    pub(crate) fn ends(
        &self,
        shards: impl IntoIterator<Item = ShardId>,
        at: u64,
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
        match waiting.first() {
            Some(shard) => Err(self.unavailable(*shard)),
            None => Ok(answers),
        }
    }

    fn unavailable(&self, shard: ShardId) -> Error {
        Error::Unavailable {
            shard,
            cause: self.places().failure(shard),
        }
    }
}

/// What arrives until the channel is closed or `deadline` is over.
fn until<T>(replies: &Receiver<T>, deadline: Option<Instant>) -> impl Iterator<Item = T> {
    std::iter::from_fn(move || match deadline {
        None => replies.recv().ok(),
        Some(deadline) => {
            let left = deadline.saturating_duration_since(Instant::now());
            replies.recv_timeout(left).ok()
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
        (Some(file), Some((cluster, ..)))
            if file
                .shards
                .iter()
                .any(|h| h.copies.len().max(1) != usize::from(cluster.copies)) =>
        {
            format!("{place} was created with another number of copies, which can't be changed yet")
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
    opened.map_err(|e| storage_error(dir, shard, e))
}

/// Opens the files of a copy of a shard. `node` has the number of this node and those of all nodes with
/// a copy.
fn open_copy(
    dir: &Path,
    identity: &LogIdentity,
    shard: ShardId,
    (own, copies): (u16, &[u16]),
    memory: usize,
) -> Result<Replica<File, ReplyTo>, Error> {
    let file = open_log(dir, shard)?;
    let identity = LogIdentity { shard, ..*identity };
    let settings = Settings {
        identity,
        id: own.into(),
        copies: copies.iter().map(|node| u64::from(*node)).collect(),
        memory,
        patience: None,
    };
    let store = store_path(dir, shard);
    let open_store = move || {
        let directory = FsDirectory::open(store.clone())?;
        Ok(Box::new(directory) as Box<dyn Directory>)
    };
    let vote = VoteFile::open(vote_directory(dir)?, identity);
    let opened = vote.and_then(|vote| Replica::open(settings, file, vote, Box::new(open_store)));
    opened.map_err(|e| storage_error(dir, shard, e))
}

/// Where the votes of the copies are.
fn vote_directory(dir: &Path) -> io::Result<Box<dyn Directory>> {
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

pub(crate) fn lock(dir: &Path) -> Result<File, Error> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("LOCK"))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::Locked(dir.into())),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}
