//! Moves shards from one node to another.
//!
//! The new node does the work, and it takes these steps:
//!
//! 1. It copies the shard's log while the shard still runs on the old node, and makes a store from it.
//!    New entries arrive all the time, so it repeats that until little is missing.
//! 2. It asks for the shard. The old node stops the shard, and writes into its `NODE` file that the
//!    shard now belongs to the other node, and where the log ends. From then on it never runs the
//!    shard again.
//! 3. The new node copies the rest, and checks that it has the same log. It writes into its own `NODE`
//!    file that it has the shard, and starts it.
//! 4. The old node hears that the shard runs, and deletes its files.
//!
//! So there is never more than one node that may run the shard, whatever crashes when. After step 2
//! only the new one can go on, and it is told to whenever the two nodes connect. For all other shards,
//! this looks as if the shard had stopped for a moment.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::link::{Link, Responder};
use super::node_file::{Given, Holding, LogEnd, NodeFile, OwnFile};
use super::wire::{Frame, MoveRequest, MoveResponse, Request, Response};
use crate::actor::{ActorSystem, Places, STACK_SIZE};
use crate::ledger::{log_path, memory_per_shard, open_shard, store_path};
use crate::log::LogIdentity;
use crate::shard::recover_all;
use crate::storage::sync_dir;
use crate::types::ShardId;

/// How much of a log goes into one message.
const CHUNK: u64 = 4 << 20;
/// The old node stops the shard when less than this was new in the last round. Copying it takes a
/// moment, during which the shard isn't available.
const SMALL: u64 = 1 << 20;
/// If a shard writes faster than its log can be copied, it has to stop at some point.
const MAX_ROUNDS: u32 = 10;
/// This needs a way to change which nodes have the copies.
const NO_MOVES: &str = "shards with several copies can't move yet";
/// When to try again to take a shard that was given to this node.
const RETRY: Duration = Duration::from_secs(2);

/// The files of a node. Its shards change them, so there is one thread for all changes of what is here,
/// and another one that gives other nodes what they ask for. With only one, two nodes that take shards
/// from each other would wait forever.
pub(crate) struct Mover {
    takes: Mutex<Sender<Take>>,
    gives: Mutex<Sender<Give>>,
    files: Arc<Files>,
}

struct Take {
    shard: ShardId,
    /// The node that has given the shard to this one, and the epoch. `None` if the operator wants the
    /// shard here.
    from: Option<(Arc<Link>, u64)>,
    responder: Option<Responder>,
}

enum Give {
    Request {
        shard: ShardId,
        to: u16,
        request: MoveRequest,
        responder: Responder,
    },
    /// These shards run on other nodes, with these epochs.
    Running(Vec<(ShardId, u64)>),
}

struct Files {
    node: Arc<OwnFile>,
    /// Of any shard.
    identity: LogIdentity,
    /// For each shard, if it doesn't depend on how many there are.
    memory: Option<usize>,
    actors: Arc<ActorSystem>,
}

/// The threads of a [`Mover`]. Dropping this waits until they have stopped, which takes until the
/// connections are closed.
pub(crate) struct MoverThreads {
    pub mover: Arc<Mover>,
    threads: Vec<JoinHandle<()>>,
}

impl MoverThreads {
    pub fn start(
        node: Arc<OwnFile>,
        identity: LogIdentity,
        memory: Option<usize>,
        actors: Arc<ActorSystem>,
    ) -> io::Result<Self> {
        let files = Arc::new(Files {
            node,
            identity,
            memory,
            actors,
        });
        let ((takes, to_take), (gives, to_give)) = (channel(), channel());
        let mover = Arc::new(Mover {
            takes: Mutex::new(takes),
            gives: Mutex::new(gives),
            files: files.clone(),
        });
        let thread = |name: &str| {
            let thread = std::thread::Builder::new().name(name.into());
            thread.stack_size(STACK_SIZE)
        };
        let taking = thread("take-shards").spawn({
            let files = files.clone();
            move || files.take_all(&to_take)
        })?;
        let giving = thread("give-shards").spawn(move || files.give_all(to_give))?;
        Ok(Self {
            mover,
            threads: vec![taking, giving],
        })
    }
}

impl Drop for MoverThreads {
    fn drop(&mut self) {
        self.mover.close();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Mover {
    /// Handles a request that `from` has sent.
    pub fn request(&self, shard: ShardId, from: u16, request: MoveRequest, responder: Responder) {
        match request {
            MoveRequest::Take => {
                let _ = lock(&self.takes).send(Take {
                    shard,
                    from: None,
                    responder: Some(responder),
                });
            }
            request => {
                let _ = lock(&self.gives).send(Give::Request {
                    shard,
                    to: from,
                    request,
                    responder,
                });
            }
        }
    }

    /// Another node says that it has given these shards to this one.
    pub fn given(&self, from: &Arc<Link>, shards: Vec<(ShardId, u64)>) {
        for (shard, epoch) in shards {
            let _ = lock(&self.takes).send(Take {
                shard,
                from: Some((from.clone(), epoch)),
                responder: None,
            });
        }
    }

    /// Another node says that these shards run there.
    pub fn running_on(&self, shards: Vec<(ShardId, u64)>) {
        let _ = lock(&self.gives).send(Give::Running(shards));
    }

    /// The shards that were given to another node, which may not know that yet, and their epochs.
    pub fn given_to(&self, node: u16) -> Vec<(ShardId, u64)> {
        let file = self.files.node.read();
        let given = file
            .shards
            .iter()
            .filter(|h| h.given.is_some_and(|g| g.to == node));
        given.map(|h| (h.shard, h.epoch)).collect()
    }

    /// Lets the threads end.
    fn close(&self) {
        self.files.actors.places().close();
        *lock(&self.takes) = channel().0;
        *lock(&self.gives) = channel().0;
    }
}

impl Files {
    fn take_all(&self, to_take: &Receiver<Take>) {
        // Shards that this node must take, because nobody else can run them any more.
        let mut owed: BTreeMap<ShardId, (Arc<Link>, u64)> = BTreeMap::new();
        loop {
            // They may have been here and left again before the other node heard of it.
            owed.retain(|shard, (_, epoch)| !self.node.read().is_past(*shard, *epoch));
            let take = match owed.is_empty() {
                true => to_take.recv().map_err(|_| RecvTimeoutError::Disconnected),
                false => to_take.recv_timeout(RETRY),
            };
            match take {
                Ok(take) => {
                    if let Some((from, epoch)) = take.from {
                        if self.node.read().is_past(take.shard, epoch) {
                            continue; // It has arrived in the meantime.
                        }
                        owed.insert(take.shard, (from, epoch));
                    }
                    let from = owed.get(&take.shard).map(|(from, _)| from.clone());
                    let from = from.or_else(|| self.actors.places().node_of(take.shard));
                    let result = self.take(take.shard, from.as_deref());
                    if result.is_ok() {
                        owed.remove(&take.shard);
                    }
                    log_failure(take.shard, &result);
                    if let Some(responder) = take.responder {
                        responder.respond(Response::Move(match result {
                            Ok(()) => MoveResponse::Taken,
                            Err(message) => MoveResponse::Failed(message),
                        }));
                    }
                }
                Err(RecvTimeoutError::Timeout) => owed.retain(|shard, (from, _)| {
                    if !from.is_up() {
                        return true; // It says so again when it is back.
                    }
                    let result = self.take(*shard, Some(from));
                    log_failure(*shard, &result);
                    result.is_err()
                }),
                Err(RecvTimeoutError::Disconnected) => return,
            }
        }
    }

    /// Gets a shard from another node, and starts it here. If this fails, it can be tried again.
    fn take(&self, shard: ShardId, from: Option<&Link>) -> Result<(), String> {
        if shard.0 >= self.identity.shard_count {
            return Err(format!("there is no shard {}", shard.0));
        }
        if let Some(holding) = self.node.read().get(shard) {
            if !holding.copies.is_empty() {
                return Err(NO_MOVES.into());
            }
            return match holding.given {
                None if self.actors.places().runs_here(shard) => Ok(()),
                None => Err("it is on this node, but has failed".into()),
                Some(given) => Err(format!("it is on its way to node {}", given.to)),
            };
        }
        let from = from.ok_or("no node that can be reached has it")?;
        eprintln!("shard {} is coming from node {}", shard.0, from.node);
        // An old actor may still be on its way out.
        self.actors.stop(shard);
        let mut problem = String::new();
        // What is wrong with the first copy may have been left over from an earlier attempt.
        for _ in 0..2 {
            match self.copy_and_start(shard, from) {
                Ok(()) => return Ok(()),
                Err(Problem::Other(message)) => return Err(message),
                Err(Problem::WrongCopy(message)) => problem = message,
            }
            // Also after the last attempt, because the next one would trust it.
            self.delete(shard).map_err(|e| e.to_string())?;
        }
        Err(problem)
    }

    fn copy_and_start(&self, shard: ShardId, from: &Link) -> Result<(), Problem> {
        let mut log = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(log_path(self.node.dir(), shard))?;
        for _ in 0..MAX_ROUNDS {
            let new = copy_log(shard, from, &mut log, None)?;
            // This moves most of it to the store, so that opening the shard is quick later.
            self.open(shard)?;
            if new < SMALL {
                break;
            }
        }
        let (epoch, end) = match ask(from, shard, MoveRequest::Give)? {
            MoveResponse::Given(epoch, end) => (epoch, end),
            other => return Err(unexpected(other)),
        };
        if self.node.read().is_past(shard, epoch) {
            let message = format!("node {} only has an old copy of it", from.node);
            return Err(Problem::Other(message));
        }
        if self.actors.places().is_past(shard, epoch) {
            return Err(self.refuse_old_copy(shard, epoch, from));
        }
        copy_log(shard, from, &mut log, Some(end.len))?;
        let mut opened = self.open(shard)?;
        if LogEnd::from(opened.position()) != end {
            let message = "the copied log is not the same as the original";
            return Err(Problem::WrongCopy(message.into()));
        }
        let set = opened.set_epoch(epoch);
        set.map_err(|e| Problem::Other(e.to_string()))?;
        sync_dir(self.node.dir()).map_err(not_synced)?;
        self.change(|node| {
            node.shards.push(Holding {
                shard,
                epoch,
                given: None,
                copies: Vec::new(),
            });
        })?;
        let mut opened = [opened];
        recover_all(&mut opened).map_err(|(_, e)| Problem::Other(e.to_string()))?;
        let [opened] = opened;
        if !self.actors.add(opened, epoch)? {
            return Err(self.refuse_old_copy(shard, epoch, from));
        }
        eprintln!("shard {} is here now", shard.0);
        Ok(())
    }

    /// `from` has given an old copy to this node, for example from a backup, while a third node has the
    /// shard with the same epoch. This remembers that, so that nobody tries to take the copy again.
    fn refuse_old_copy(&self, shard: ShardId, epoch: u64, from: &Link) -> Problem {
        match self.change(|node| node.remove(shard, epoch)) {
            Ok(()) => Problem::Other(format!("node {} only has an old copy of it", from.node)),
            Err(e) => e.into(),
        }
    }

    fn open(&self, shard: ShardId) -> Result<crate::ledger::FileShard, Problem> {
        let count = self.node.read().shards.len() + 1;
        let memory = self.memory.unwrap_or_else(|| memory_per_shard(count));
        let opened = open_shard(self.node.dir(), &self.identity, shard, memory);
        opened.map_err(|e| match e {
            crate::Error::Corrupt { .. } => Problem::WrongCopy(e.to_string()),
            e => Problem::Other(e.to_string()),
        })
    }

    fn change(&self, change: impl FnOnce(&mut NodeFile)) -> io::Result<()> {
        self.node.change(|node| {
            change(node);
            Ok(())
        })
    }

    fn delete(&self, shard: ShardId) -> io::Result<()> {
        let ignore_missing = |result: io::Result<()>| match result {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        };
        let store = ignore_missing(fs::remove_dir_all(store_path(self.node.dir(), shard)));
        // Even if that failed: nothing works without the log.
        ignore_missing(fs::remove_file(log_path(self.node.dir(), shard)))?;
        store?;
        sync_dir(self.node.dir())
    }

    fn give_all(&self, to_give: Receiver<Give>) {
        for give in to_give {
            match give {
                Give::Request {
                    shard,
                    to,
                    request,
                    responder,
                } => {
                    let response = match request {
                        MoveRequest::Log(offset) => self.read_log(shard, offset),
                        MoveRequest::Give => self.give(shard, to),
                        MoveRequest::Take => unreachable!("it goes to the other thread"),
                    };
                    let response = response.unwrap_or_else(MoveResponse::Failed);
                    let given = match &response {
                        MoveResponse::Given(epoch, _) => Some(*epoch),
                        _ => None,
                    };
                    responder.respond(Response::Move(response));
                    // The connection of the request may have been replaced before the shard was given
                    // away. Then nobody gets the response, and the new connection has already said what
                    // was given away before. This also makes the other node try again if it fails.
                    if let (Some(epoch), Some(link)) = (given, self.actors.places().link(to)) {
                        link.send(Frame::Given(vec![(shard, epoch)]));
                    }
                }
                Give::Running(shards) => {
                    for (shard, epoch) in shards {
                        self.forget(shard, epoch);
                        self.drop_old_copy(shard, epoch);
                    }
                }
            }
        }
    }

    fn read_log(&self, shard: ShardId, offset: u64) -> Result<MoveResponse, String> {
        if self.node.read().get(shard).is_none() {
            return Err(format!("shard {} isn't on this node", shard.0));
        }
        let read = read_log(&log_path(self.node.dir(), shard), offset);
        let (bytes, len) = read.map_err(|e| format!("can't read the log: {e}"))?;
        Ok(MoveResponse::Log { bytes, len })
    }

    fn give(&self, shard: ShardId, to: u16) -> Result<MoveResponse, String> {
        let holding = self.node.read().get(shard).cloned();
        let holding = holding.ok_or_else(|| format!("shard {} isn't on this node", shard.0))?;
        if !holding.copies.is_empty() {
            return Err(NO_MOVES.into());
        }
        if let Some(given) = holding.given {
            if given.to != to {
                return Err(format!("it is on its way to node {}", given.to));
            }
            return Ok(MoveResponse::Given(holding.epoch, given.end));
        }
        let end = self.actors.stop(shard);
        let end = end.ok_or("the shard has failed, so its node has to be restarted first")?;
        let end = LogEnd::from(end);
        let epoch = holding.epoch + 1;
        let changed = self.change(|node| {
            for holding in node.shards.iter_mut().filter(|h| h.shard == shard) {
                holding.epoch = epoch;
                holding.given = Some(Given { to, end });
            }
        });
        // Whether the file has changed is not certain, so the shard can't start again here.
        changed.map_err(|e| format!("can't write the file NODE, so restart the node: {e}"))?;
        eprintln!("shard {} now belongs to node {to}", shard.0);
        Ok(MoveResponse::Given(epoch, end))
    }

    /// Deletes the files of a shard that has arrived where it was given to. By now it may even have
    /// moved on from there.
    ///
    /// The files go first. As soon as `NODE` doesn't have the shard any more, the other thread may bring
    /// it back, and must not lose its new files.
    fn forget(&self, shard: ShardId, epoch: u64) {
        let is_done = |h: &Holding| h.shard == shard && h.epoch <= epoch && h.given.is_some();
        if !self.node.read().shards.iter().any(is_done) {
            return;
        }
        let deleted = self.delete(shard);
        if let Err(e) = deleted.and_then(|()| self.change(|node| node.remove(shard, epoch))) {
            eprintln!("can't delete the old files of shard {}: {e}", shard.0);
        }
    }

    /// Lets go of a shard that another node has with a higher epoch, although it was never given away
    /// here. So the files are from a backup. They stay, in case that somebody wants to look at them.
    fn drop_old_copy(&self, shard: ShardId, epoch: u64) {
        let is_old = |h: &Holding| {
            h.shard == shard && h.epoch < epoch && h.given.is_none() && h.copies.is_empty()
        };
        if !self.node.read().shards.iter().any(is_old) {
            return;
        }
        if let Err(e) = self.change(|node| node.remove(shard, epoch)) {
            eprintln!("can't write the file NODE: {e}");
        }
    }
}

enum Problem {
    /// What was copied can't be used, and has to be deleted.
    WrongCopy(String),
    Other(String),
}

impl From<Problem> for String {
    fn from(problem: Problem) -> Self {
        match problem {
            Problem::WrongCopy(message) | Problem::Other(message) => message,
        }
    }
}

impl From<io::Error> for Problem {
    fn from(e: io::Error) -> Self {
        Self::Other(e.to_string())
    }
}

/// The operating system may have dropped the data, so another sync that succeeds would prove nothing.
fn not_synced(e: io::Error) -> Problem {
    Problem::WrongCopy(format!("can't write the copy to the disk: {e}"))
}

fn log_failure(shard: ShardId, result: &Result<(), String>) {
    if let Err(e) = result {
        eprintln!("can't take shard {}: {e}", shard.0);
    }
}

fn unexpected(response: MoveResponse) -> Problem {
    Problem::Other(match response {
        MoveResponse::Failed(message) => message,
        _ => "the other node gave a wrong answer".into(),
    })
}

/// Reads a part of a log from a byte on, and how long the whole file is.
fn read_log(path: &Path, offset: u64) -> io::Result<(Vec<u8>, u64)> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::new();
    file.take(CHUNK).read_to_end(&mut bytes)?;
    Ok((bytes, len))
}

/// Reads a part of a shard's log from a byte on, on whatever node the shard is. The end may not be
/// synced yet. On failure, says why.
///
/// The shard may be moving. So this can fail now and work a moment later. Another node has until
/// `deadline` to answer.
pub(crate) fn read_log_anywhere(
    places: &Places,
    dir: &Path,
    shard: ShardId,
    offset: u64,
    deadline: Instant,
) -> Result<Vec<u8>, String> {
    if places.has(shard) {
        let read = read_log(&log_path(dir, shard), offset);
        return Ok(read.map_err(|e| format!("can't read the log: {e}"))?.0);
    }
    let from = places.node_of(shard);
    let from = from.ok_or("no node that can be reached has it")?;
    match ask_until(&from, shard, MoveRequest::Log(offset), Some(deadline)) {
        Ok(MoveResponse::Log { bytes, .. }) => Ok(bytes),
        Ok(other) => Err(unexpected(other).into()),
        Err(problem) => Err(problem.into()),
    }
}

/// Asks another node, and waits for the answer.
fn ask(node: &Link, shard: ShardId, request: MoveRequest) -> Result<MoveResponse, Problem> {
    ask_until(node, shard, request, None)
}

/// Like [`ask`], but gives up at `deadline`. A later answer is ignored.
fn ask_until(
    node: &Link,
    shard: ShardId,
    request: MoveRequest,
    deadline: Option<Instant>,
) -> Result<MoveResponse, Problem> {
    let (channel, answer) = channel();
    let on_response = move |response| {
        let _ = channel.send(response);
    };
    node.ask(shard, Request::Move(request), Box::new(on_response));
    let answer = match deadline {
        None => answer.recv().map_err(RecvTimeoutError::from),
        Some(at) => answer.recv_timeout(at.saturating_duration_since(Instant::now())),
    };
    match answer {
        Ok(Response::Move(response)) => Ok(response),
        Err(RecvTimeoutError::Timeout) => {
            Err(Problem::Other(format!("node {} doesn't answer", node.node)))
        }
        _ => Err(Problem::Other(format!("lost node {}", node.node))),
    }
}

/// Copies what is missing at the end of a log, up to `end`. Without that, it stops where the log ended
/// when this began, because new entries may arrive faster than they can be copied. Returns how much
/// it was.
fn copy_log(
    shard: ShardId,
    from: &Link,
    log: &mut File,
    mut end: Option<u64>,
) -> Result<u64, Problem> {
    let start = log.seek(SeekFrom::End(0))?;
    let mut offset = start;
    while end.is_none_or(|end| offset < end) {
        let (mut bytes, len) = match ask(from, shard, MoveRequest::Log(offset))? {
            MoveResponse::Log { bytes, len } => (bytes, len),
            other => return Err(unexpected(other)),
        };
        let end = *end.get_or_insert(len);
        if bytes.is_empty() {
            break;
        }
        bytes.truncate(usize::try_from(end.saturating_sub(offset)).unwrap_or(usize::MAX));
        log.write_all(&bytes)?;
        offset += bytes.len() as u64;
    }
    log.sync_data().map_err(not_synced)?;
    Ok(offset - start)
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::path::PathBuf;
    use std::time::Instant;

    use super::*;
    use crate::types::*;
    use crate::{Cluster, Ledger};

    const SHARD: ShardId = ShardId(0);

    /// Two nodes in this process, where the first one starts with the only shard.
    struct Pair {
        dir: tempfile::TempDir,
        cluster: Cluster,
        listeners: [TcpListener; 2],
    }

    impl Pair {
        fn new() -> Self {
            let listeners = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
            let addresses = [0, 1].map(|i| listeners[i].local_addr().unwrap().to_string());
            let file = Cluster::generate(&addresses, 2).unwrap();
            let file = file.replace(" 0-0\n", " 0-1\n").replace(" 1-1\n", "\n");
            let pair = Self {
                dir: tempfile::tempdir().unwrap(),
                cluster: Cluster::parse(&file).unwrap(),
                listeners,
            };
            for node in [1, 2] {
                let dir = pair.dir(node);
                Ledger::create_node(dir, &pair.cluster, node, pair.listener(node)).unwrap();
            }
            pair
        }

        fn dir(&self, node: u16) -> PathBuf {
            self.dir.path().join(node.to_string())
        }

        fn listener(&self, node: u16) -> TcpListener {
            self.listeners[usize::from(node) - 1].try_clone().unwrap()
        }

        fn open(&self, node: u16) -> Ledger {
            Ledger::open_node(self.dir(node), &self.cluster, node, self.listener(node)).unwrap()
        }

        fn change(&self, node: u16, change: impl FnOnce(&mut NodeFile)) {
            let mut file = NodeFile::read(&self.dir(node)).unwrap().unwrap();
            change(&mut file);
            file.write(&self.dir(node)).unwrap();
        }

        fn holdings(&self, node: u16) -> Vec<(ShardId, u64)> {
            let file = NodeFile::read(&self.dir(node)).unwrap().unwrap();
            file.shards.iter().map(|h| (h.shard, h.epoch)).collect()
        }
    }

    fn wait_until(what: &str, is_true: impl Fn() -> bool) {
        let start = Instant::now();
        while !is_true() {
            assert!(start.elapsed() < Duration::from_secs(20), "{what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn account(n: u128) -> Account {
        Account {
            id: AccountId(n << 16),
            ledger: LedgerCode(1),
            limit: BalanceLimit::None,
        }
    }

    fn open(dir: &Path) -> Result<crate::ledger::FileShard, Error> {
        let manifest = fs::read(dir.join("MANIFEST")).unwrap();
        let identity = LogIdentity::decode(&manifest.try_into().unwrap()).unwrap();
        open_shard(dir, &identity, SHARD, 1 << 20)
    }

    fn end_of_log(dir: &Path) -> LogEnd {
        open(dir).unwrap().position().into()
    }

    /// Both nodes crashed after the old one had given the shard away. The rest of an older attempt is
    /// in the way, too.
    #[test]
    fn a_shard_that_was_given_away_arrives_after_a_crash() {
        for leftover in ["nothing", "bad header", "bad frame", "other log"] {
            let pair = Pair::new();
            let [log, copy] = [1, 2].map(|node| log_path(&pair.dir(node), SHARD));
            let empty = fs::read(&log).unwrap();
            for n in 7..10 {
                pair.open(1).open_account(account(n)).unwrap();
            }
            let other = fs::read(&log).unwrap();
            fs::write(&log, empty).unwrap();
            fs::remove_dir_all(store_path(&pair.dir(1), SHARD)).unwrap();
            pair.open(1).open_account(account(1)).unwrap();
            let mut damaged = fs::read(&log).unwrap();
            damaged.extend([0; 100]);
            match leftover {
                "nothing" => {}
                "other log" => fs::write(copy, other).unwrap(),
                kind => {
                    damaged[if kind == "bad header" { 0 } else { 50 }] ^= 1;
                    fs::write(copy, damaged).unwrap();
                }
            }
            let end = end_of_log(&pair.dir(1));
            pair.change(1, |file| {
                file.shards[0].epoch = 2;
                file.shards[0].given = Some(Given { to: 2, end });
            });

            let old = pair.open(1);
            let refused = old.open_account(account(2));
            let reject = Reject::ShardUnavailable(SHARD);
            assert!(matches!(refused, Err(Error::Rejected(r)) if r == reject));
            let new = pair.open(2);
            wait_until("the shard arrives", || new.has_shard(SHARD));
            assert!(new.account(account(1).id).unwrap().is_some());
            new.open_account(account(2)).unwrap();
            wait_until("the old node knows", || {
                old.open_account(account(3)).is_ok()
            });
            wait_until("the shard is forgotten", || {
                pair.holdings(1) == [(ShardId(1), 1)]
            });
            // The files must be gone first, or else they could get in the way when it comes back.
            assert!(!log_path(&pair.dir(1), SHARD).exists());
            assert!(!store_path(&pair.dir(1), SHARD).exists());
            assert_eq!(pair.holdings(2), [(SHARD, 2)]);

            drop(new);
            let mut moved = open(&pair.dir(2)).unwrap();
            assert!(moved.set_epoch(1).is_err(), "its log says that it moved");
            moved.set_epoch(2).unwrap();
        }
    }

    /// Somebody restored a backup of a node from before a shard has moved.
    #[test]
    fn an_old_copy_of_a_shard_is_not_used() {
        let pair = Pair::new();
        let backup = fs::read(log_path(&pair.dir(1), SHARD)).unwrap();
        {
            let (old, new) = (pair.open(1), pair.open(2));
            wait_until("they are connected", || new.account(account(1).id).is_ok());
            pair.cluster.move_shard(SHARD, 2).unwrap();
            wait_until("the old node knows", || {
                old.open_account(account(1)).is_ok()
            });
        }
        fs::write(log_path(&pair.dir(1), SHARD), backup).unwrap();
        pair.change(1, |file| {
            file.shards.push(Holding {
                shard: SHARD,
                epoch: 1,
                given: None,
                copies: Vec::new(),
            });
        });
        let old = pair.open(1);
        assert!(old.account(account(1).id).unwrap().is_none());
        let new = pair.open(2);
        wait_until("the old copy stops", || !old.has_shard(SHARD));
        assert!(old.account(account(1).id).unwrap().is_some());
        assert!(new.account(account(1).id).unwrap().is_some());
        wait_until("it is forgotten", || pair.holdings(1).len() == 1);
        // It can still come back.
        pair.cluster.move_shard(SHARD, 1).unwrap();
        assert!(old.has_shard(SHARD));
        assert!(old.account(account(1).id).unwrap().is_some());
        assert_eq!(pair.holdings(1), [(ShardId(1), 1), (SHARD, 3)]);
    }

    /// Node 1 gave the shard to node 2, and was cut off before it heard that the shard arrived. Then
    /// the shard moved on.
    #[test]
    fn a_node_that_was_away_can_not_bring_back_an_old_copy() {
        let pair = Pair::new();
        let end = end_of_log(&pair.dir(1));
        pair.change(1, |file| {
            file.shards[0].epoch = 2;
            file.shards[0].given = Some(Given { to: 2, end });
        });
        // It went to a node that isn't connected now.
        pair.change(2, |file| file.remove(SHARD, 3));
        {
            let (_old, new) = (pair.open(1), pair.open(2));
            let other = AccountId((1 << 16) + 1);
            wait_until("they are connected", || new.account(other).is_ok());
            std::thread::sleep(Duration::from_millis(500)); // It would arrive in that time.
            assert!(!new.has_shard(SHARD));
        }
        // Now it is, at least with what matters here.
        fs::copy(log_path(&pair.dir(1), SHARD), log_path(&pair.dir(2), SHARD)).unwrap();
        pair.change(2, |file| {
            file.shards.push(Holding {
                shard: SHARD,
                epoch: 4,
                given: None,
                copies: Vec::new(),
            });
        });
        let (_old, _new) = (pair.open(1), pair.open(2));
        wait_until("the old copy is deleted", || pair.holdings(1).len() == 1);
        assert_eq!(pair.holdings(2), [(SHARD, 4)]);
    }

    /// The connection broke while the old node was about to give the shard away, and there is a new one
    /// already.
    #[test]
    fn a_shard_arrives_even_if_nobody_gets_the_response() {
        let pair = Pair::new();
        let (old, new) = (pair.open(1), pair.open(2));
        wait_until("they are connected", || new.account(account(1).id).is_ok());
        let nobody = tokio::sync::mpsc::unbounded_channel().0;
        let mover = &old.movers.as_ref().unwrap().mover;
        mover.request(SHARD, 2, MoveRequest::Give, Responder::new(0, nobody));
        wait_until("the shard arrives", || new.has_shard(SHARD));
        new.open_account(account(1)).unwrap();
    }

    /// Lets `ledger` hear from `node` that the shard runs there.
    fn hear_of_newer(ledger: &Ledger, node: u16, epoch: u64) {
        let places = ledger.actors.places();
        let link = places.link(node).unwrap();
        let connection = tokio::sync::mpsc::unbounded_channel().0;
        let keep = tokio::sync::oneshot::channel().0;
        places.connected(link, connection.clone(), keep);
        places.running_on(link, &connection, &[(SHARD, epoch)]);
        places.disconnected(link, &connection);
    }

    #[test]
    fn an_old_copy_is_not_taken_if_the_shard_has_run_elsewhere() {
        let pair = Pair::new();
        let new = pair.open(2);
        hear_of_newer(&new, 1, 2);
        let _old = pair.open(1);
        let other = AccountId((1 << 16) + 1);
        wait_until("they are connected", || new.account(other).is_ok());
        let error = pair.cluster.move_shard(SHARD, 2).unwrap_err().to_string();
        assert!(error.contains("only has an old copy"), "{error}");
        assert!(!new.has_shard(SHARD));
        assert_eq!(pair.holdings(2), []);
    }

    #[test]
    fn an_old_copy_can_not_be_given_away() {
        let pair = Pair::new();
        let old = pair.open(1);
        hear_of_newer(&old, 2, 2);
        assert!(!old.has_shard(SHARD));
        assert!(old.actors.stop(SHARD).is_none());
    }

    #[test]
    fn a_shard_that_is_always_busy_can_be_copied() {
        let link = Arc::new(Link::new(2));
        let (outgoing, mut frames) = tokio::sync::mpsc::unbounded_channel();
        link.set(Some((outgoing.clone(), tokio::sync::oneshot::channel().0)));
        // Ten more bytes arrive before each request.
        std::thread::spawn({
            let link = link.clone();
            move || {
                for len in (10..).step_by(10) {
                    let Some(Frame::Request { id, request, .. }) = frames.blocking_recv() else {
                        return;
                    };
                    let Request::Move(MoveRequest::Log(offset)) = request else {
                        panic!("nobody asked for anything else");
                    };
                    let bytes = vec![7; (len - offset).min(4) as usize];
                    let response = Response::Move(MoveResponse::Log { bytes, len });
                    link.on_response(&outgoing, id, response);
                }
            }
        });
        let copy = |end| {
            let mut log = tempfile::tempfile().unwrap();
            copy_log(SHARD, &link, &mut log, end).ok().unwrap()
        };
        assert_eq!(copy(None), 10);
        assert_eq!(copy(Some(5)), 5);
    }

    #[test]
    fn a_shard_that_is_on_its_way_can_not_go_elsewhere() {
        let pair = Pair::new();
        let end = end_of_log(&pair.dir(1));
        pair.change(1, |file| {
            file.shards[0].epoch = 2;
            file.shards[0].given = Some(Given { to: 3, end });
        });
        let _old = pair.open(1);
        let new = pair.open(2);
        for node in [1, 2] {
            let error = pair.cluster.move_shard(SHARD, node).unwrap_err();
            let message = error.to_string();
            let expected = ["on its way to node 3", "no node that can be reached has it"];
            assert!(
                message.contains(expected[usize::from(node) - 1]),
                "{message}"
            );
        }
        assert!(!new.has_shard(SHARD));
    }
}
