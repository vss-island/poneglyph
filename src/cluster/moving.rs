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
//!
//! A shard with several copies never stops for this, because its log arrives through Raft (see
//! `src/replica/`):
//!
//! 1. The new node asks the leader to let it join, and then makes empty files.
//! 2. It gets the whole log. Its copy doesn't count yet, so nobody waits for it.
//! 3. Once little is missing, it asks the leader to count its copy.
//! 4. If the operator wants another copy to go, they tell the leader. The node of that copy hears that
//!    it isn't needed any more, and deletes its files. Only the vote stays.
//!
//! The same thread also repairs the copies of this node whose files are damaged, and goes on with a move that was
//! interrupted.
//!
//! Before a node asks to join, it must have deleted an earlier copy. The leader hears everything from a
//! node in order, so it can't mistake what that one has confirmed for something that the new copy has.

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
use super::wire::{Changed, Frame, MoveRequest, MoveResponse, Request, Response};
use crate::actor::{ActorSystem, Places, STACK_SIZE};
use crate::ledger::{
    log_path, memory_per_shard, open_copy, open_shard, storage_error, store_path, vote_directory,
};
use crate::log::{Log, LogIdentity};
use crate::numbers::Epoch;
use crate::record::Copies;
use crate::replica::{Change, Members, Progress, Remedy, Vote, VoteFile, forget_log};
use crate::shard::recover_all;
use crate::storage::{StorageError, sync_dir};
use crate::types::{Error, ShardId};

mod give;
mod take;

/// How much of a log goes into one message.
const CHUNK: u64 = 4 << 20;
/// The old node stops the shard when less than this was new in the last round. Copying it takes a
/// moment, during which the shard isn't available.
const SMALL: u64 = 1 << 20;
/// If a shard writes faster than its log can be copied, it has to stop at some point.
const MAX_ROUNDS: u32 = 10;
/// How long to wait before asking the leader of a shard again.
const PAUSE: Duration = Duration::from_millis(100);
/// How long a new copy waits for anything to happen before it gives up. It is still there then, and goes
/// on when somebody asks for it again.
const PATIENCE: Duration = Duration::from_secs(30);
/// When to try again to take a shard that was given to this node.
const RETRY: Duration = Duration::from_secs(2);
/// If a copy fails again and again, for example because its disk is broken, it is repaired at most this often.
const MAX_REPAIR_PAUSE: Duration = Duration::from_secs(300);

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
    from: Option<(Arc<Link>, Epoch)>,
    /// Whether it is about one of several copies.
    is_copy: bool,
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
    Running(Vec<(ShardId, Epoch)>),
    /// Other nodes may have the copies of these shards now.
    Members(Vec<ShardId>),
}

struct Files {
    node: Arc<OwnFile>,
    /// Of any shard.
    identity: LogIdentity,
    /// For each shard, if it doesn't depend on how many there are.
    memory: Option<usize>,
    actors: Arc<ActorSystem>,
    /// Held while the files of a copy are made or deleted, because either thread can do that. Nobody waits
    /// for another node meanwhile.
    copies: Mutex<()>,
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
            copies: Mutex::new(()),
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
            MoveRequest::Take | MoveRequest::Copy => {
                let _ = lock(&self.takes).send(Take {
                    shard,
                    from: None,
                    is_copy: matches!(request, MoveRequest::Copy),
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
    pub fn given(&self, from: &Arc<Link>, shards: Vec<(ShardId, Epoch)>) {
        for (shard, epoch) in shards {
            let _ = lock(&self.takes).send(Take {
                shard,
                from: Some((from.clone(), epoch)),
                is_copy: false,
                responder: None,
            });
        }
    }

    /// Another node says that these shards run there.
    pub fn running_on(&self, shards: Vec<(ShardId, Epoch)>) {
        let _ = lock(&self.gives).send(Give::Running(shards));
    }

    /// [`Places`] has heard who has the copies of these shards.
    pub fn members_changed(&self, shards: Vec<ShardId>) {
        let _ = lock(&self.gives).send(Give::Members(shards));
    }

    /// The shards that were given to another node, which may not know that yet, and their epochs.
    pub fn given_to(&self, node: u16) -> Vec<(ShardId, Epoch)> {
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
        let released = self.actors.places().release_log(shard);
        released.map_err(|e| io::Error::other(e.to_string()))?;
        let store = ignore_missing(fs::remove_dir_all(store_path(self.node.dir(), shard)));
        // Even if that failed: nothing works without the log.
        ignore_missing(fs::remove_file(log_path(self.node.dir(), shard)))?;
        store?;
        let identity = LogIdentity {
            shard,
            ..self.identity
        };
        forget_log(&*vote_directory(self.node.dir())?, &identity)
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

fn unexpected(response: MoveResponse) -> Problem {
    Problem::Other(match response {
        MoveResponse::Failed(message) => message,
        _ => "the other node gave a wrong answer".into(),
    })
}

/// Reads a part of a log from a byte on, and how long the whole log is. It ends at `end`, or else with the file.
fn read_log(path: &Path, offset: u64, end: Option<u64>) -> io::Result<(Vec<u8>, u64)> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    let len = end.map_or(len, |end| end.min(len));
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::new();
    let left = len.saturating_sub(offset);
    file.take(CHUNK.min(left)).read_to_end(&mut bytes)?;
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
        let read = read_log(&log_path(dir, shard), offset, places.log_end(shard));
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

#[cfg(test)]
mod tests;
