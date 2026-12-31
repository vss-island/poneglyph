//! The connections to the other nodes.
//!
//! There is one connection between each two nodes, and the node with the lower number opens it. When
//! it breaks, everything on its way is lost: messages between shards, which the shards send again,
//! and the answers that clients wait for. The shards hear that those of the other node are away, and
//! that they are back when there is a new connection.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::TcpListener as StdListener;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::FutureExt;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, split};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use super::config::{CERTIFICATE_NAME, Cluster};
use super::moving::Mover;
use super::node_file::{OwnFile, Start};
use super::wire::{
    self, Frame, Hello, MoveRequest, OPERATOR, PING, ReadError, Refusal, Request, Response,
    SILENCE, Verdict,
};
use crate::actor::{Places, STACK_SIZE, now};
use crate::numbers::Epoch;
use crate::replica::{Change, Members};
use crate::types::{Error, ShardId};

/// Shards take over each other's timestamps. So a machine whose clock is far ahead would move all
/// others there for good, and the times of transactions would be wrong.
pub(crate) const MAX_CLOCK_DIFFERENCE: Duration = Duration::from_secs(10);

/// How many connections may be open that have not shown the certificate yet. Without a limit,
/// anybody could use up the files that this process may open, and the shards need some too.
const MAX_STRANGERS: usize = 64;

/// How long to wait before trying to connect again.
const RETRY: Duration = Duration::from_millis(250);

/// The writer puts this many bytes together before it sends them.
const BATCH: usize = 256 << 10;

type OnResponse = Box<dyn FnOnce(Response) + Send>;

/// The way to another node.
pub(crate) struct Link {
    pub node: u16,
    connection: Mutex<Option<Connection>>,
}

struct Connection {
    outgoing: mpsc::UnboundedSender<Frame>,
    /// Requests that have no answer yet. If the connection breaks they are dropped, and whoever
    /// waits for them notices that.
    waiting: HashMap<u64, OnResponse>,
    next_request: u64,
    /// The connection ends when this is dropped.
    _keep: oneshot::Sender<()>,
}

impl Link {
    pub fn new(node: u16) -> Self {
        Self {
            node,
            connection: Mutex::new(None),
        }
    }

    fn connection(&self) -> MutexGuard<'_, Option<Connection>> {
        let connection = self.connection.lock();
        connection.unwrap_or_else(PoisonError::into_inner)
    }

    pub fn is_up(&self) -> bool {
        self.connection().is_some()
    }

    /// Loses the frame if there is no connection.
    pub fn send(&self, frame: Frame) {
        if let Some(connection) = &*self.connection() {
            let _ = connection.outgoing.send(frame);
        }
    }

    /// Drops `on_response` if there is no connection, or when it breaks.
    pub fn ask(&self, shard: ShardId, request: Request, on_response: OnResponse) {
        if let Some(connection) = &mut *self.connection() {
            let id = connection.next_request;
            connection.next_request += 1;
            connection.waiting.insert(id, on_response);
            let _ = connection
                .outgoing
                .send(Frame::Request { id, shard, request });
        }
    }

    /// Each connection has its own ids, so a late response of an old one must not count.
    pub fn on_response(&self, from: &mpsc::UnboundedSender<Frame>, id: u64, response: Response) {
        let waiting = match &mut *self.connection() {
            Some(c) if c.outgoing.same_channel(from) => c.waiting.remove(&id),
            _ => None,
        };
        // The lock is free again, because this runs somebody else's code.
        if let Some(on_response) = waiting {
            on_response(response);
        }
    }

    /// Replaces the connection. Only [`Places`] calls this, which also tells the shards.
    pub fn set(&self, new: Option<(mpsc::UnboundedSender<Frame>, oneshot::Sender<()>)>) {
        let old = std::mem::replace(
            &mut *self.connection(),
            new.map(|(outgoing, keep)| Connection {
                outgoing,
                waiting: HashMap::new(),
                next_request: 0,
                _keep: keep,
            }),
        );
        drop(old); // Runs code of those who wait, so the lock must be free.
    }

    pub fn uses(&self, outgoing: &mpsc::UnboundedSender<Frame>) -> bool {
        let connection = self.connection();
        connection
            .as_ref()
            .is_some_and(|c| c.outgoing.same_channel(outgoing))
    }
}

/// Answers a request of another node. If it is dropped without an answer, the shard has stopped.
pub(crate) struct Responder {
    id: u64,
    /// `None` after the answer.
    outgoing: Option<mpsc::UnboundedSender<Frame>>,
}

impl Responder {
    pub fn new(id: u64, outgoing: mpsc::UnboundedSender<Frame>) -> Self {
        let outgoing = Some(outgoing);
        Self { id, outgoing }
    }

    pub fn respond(mut self, response: Response) {
        self.send(response);
    }

    fn send(&mut self, response: Response) {
        if let Some(outgoing) = self.outgoing.take() {
            // If the connection is gone, the other node has noticed that too.
            let _ = outgoing.send(Frame::Response {
                id: self.id,
                response,
            });
        }
    }
}

impl Drop for Responder {
    fn drop(&mut self) {
        self.send(Response::Lost);
    }
}

/// Everything that a connection needs to know about its own node.
struct Local {
    node: u16,
    cluster: Cluster,
    places: Arc<Places>,
    file: Arc<OwnFile>,
    mover: Arc<Mover>,
}

impl Local {
    fn hello(&self) -> Hello {
        let file = self.file.read();
        Hello {
            database: self.cluster.database,
            shard_count: self.cluster.shard_count,
            node: self.node,
            start: file.start,
            shards: file.running(),
            copies: self.places.all_members(),
            now: now(),
        }
    }

    /// Whether to work with a node that has said `hello`. The other node gets to see the reason, so
    /// it must make sense there too.
    fn check(&self, hello: &Hello) -> Verdict {
        let node = hello.node;
        let refuse = |reason| Err(Refusal::Other(reason));
        if (hello.database, hello.shard_count) != (self.cluster.database, self.cluster.shard_count)
        {
            return refuse("the nodes belong to different clusters".into());
        }
        if node == OPERATOR {
            return Ok(());
        }
        if self.places.link(node).is_none() {
            return refuse(format!(
                "node {node} is not in the cluster file of node {}",
                self.node
            ));
        }
        let difference = hello.now.abs_diff(now());
        if difference > MAX_CLOCK_DIFFERENCE {
            return refuse(clocks_differ(difference));
        }
        let is_known = self.file.read().check(node, &hello.start);
        is_known.map_err(Refusal::NotTheNode)?;
        // Each side must know the same nodes with copies, or one of them something newer. If a node
        // counts but has never heard of that, it was created with another cluster file. And if one of
        // them has the shard alone, nobody else can have a copy.
        let (own, own_members) = (self.file.read().running(), self.places.all_members());
        let find = |list: &[(ShardId, Members)], shard| {
            let found = list.iter().find(|(s, _)| *s == shard);
            found.map(|(_, members)| members.clone())
        };
        let is_wrong = |shard: &ShardId| {
            let is_single = |shards: &[(ShardId, Epoch)]| shards.iter().any(|(s, _)| s == shard);
            let is_unknown = |to: u16, members: Members, single: &[(ShardId, Epoch)]| {
                members.copies.voters.contains(&to) || is_single(single)
            };
            match (find(&own_members, *shard), find(&hello.copies, *shard)) {
                (Some(own), Some(other)) => own.since == other.since && own != other,
                (Some(own), None) => is_unknown(node, own, &hello.shards),
                (None, Some(other)) => is_unknown(self.node, other, &own),
                (None, None) => false,
            }
        };
        if let Some(shard) = self.cluster.shard_count.shards().find(is_wrong) {
            let shard = shard.0;
            return refuse(format!(
                "the nodes disagree about where the copies of shard {shard} are"
            ));
        }
        if let Some(shard) = self.places.conflict(node, &hello.shards) {
            return refuse(format!(
                "node {node} has shard {}, but so has another node",
                shard.0
            ));
        }
        Ok(())
    }

    /// Makes sure that no older copy of a node will be trusted, even after a restart.
    fn remember(&self, hello: &Hello) -> io::Result<()> {
        self.file.change(|file| {
            file.check(hello.node, &hello.start)
                .map_err(io::Error::other)?;
            file.known.insert(hello.node, hello.start);
            Ok(())
        })
    }

    fn is_newest(&self, node: u16, start: &Start) -> bool {
        self.file.read().known.get(&node) == Some(start)
    }
}

fn clocks_differ(difference: Duration) -> String {
    let seconds = difference.as_secs();
    format!("the clocks of the nodes differ by {seconds} seconds")
}

/// Connects to the other nodes, and lets them connect to `listener`, until the result is dropped.
pub(crate) fn start(
    cluster: Cluster,
    listener: StdListener,
    places: Arc<Places>,
    file: Arc<OwnFile>,
    mover: Arc<Mover>,
) -> Result<Network, Error> {
    let node = file.read().node;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("network")
        .thread_stack_size(STACK_SIZE) // Queries are nested.
        .enable_all()
        .build()?;
    listener.set_nonblocking(true)?;
    let listener = {
        let _runtime = runtime.enter();
        TcpListener::from_std(listener)?
    };
    let local = Arc::new(Local {
        node,
        cluster,
        places,
        file,
        mover,
    });
    runtime.spawn(accept(local.clone(), listener));
    let places = local.places.clone();
    runtime.spawn(async move { places.repeat_signs_of_life().await });
    for other in &local.cluster.nodes {
        if other.number > node {
            runtime.spawn(dial(local.clone(), other.number, other.address.clone()));
        }
    }
    Ok(Network(Some(runtime)))
}

/// The tasks that run the connections.
pub(crate) struct Network(Option<Runtime>);

impl Drop for Network {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            // This waits for its threads, which isn't allowed on the threads of another runtime. Without
            // the wait, glibc may crash: it still reads from the stack of a thread that ends at the same
            // moment as nobody wants to wait for it any more, and frees a stack of this size at once.
            // Only the lookup of an address can take longer.
            let stop = move || runtime.shutdown_timeout(SILENCE);
            let _ = std::thread::spawn(stop).join();
        }
    }
}

async fn accept(local: Arc<Local>, listener: TcpListener) {
    let acceptor = TlsAcceptor::from(local.cluster.server.clone());
    let strangers = Arc::new(Semaphore::new(MAX_STRANGERS));
    loop {
        let permit = strangers.clone().acquire_owned().await;
        let permit = permit.expect("nobody closes it");
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => {
                eprintln!("can't accept a connection of another node: {e}");
                sleep(RETRY).await;
                continue;
            }
        };
        let (local, acceptor) = (local.clone(), acceptor.clone());
        tokio::spawn(async move {
            let greeted = timeout(SILENCE, async {
                stream.set_nodelay(true)?;
                let mut stream = acceptor.accept(stream).await?;
                let hello = greet(&local, &mut stream).await?;
                if hello.node >= local.node {
                    return Err(refuse("the other node must be the one that listens"));
                }
                io::Result::Ok((stream, hello))
            });
            // Whoever is there may not be a node at all, so failures are not worth a message. The
            // node that connects has one.
            let greeted = greeted.await;
            drop(permit);
            match greeted {
                Ok(Ok((stream, hello))) if hello.node == OPERATOR => {
                    serve_operator(&local, stream).await;
                }
                Ok(Ok((stream, hello))) => run(&local, &hello, stream).await,
                _ => {}
            }
        });
    }
}

async fn dial(local: Arc<Local>, node: u16, address: String) {
    let connector = TlsConnector::from(local.cluster.client.clone());
    let mut last_problem = String::new();
    loop {
        let greeted = timeout(SILENCE, async {
            let stream = TcpStream::connect(&address).await?;
            stream.set_nodelay(true)?;
            let name = ServerName::try_from(CERTIFICATE_NAME).expect("it is a valid name");
            let mut stream = connector.connect(name, stream).await?;
            let hello = greet(&local, &mut stream).await?;
            if hello.node != node {
                return Err(refuse(&format!("it is node {}", hello.node)));
            }
            Ok((stream, hello))
        });
        match greeted.await.unwrap_or_else(|e| Err(e.into())) {
            Ok((stream, hello)) => {
                last_problem.clear();
                run(&local, &hello, stream).await;
            }
            Err(e) => {
                let problem = e.to_string();
                if problem != last_problem {
                    eprintln!("can't connect to node {node} at {address}: {problem}");
                    last_problem = problem;
                }
            }
        }
        sleep(RETRY).await;
    }
}

pub(super) fn refuse(message: &str) -> io::Error {
    io::Error::other(message)
}

/// Fails unless both sides want to work with each other.
async fn greet(
    local: &Local,
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> io::Result<Hello> {
    let hello = wire::greet(stream, &local.hello()).await?;
    let verdict = local.check(&hello);
    let theirs = wire::exchange_verdicts(stream, &verdict).await?;
    if let Err(Refusal::NotTheNode(reason)) = &theirs {
        // The real one may be running, and then its shards must not run here too.
        local.places.stop(reason);
        let refused = local.file.change(|file| {
            file.is_refused = true;
            Ok(())
        });
        if let Err(e) = refused {
            eprintln!("can't write the file NODE: {e}");
        }
    }
    verdict.and(theirs).map_err(|e| refuse(e.reason()))?;
    if hello.node != OPERATOR {
        local.remember(&hello)?;
    }
    Ok(hello)
}

/// Uses a connection until it breaks.
async fn run(local: &Local, hello: &Hello, stream: impl AsyncRead + AsyncWrite) {
    let node = hello.node;
    let link = local.places.link(node).expect("it was checked");
    let (outgoing, frames) = mpsc::unbounded_channel();
    let (keep, replaced) = oneshot::channel();
    let (input, output) = split(stream);
    local.places.connected(link, outgoing.clone(), keep);
    if !local.is_newest(node, &hello.start) {
        // A newer one came in the meantime. If this has just replaced it, it will connect again.
        local.places.disconnected(link, &outgoing);
        return;
    }
    let given = local.mover.given_to(node);
    if !given.is_empty() {
        let _ = outgoing.send(Frame::Given(given));
    }
    eprintln!("node {node} is connected");
    let on_response = |id, response| link.on_response(&outgoing, id, response);
    let reason = tokio::select! {
        result = receive(local, link, &outgoing, input) => result,
        result = transmit(frames, output, on_response) => result,
        _ = replaced => Err(refuse("there is a new connection")),
    };
    local.places.disconnected(link, &outgoing);
    let reason = match reason {
        Err(e) if e.kind() != io::ErrorKind::UnexpectedEof => e.to_string(),
        _ => "the connection was closed".into(),
    };
    eprintln!("node {node} is no longer connected: {reason}");
}

/// Answers an operator, who isn't a node, until they hang up.
async fn serve_operator(local: &Local, stream: impl AsyncRead + AsyncWrite) {
    let (outgoing, frames) = mpsc::unbounded_channel();
    let (mut input, output) = split(stream);
    let receive = async {
        let mut large = Vec::new();
        while let Ok(frame) = wire::read_frame(&mut input, &mut large).await {
            let Frame::Request { id, shard, request } = frame else {
                continue;
            };
            let responder = Responder::new(id, outgoing.clone());
            match request {
                Request::Move(
                    request @ (MoveRequest::Take | MoveRequest::Copy | MoveRequest::Share),
                ) => {
                    local.mover.request(shard, OPERATOR, request, responder);
                }
                Request::Places => {
                    responder.respond(Response::Places(local.places.list(local.node)));
                }
                // Joining is for the node itself.
                Request::Change(Change::Leave { .. } | Change::Lead(_)) => {
                    local.places.request(shard, request, responder);
                }
                _ => {} // Everything else is only for nodes.
            }
        }
    };
    tokio::select! {
        () = receive => {}
        _ = transmit(frames, output, |_, _| ()) => {}
    }
}

async fn receive(
    local: &Local,
    link: &Arc<Link>,
    outgoing: &mpsc::UnboundedSender<Frame>,
    input: impl AsyncRead + Unpin,
) -> io::Result<()> {
    let mut input = BufReader::with_capacity(64 << 10, input);
    let mut large = Vec::new();
    loop {
        match wire::read_frame(&mut input, &mut large).await? {
            Frame::Ping(there) => {
                let difference = there.abs_diff(now());
                if difference > MAX_CLOCK_DIFFERENCE {
                    return Err(refuse(&clocks_differ(difference)));
                }
            }
            Frame::Response { id, response } => link.on_response(outgoing, id, response),
            Frame::Request { id, shard, request } => {
                let responder = Responder::new(id, outgoing.clone());
                match request {
                    Request::Move(request) => {
                        local.mover.request(shard, link.node, request, responder);
                    }
                    request => local.places.request(shard, request, responder),
                }
            }
            Frame::Running(shards) => {
                local.places.running_on(link, outgoing, &shards);
                local.mover.running_on(shards);
            }
            Frame::Members(shards) => {
                for (shard, members) in &shards {
                    local.places.learn_members(*shard, members.clone());
                }
                let shards = shards.into_iter().map(|(shard, _)| shard);
                local.mover.members_changed(shards.collect());
            }
            Frame::Given(shards) => local.mover.given(link, shards),
            Frame::Copy { shard, message, .. } => {
                let places = &local.places;
                let result = places.message_from_copy(link, outgoing, shard, &message);
                result.map_err(io::Error::other)?;
            }
            Frame::Stopped(shard) => local.places.stopped_on(link, outgoing, shard),
            Frame::Peer {
                from,
                to,
                at,
                message,
            } => local
                .places
                .message_from(link, outgoing, from, to, at, message),
        }
    }
}

/// Sends messages until the connection breaks. A request that can't be sent gets its answer from here,
/// through `on_response`.
pub(super) async fn transmit(
    mut frames: mpsc::UnboundedReceiver<Frame>,
    mut output: impl AsyncWrite + Unpin,
    on_response: impl Fn(u64, Response),
) -> io::Result<()> {
    let mut ping = interval(PING);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut bytes = Vec::new();
    // Those that aren't urgent, in their order.
    let mut waiting = VecDeque::new();
    let encode =
        |frame: &Frame, bytes: &mut Vec<u8>| match (wire::encode_frame(frame, bytes), frame) {
            // Only this client has a problem, so the connection stays.
            (Err(e), Frame::Request { id, .. }) => {
                let error = ReadError::Failed(format!("the request can't be sent: {e}"));
                on_response(*id, Response::Read(Err(error)));
                Ok(())
            }
            (result, _) => result,
        };
    // Encodes what is urgent, and leaves the rest for later.
    let sort = |frame: Frame, waiting: &mut VecDeque<Frame>, bytes: &mut Vec<u8>| match frame {
        Frame::Copy {
            is_urgent: true, ..
        } => encode(&frame, bytes),
        frame => {
            waiting.push_back(frame);
            Ok(())
        }
    };
    loop {
        tokio::select! {
            biased; // A ping must not wait for all the others.
            _ = ping.tick() => encode(&Frame::Ping(now()), &mut bytes)?,
            frame = frames.recv(), if waiting.is_empty() => match frame {
                Some(frame) => sort(frame, &mut waiting, &mut bytes)?,
                None => return Ok(()),
            },
            () = std::future::ready(()), if !waiting.is_empty() => {}
        }
        while let Ok(frame) = frames.try_recv() {
            sort(frame, &mut waiting, &mut bytes)?;
        }
        let mut large = Vec::new();
        while bytes.len() < BATCH
            && let Some(frame) = waiting.pop_front()
        {
            let start = bytes.len();
            encode(&frame, &mut bytes)?;
            if bytes.len() - start > wire::PART {
                large = bytes.split_off(start);
                break;
            }
        }
        if !large.is_empty() {
            for (len, part) in wire::parts(&large) {
                bytes.extend(len);
                bytes.extend(part);
                output.write_all(&bytes).await?;
                output.flush().await?;
                bytes.clear();
                if ping.tick().now_or_never().is_some() {
                    encode(&Frame::Ping(now()), &mut bytes)?;
                }
                while let Ok(frame) = frames.try_recv() {
                    sort(frame, &mut waiting, &mut bytes)?;
                }
            }
        }
        output.write_all(&bytes).await?;
        output.flush().await?;
        bytes.clear();
        bytes.shrink_to(4 * BATCH);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actor::ActorSystem;
    use crate::cluster::moving::MoverThreads;
    use crate::cluster::node_file::NodeFile;
    use crate::log::LogIdentity;
    use crate::numbers::{ShardCount, Time};
    use crate::record::Copies;

    /// Node 1 of two, without any shard.
    fn local() -> (MoverThreads, Local, tempfile::TempDir) {
        let cluster = Cluster::generate(&["a:1".into(), "b:1".into()], 2).unwrap();
        let cluster = Cluster::parse(&cluster).unwrap();
        let links = vec![Arc::new(Link::new(2))];
        let actors = ActorSystem::start::<std::fs::File>(
            Vec::new(),
            ShardCount::new(2).unwrap(),
            links,
            None,
        )
        .unwrap();
        let places = actors.places().clone();
        let dir = tempfile::tempdir().unwrap();
        let file = NodeFile::new(1, Vec::new()).unwrap();
        let file = Arc::new(OwnFile::new(dir.path().into(), file));
        let identity = LogIdentity {
            database: 1,
            shard: ShardId(0),
            shard_count: ShardCount::new(2).unwrap(),
        };
        let threads = MoverThreads::start(file.clone(), identity, None, Arc::new(actors)).unwrap();
        let local = Local {
            node: 1,
            cluster,
            places,
            file,
            mover: threads.mover.clone(),
        };
        (threads, local, dir)
    }

    #[tokio::test]
    async fn a_node_with_another_clock_is_refused() {
        let (_actors, local, _dir) = local();
        let link = local.places.link(2).unwrap();
        let limit = MAX_CLOCK_DIFFERENCE.as_nanos() as u64;
        for (difference, is_refused) in [(limit / 2, false), (2 * limit, true)] {
            for there in [now() - difference, now() + difference] {
                let mut bytes = Vec::new();
                wire::encode_frame(&Frame::Ping(there), &mut bytes).unwrap();
                let (outgoing, _frames) = mpsc::unbounded_channel();
                let result = receive(&local, link, &outgoing, &bytes[..]).await;
                let message = result.unwrap_err().to_string();
                assert_eq!(
                    message.contains("clocks of the nodes differ"),
                    is_refused,
                    "{message}"
                );
            }
        }
    }

    /// What `local` says to a node that greets with `hello` and has no objections.
    async fn answer(local: &Local, hello: &Hello) -> Result<(), String> {
        let (mut here, mut there) = tokio::io::duplex(1_000);
        let other = async {
            wire::greet(&mut there, hello).await.unwrap();
            let verdict = wire::exchange_verdicts(&mut there, &Ok(()));
            verdict.await.unwrap()
        };
        let (result, verdict): (_, Verdict) = tokio::join!(greet(local, &mut here), other);
        let verdict = verdict.map_err(|e| e.reason().to_string());
        assert_eq!(result.map(drop).map_err(|e| e.to_string()), verdict);
        verdict
    }

    #[tokio::test]
    async fn a_node_that_does_not_fit_is_refused() {
        let (_actors, local, dir) = local();
        let link = local.places.link(2).unwrap();
        let mut file = NodeFile::new(2, vec![(ShardId(1), Vec::new())]).unwrap();
        file.count_start().unwrap();
        let hello = |change: &dyn Fn(&mut Hello)| {
            let mut hello = Hello {
                node: 2,
                start: file.start,
                shards: file.running(),
                ..local.hello()
            };
            change(&mut hello);
            hello
        };
        let members = |since, voters: &[u16]| Members {
            since,
            copies: Copies::only(voters),
        };
        local
            .places
            .learn_members(ShardId(0), members(5, &[1, 2, 3]));
        let refusal = "disagree about where the copies of shard 0 are";
        for (copies, fits) in [
            (members(5, &[1, 2, 3]), true),
            (members(5, &[2, 3, 4]), false),
            // One of them hasn't heard the news yet.
            (members(4, &[2, 3, 4]), true),
            (members(6, &[2, 3, 4]), true),
        ] {
            let change = |h: &mut Hello| h.copies = vec![(ShardId(0), copies.clone())];
            assert!(match answer(&local, &hello(&change)).await {
                Ok(()) => fits,
                Err(e) => !fits && e.contains(refusal),
            });
        }
        let alone = |h: &mut Hello| {
            h.copies.clear();
            h.shards = vec![(ShardId(0), Epoch::FIRST)];
        };
        assert!(answer(&local, &hello(&alone)).await.is_err());
        // It should have a copy, but was created without.
        let none = |h: &mut Hello| {
            h.copies.clear();
            h.shards.clear();
        };
        assert!(answer(&local, &hello(&none)).await.is_err());
        local
            .places
            .learn_members(ShardId(0), members(7, &[1, 3, 4]));
        assert_eq!(answer(&local, &hello(&none)).await, Ok(()));
        local.file.read().known.clear();

        let hour = 3_600_000_000_000;
        type Change<'a> = &'a dyn Fn(&mut Hello);
        let wrong: [(Change, &str); 6] = [
            (&|h| h.database += 1, "different clusters"),
            (
                &|h| h.shard_count = ShardCount::new(3).unwrap(),
                "different clusters",
            ),
            (&|h| h.node = 3, "node 3 is not in the cluster file"),
            (&|h| h.now = h.now + hour, "clocks of the nodes differ"),
            (&|h| h.now = h.now - hour, "clocks of the nodes differ"),
            (
                &|h| h.shards.push((ShardId(2), Epoch::FIRST)),
                "has shard 2",
            ),
        ];
        for (change, expected) in wrong {
            let error = answer(&local, &hello(change)).await.unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
        assert!(local.file.read().known.is_empty());

        assert_eq!(answer(&local, &hello(&|_| ())).await, Ok(()));
        assert!(local.is_newest(2, &file.start));
        let saved = NodeFile::read(dir.path()).unwrap().unwrap();
        assert_eq!(saved.known[&2], file.start);
        // It may connect again, but a copy of it and a new node with its number may not.
        assert_eq!(answer(&local, &hello(&|_| ())).await, Ok(()));
        let copy = answer(&local, &hello(&|h| h.start.run += 1)).await;
        assert!(copy.unwrap_err().contains("old copy"));
        let created = answer(&local, &hello(&|h| h.start.id += 1)).await;
        assert!(created.unwrap_err().contains("a second time"));
        let later = hello(&|h| h.start.count += 1);
        assert_eq!(answer(&local, &later).await, Ok(()));
        assert!(!local.is_newest(2, &file.start));

        // Shards that a third node has.
        let (outgoing, _frames) = mpsc::unbounded_channel();
        let keep = oneshot::channel().0;
        local.places.connected(link, outgoing.clone(), keep);
        let shard = ShardId(1);
        local
            .places
            .running_on(link, &outgoing, &[(shard, Epoch::new(5))]);
        assert_eq!(local.places.conflict(2, &[(shard, Epoch::new(5))]), None);
        assert_eq!(
            local.places.conflict(3, &[(shard, Epoch::new(5))]),
            Some(shard)
        );
        assert_eq!(
            local.places.conflict(3, &[(ShardId(0), Epoch::FIRST)]),
            None
        );
        // It has moved, and one of them doesn't know that yet.
        assert_eq!(
            local
                .places
                .conflict(3, &[(shard, Epoch::new(4)), (shard, Epoch::new(6))]),
            None
        );
    }

    #[tokio::test]
    async fn urgent_messages_overtake_large_ones_and_the_rest_keeps_its_order() {
        let copy = |shard, len, is_urgent| Frame::Copy {
            shard: ShardId(shard),
            is_urgent,
            message: vec![shard as u8; len],
        };
        let (outgoing, frames) = mpsc::unbounded_channel();
        let (mut input, output) = tokio::io::duplex(1_000);
        let sender = tokio::spawn(transmit(frames, output, |_, _| ()));
        let large = 5 * wire::PART + 7;
        outgoing.send(copy(1, large, false)).unwrap();
        outgoing.send(copy(2, 10, false)).unwrap();
        let mut parts = Vec::new();
        let mut order = Vec::new();
        let mut next = async || loop {
            match wire::read_frame(&mut input, &mut parts).await.unwrap() {
                Frame::Copy { shard, message, .. } => {
                    assert!(message.iter().all(|byte| u16::from(*byte) == shard.0));
                    break (shard.0, message.len());
                }
                Frame::Ping(_) => {}
                other => panic!("{other:?}"),
            }
        };
        // The large one is on its way before this comes.
        tokio::task::yield_now().await;
        outgoing.send(copy(3, 10, true)).unwrap();
        outgoing.send(copy(4, 2 * wire::PART, false)).unwrap();
        for _ in 0..4 {
            order.push(next().await);
        }
        let expected = [(3, 10), (1, large), (2, 10), (4, 2 * wire::PART)];
        assert_eq!(order, expected);
        drop(outgoing);
        sender.await.unwrap().unwrap();
    }

    #[test]
    fn a_replaced_connection_can_not_answer_anymore() {
        let link = Link::new(2);
        let (answers, received) = std::sync::mpsc::channel();
        let ask = |name| {
            let answers = answers.clone();
            let on_response = move |response| match response {
                Response::Clock(at) => answers.send((name, at)).unwrap(),
                other => panic!("{other:?}"),
            };
            link.ask(ShardId(0), Request::Clock, Box::new(on_response));
        };
        let connect = || {
            let (outgoing, frames) = mpsc::unbounded_channel();
            link.set(Some((outgoing.clone(), oneshot::channel().0)));
            (outgoing, frames)
        };
        let (old, _frames) = connect();
        ask("lost");
        let (new, _frames) = connect();
        ask("answered");
        link.on_response(&old, 0, Response::Clock(Time::new(1)));
        link.on_response(&new, 0, Response::Clock(Time::new(2)));
        link.on_response(&new, 0, Response::Clock(Time::new(3)));
        drop(answers);
        link.set(None);
        assert_eq!(
            received.iter().collect::<Vec<_>>(),
            [("answered", Time::new(2))]
        );
    }
}
