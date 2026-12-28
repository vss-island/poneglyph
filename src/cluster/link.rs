//! The connections to the other nodes.
//!
//! There is one connection between each two nodes, and the node with the lower number opens it. When
//! it breaks, everything on its way is lost: messages between shards, which the shards send again,
//! and the answers that clients wait for. The shards hear that those of the other node are away, and
//! that they are back when there is a new connection.

use std::collections::HashMap;
use std::io;
use std::net::TcpListener as StdListener;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, split};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use super::config::{CERTIFICATE_NAME, Cluster};
use super::wire::{self, Frame, Hello, PING, Request, Response, SILENCE};
use crate::actor::{Places, STACK_SIZE, now};
use crate::types::{Error, ShardId};

/// Shards take over each other's timestamps. So a machine whose clock is far ahead would move all
/// others there for good, and the times of transfers would be wrong.
const MAX_CLOCK_DIFFERENCE: Duration = Duration::from_secs(10);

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
    fn on_response(&self, from: &mpsc::UnboundedSender<Frame>, id: u64, response: Response) {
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
}

/// Connects to the other nodes, and lets them connect to `listener`, until the result is dropped.
pub(crate) fn start(
    cluster: Cluster,
    node: u16,
    listener: StdListener,
    places: Arc<Places>,
) -> Result<Network, Error> {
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
    });
    runtime.spawn(accept(local.clone(), listener));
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
            // The ordinary way waits, which isn't allowed on the threads of another runtime.
            runtime.shutdown_background();
        }
    }
}

async fn accept(local: Arc<Local>, listener: TcpListener) {
    let acceptor = TlsAcceptor::from(local.cluster.server.clone());
    loop {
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
                io::Result::Ok((stream, hello.node))
            });
            // Whoever is there may not be a node at all, so failures are not worth a message.
            if let Ok(Ok((stream, node))) = greeted.await {
                run(&local, node, stream).await;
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
            Ok(stream)
        });
        match greeted.await.unwrap_or_else(|e| Err(e.into())) {
            Ok(stream) => {
                last_problem.clear();
                run(&local, node, stream).await;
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

fn refuse(message: &str) -> io::Error {
    io::Error::other(message)
}

async fn greet(
    local: &Local,
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> io::Result<Hello> {
    let own = Hello {
        database: local.cluster.database,
        shard_count: local.cluster.shard_count,
        node: local.node,
    };
    let hello = wire::greet(stream, &own).await?;
    if (hello.database, hello.shard_count) != (own.database, own.shard_count) {
        return Err(refuse("it belongs to another cluster"));
    }
    Ok(hello)
}

/// Uses a connection until it breaks.
async fn run(local: &Local, node: u16, stream: impl AsyncRead + AsyncWrite) {
    let Some(link) = local.places.link(node) else {
        eprintln!("node {node} tried to connect, but it is not in the cluster file");
        return;
    };
    let (outgoing, frames) = mpsc::unbounded_channel();
    let (keep, replaced) = oneshot::channel();
    let (input, output) = split(stream);
    local.places.connected(link, outgoing.clone(), keep);
    eprintln!("node {node} is connected");
    let reason = tokio::select! {
        result = receive(local, link, &outgoing, input) => result,
        result = transmit(frames, output) => result,
        _ = replaced => Err(refuse("there is a new connection")),
    };
    local.places.disconnected(link, &outgoing);
    let reason = match reason {
        Err(e) if e.kind() != io::ErrorKind::UnexpectedEof => e.to_string(),
        _ => "the connection was closed".into(),
    };
    eprintln!("node {node} is no longer connected: {reason}");
}

async fn receive(
    local: &Local,
    link: &Arc<Link>,
    outgoing: &mpsc::UnboundedSender<Frame>,
    input: impl AsyncRead + Unpin,
) -> io::Result<()> {
    let mut input = BufReader::with_capacity(64 << 10, input);
    loop {
        match wire::read(&mut input).await? {
            Frame::Ping(there) => {
                let difference = Duration::from_nanos(there.abs_diff(now()));
                if difference > MAX_CLOCK_DIFFERENCE {
                    let seconds = difference.as_secs();
                    let message = format!("its clock differs from this one by {seconds} seconds");
                    return Err(refuse(&message));
                }
            }
            Frame::Response { id, response } => link.on_response(outgoing, id, response),
            Frame::Request { id, shard, request } => {
                let responder = Responder::new(id, outgoing.clone());
                local.places.request(shard, request, responder);
            }
            Frame::Running(shards) => local.places.running_on(link, outgoing, &shards),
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

async fn transmit(
    mut frames: mpsc::UnboundedReceiver<Frame>,
    mut output: impl AsyncWrite + Unpin,
) -> io::Result<()> {
    let mut ping = interval(PING);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut bytes = Vec::new();
    loop {
        tokio::select! {
            biased; // The first message tells the other node the time.
            _ = ping.tick() => wire::encode_frame(&Frame::Ping(now()), &mut bytes)?,
            frame = frames.recv() => match frame {
                Some(frame) => wire::encode_frame(&frame, &mut bytes)?,
                None => return Ok(()),
            },
        }
        while bytes.len() < BATCH
            && let Ok(frame) = frames.try_recv()
        {
            wire::encode_frame(&frame, &mut bytes)?;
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

    /// Node 1 of two, without any shard.
    fn local() -> (ActorSystem, Local) {
        let file = Cluster::generate(&["a:1".into(), "b:1".into()], 2).unwrap();
        let links = vec![Arc::new(Link::new(2))];
        let actors = ActorSystem::start::<std::fs::File>(Vec::new(), 2, links).unwrap();
        let local = Local {
            node: 1,
            cluster: Cluster::parse(&file).unwrap(),
            places: actors.places().clone(),
        };
        (actors, local)
    }

    #[tokio::test]
    async fn a_node_with_another_clock_is_refused() {
        let (_actors, local) = local();
        let link = local.places.link(2).unwrap();
        let limit = MAX_CLOCK_DIFFERENCE.as_nanos() as u64;
        for (difference, is_refused) in [(limit / 2, false), (2 * limit, true)] {
            for there in [now() - difference, now() + difference] {
                let mut bytes = Vec::new();
                wire::encode_frame(&Frame::Ping(there), &mut bytes).unwrap();
                let (outgoing, _frames) = mpsc::unbounded_channel();
                let result = receive(&local, link, &outgoing, &bytes[..]).await;
                let message = result.unwrap_err().to_string();
                assert_eq!(message.contains("clock differs"), is_refused, "{message}");
            }
        }
    }

    #[tokio::test]
    async fn a_node_of_another_cluster_is_refused() {
        let (_actors, local) = local();
        let hello = |database, shard_count| Hello {
            database,
            shard_count,
            node: 2,
        };
        let own = local.cluster.database;
        for (theirs, fits) in [
            (hello(own, 2), true),
            (hello(own, 3), false),
            (hello(own + 1, 2), false),
        ] {
            let (mut here, mut there) = tokio::io::duplex(1_000);
            let (result, _) =
                tokio::join!(greet(&local, &mut here), wire::greet(&mut there, &theirs));
            assert_eq!(result.is_ok(), fits, "{theirs:?}");
        }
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
        link.on_response(&old, 0, Response::Clock(1));
        link.on_response(&new, 0, Response::Clock(2));
        link.on_response(&new, 0, Response::Clock(3));
        drop(answers);
        link.set(None);
        assert_eq!(received.iter().collect::<Vec<_>>(), [("answered", 2)]);
    }
}
