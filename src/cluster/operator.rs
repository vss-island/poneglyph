//! What an operator can do with a running cluster: see where the shards are, and move them.

use std::io;
use std::time::Duration;

use rustls::pki_types::ServerName;
use tokio::io::split;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

use super::config::{CERTIFICATE_NAME, Cluster, Node};
use super::link::{refuse, transmit};
use super::node_file::Start;
use super::wire::{
    self, Frame, Hello, MoveRequest, MoveResponse, OPERATOR, Refusal, Request, Response, SILENCE,
};
use crate::actor::now;
use crate::types::{Error, ShardId};

/// Where a shard is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardPlace {
    pub shard: ShardId,
    /// `None` if no node that can be reached has it.
    pub node: Option<u16>,
    pub is_running: bool,
}

impl Cluster {
    /// Asks the first node that answers where all shards are.
    pub fn shards(&self) -> Result<Vec<ShardPlace>, Error> {
        let mut last = Error::Cluster("the cluster has no nodes".into());
        for node in &self.nodes {
            match self.ask(node, ShardId(0), Request::Places) {
                Ok(Response::Places(places)) => {
                    let places = (0..).map(ShardId).zip(places);
                    return Ok(places
                        .map(|(shard, (node, is_running))| ShardPlace {
                            shard,
                            node,
                            is_running,
                        })
                        .collect());
                }
                Ok(_) => last = Error::Cluster(format!("node {} gave no answer", node.number)),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// Moves a shard to a node, and waits until the shard runs there. If it runs there already, nothing
    /// happens.
    ///
    /// The shard is usually only unavailable for a moment, however large it is. That takes longer if it
    /// gets new data faster than the nodes can copy it. After an error it may still arrive later, or
    /// not. It is safe to call this again.
    pub fn move_shard(&self, shard: ShardId, to: u16) -> Result<(), Error> {
        let request = Request::Move(MoveRequest::Take);
        match self.ask(self.node(to)?, shard, request)? {
            Response::Move(MoveResponse::Taken) => Ok(()),
            Response::Move(MoveResponse::Failed(detail)) => Err(Error::Cluster(format!(
                "can't move shard {}: {detail}",
                shard.0
            ))),
            _ => Err(Error::Cluster(format!("node {to} gave no answer"))),
        }
    }

    fn ask(&self, node: &Node, shard: ShardId, request: Request) -> Result<Response, Error> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let response = runtime.block_on(self.exchange(node, shard, request));
        // A name lookup may still be running, and nobody needs its result.
        runtime.shutdown_timeout(Duration::ZERO);
        response.map_err(|e| {
            let Node {
                number, address, ..
            } = node;
            Error::Cluster(format!("can't ask node {number} at {address}: {e}"))
        })
    }

    async fn exchange(
        &self,
        node: &Node,
        shard: ShardId,
        request: Request,
    ) -> io::Result<Response> {
        let connected = timeout(SILENCE, async {
            let stream = TcpStream::connect(&node.address).await?;
            let name = ServerName::try_from(CERTIFICATE_NAME).expect("it is a valid name");
            let connector = TlsConnector::from(self.client.clone());
            let mut stream = connector.connect(name, stream).await?;
            let own = Hello {
                database: self.database,
                shard_count: self.shard_count,
                node: OPERATOR,
                start: Start::default(),
                shards: Vec::new(),
                copies: Vec::new(),
                now: now(),
            };
            let hello = wire::greet(&mut stream, &own).await?;
            let is_right = hello.node == node.number;
            let verdict = is_right
                .then_some(())
                .ok_or_else(|| Refusal::Other(format!("it is node {}", hello.node)));
            let theirs = wire::exchange_verdicts(&mut stream, &verdict).await?;
            verdict.and(theirs).map_err(|e| refuse(e.reason()))?;
            io::Result::Ok(stream)
        });
        let (mut input, output) = split(connected.await??);
        let (outgoing, frames) = mpsc::unbounded_channel();
        let id = 0;
        let _ = outgoing.send(Frame::Request { id, shard, request });
        let answer = async {
            loop {
                if let Frame::Response { response, .. } = wire::read(&mut input).await? {
                    return Ok(response);
                }
            }
        };
        tokio::select! {
            answer = answer => answer,
            result = transmit(frames, output, |_, _| ()) => Err(result.err().unwrap_or_else(|| refuse("it hung up"))),
        }
    }
}
