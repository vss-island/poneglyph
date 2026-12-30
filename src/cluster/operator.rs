//! What an operator can do with a running cluster: see where the shards are, move them, and change how
//! many copies there are and where.
//!
//! Each of these consists of small steps that the nodes do, and none of them leaves a shard with fewer
//! copies than before. If this program ends in the middle, the operator can just start it again.

use std::io;
use std::time::{Duration, Instant};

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
    Whereabouts,
};
use crate::actor::now;
use crate::record::Copies;
use crate::replica::{Change, Progress};
use crate::types::{Error, ShardId};

/// How long the leader of a shard may be unknown or unable to make a change.
const PATIENCE: Duration = Duration::from_secs(30);
/// How long to wait before asking again.
const PAUSE: Duration = Duration::from_millis(100);

/// Where a shard is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardPlace {
    pub shard: ShardId,
    /// The node that it runs on. If other nodes have copies, this is the one that leads. `None` if no
    /// node that can be reached does.
    pub node: Option<u16>,
    pub is_running: bool,
    /// All nodes with a copy. `None` if only one node can have the shard.
    pub copies: Option<Vec<u16>>,
    /// Nodes that are getting a copy, which doesn't count yet.
    pub joining: Vec<u16>,
}

impl ShardPlace {
    fn new(shard: ShardId, place: Whereabouts) -> Self {
        let Copies { voters, joining } = place.copies.clone().unwrap_or_default();
        Self {
            shard,
            node: place.node,
            is_running: place.is_running,
            copies: place.copies.map(|_| voters),
            joining,
        }
    }

    fn has(&self, node: u16) -> bool {
        self.copies.iter().flatten().any(|n| *n == node)
    }
}

impl Cluster {
    /// Asks the first node that answers where all shards are.
    pub fn shards(&self) -> Result<Vec<ShardPlace>, Error> {
        Operator::new(self).shards()
    }

    /// Moves a shard to a node, and waits until the shard runs there. If it runs there already, nothing
    /// happens.
    ///
    /// The shard is usually only unavailable for a moment, however large it is. That takes longer if it
    /// gets new data faster than the nodes can copy it. After an error it may still arrive later, or
    /// not. It is safe to call this again.
    ///
    /// If the shard has several copies, the node must have one, which leads from then on. To move a copy,
    /// use [`Self::move_copy`].
    pub fn move_shard(&self, shard: ShardId, to: u16) -> Result<(), Error> {
        let mut operator = Operator::new(self);
        self.node(to)?;
        let place = operator.shard(shard)?;
        if place.copies.is_none() {
            return operator.ask_to_move(to, shard, MoveRequest::Take);
        }
        if !place.has(to) {
            return Err(failed(
                shard,
                format!(
                    "node {to} has no copy of it. To give it one, say which node loses its copy: {}",
                    list(place.copies.iter().flatten())
                ),
            ));
        }
        operator.change(shard, Change::Lead(to))
    }

    /// Moves one of several copies of a shard from one node to another. Nobody has to wait for this, and
    /// the shard has no fewer copies meanwhile. The node that loses its copy may be lost already.
    ///
    /// Returns once the new copy counts and the old one doesn't. It is safe to call this again after an
    /// error.
    pub fn move_copy(&self, shard: ShardId, from: u16, to: u16) -> Result<(), Error> {
        self.node(to)?;
        Operator::new(self).move_copy(shard, from, to)
    }

    /// Moves everything that one node has to another node, which must be in the cluster file and running.
    /// Returns how many shards that were.
    ///
    /// If there are several copies, the old node may be lost. It is safe to call this again after an
    /// error. Shards that can't be moved don't stop the others.
    pub fn replace_node(&self, old: u16, new: u16) -> Result<usize, Error> {
        self.node(new)?;
        if old == new {
            return Err(Error::Cluster("a node can't replace itself".into()));
        }
        let mut operator = Operator::new(self);
        let (mut moved, mut problems) = (0, Vec::new());
        for place in operator.shards()? {
            let shard = place.shard;
            let result = match &place.copies {
                Some(_) if place.has(old) || place.joining.contains(&old) => {
                    operator.move_copy(shard, old, new)
                }
                None if place.node == Some(old) => {
                    operator.ask_to_move(new, shard, MoveRequest::Take)
                }
                _ => continue,
            };
            match result {
                Ok(()) => moved += 1,
                Err(e) => problems.push(e.to_string()),
            }
        }
        match problems.is_empty() {
            true => Ok(moved),
            false => Err(Error::Cluster(problems.join("\n"))),
        }
    }

    /// Changes how many nodes have each shard: 1, 3 or 5. New copies go to the nodes that have the fewest.
    ///
    /// The database goes on meanwhile, except that a shard which only one node could have until now stops
    /// for a moment. It is safe to call this again after an error.
    pub fn set_copies(&self, count: u16) -> Result<(), Error> {
        if ![1, 3, 5].contains(&count) {
            let detail = "there can be 1, 3 or 5 copies of each shard";
            return Err(Error::Cluster(detail.into()));
        }
        if self.nodes.len() < usize::from(count) {
            let detail = format!("{count} copies of each shard need {count} nodes");
            return Err(Error::Cluster(detail));
        }
        let mut operator = Operator::new(self);
        let mut places = operator.shards()?;
        // Copies on nodes that are away go first. Without one that works, the others could be too few.
        let has_more = |p: &ShardPlace| {
            let copies = p.copies.as_ref().map_or(0, Vec::len);
            copies > count.into()
        };
        let away = match places.iter().any(has_more) {
            true => operator.away(),
            false => Vec::new(),
        };
        for index in 0..places.len() {
            let shard = ShardId(index as u16);
            loop {
                let place = operator.shard(shard)?;
                places[index] = place.clone();
                let load = |node: u16| {
                    let on_node = places.iter().filter(|p| match &p.copies {
                        Some(_) => p.has(node),
                        None => p.node == Some(node),
                    });
                    on_node.count()
                };
                let Some(copies) = &place.copies else {
                    if count == 1 {
                        break;
                    }
                    let node = place.node.ok_or_else(|| {
                        failed(shard, "no node that can be reached has it".into())
                    })?;
                    operator.ask_to_move(node, shard, MoveRequest::Share)?;
                    continue;
                };
                if copies.len() > count.into() {
                    // A leader that has just been lost may still be known as such.
                    let others = copies.iter().copied();
                    let others = others.filter(|n| Some(*n) != place.node || away.contains(n));
                    let node = others.max_by_key(|n| (away.contains(n), load(*n)));
                    let node = node.expect("there are two");
                    operator.change(
                        shard,
                        Change::Leave {
                            node,
                            instead: None,
                            left: count,
                        },
                    )?;
                    continue;
                }
                if copies.len() == usize::from(count) {
                    // Left over from an attempt that was interrupted.
                    for node in place.joining {
                        let change = Change::Leave {
                            node,
                            instead: None,
                            left: count,
                        };
                        operator.change(shard, change)?;
                    }
                    break;
                }
                let mut nodes: Vec<_> = self.nodes.iter().map(|n| n.number).collect();
                nodes.retain(|n| !place.has(*n));
                nodes.sort_by_key(|n| (!place.joining.contains(n), load(*n), *n));
                // One may be down. Then the next one gets it.
                let mut last = failed(shard, "there is no other node".into());
                let added = nodes.iter().any(|node| {
                    let result = operator.ask_to_move(*node, shard, MoveRequest::Copy);
                    result.map_err(|e| last = e).is_ok()
                });
                if !added {
                    return Err(last);
                }
            }
        }
        Ok(())
    }
}

fn failed(shard: ShardId, detail: String) -> Error {
    Error::Cluster(format!("can't move shard {}: {detail}", shard.0))
}

fn list<'a>(nodes: impl Iterator<Item = &'a u16>) -> String {
    let nodes: Vec<_> = nodes.map(u16::to_string).collect();
    nodes.join(", ")
}

struct Operator<'a> {
    cluster: &'a Cluster,
    /// The one that has answered last comes first, because it can take long to find out that another is
    /// away.
    nodes: Vec<&'a Node>,
}

impl<'a> Operator<'a> {
    fn new(cluster: &'a Cluster) -> Self {
        let nodes = cluster.nodes.iter().collect();
        Self { cluster, nodes }
    }

    fn shards(&mut self) -> Result<Vec<ShardPlace>, Error> {
        let mut last = Error::Cluster("the cluster has no nodes".into());
        for i in 0..self.nodes.len() {
            let node = self.nodes[i];
            match self.cluster.ask(node, ShardId(0), Request::Places) {
                Ok(Response::Places(places)) => {
                    self.nodes[..=i].rotate_right(1);
                    let places = (0..).map(ShardId).zip(places);
                    return Ok(places
                        .map(|(shard, place)| ShardPlace::new(shard, place))
                        .collect());
                }
                Ok(_) => last = no_answer(node.number),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// The nodes that don't answer.
    fn away(&self) -> Vec<u16> {
        let nodes = self.cluster.nodes.iter();
        let away = nodes.filter(|node| {
            let answer = self.cluster.ask(node, ShardId(0), Request::Places);
            answer.is_err()
        });
        away.map(|node| node.number).collect()
    }

    fn shard(&mut self, shard: ShardId) -> Result<ShardPlace, Error> {
        let place = self.shards()?.into_iter().nth(shard.0.into());
        place.ok_or_else(|| Error::Cluster(format!("there is no shard {}", shard.0)))
    }

    fn move_copy(&mut self, shard: ShardId, from: u16, to: u16) -> Result<(), Error> {
        let place = self.shard(shard)?;
        let Some(copies) = &place.copies else {
            let detail = "only one node can have it, so it has to move as a whole";
            return Err(failed(shard, detail.into()));
        };
        let (is_there, counts) = (place.has(to), place.has(from));
        if !counts && !place.joining.contains(&from) {
            return match is_there {
                true => Ok(()), // This has been done before.
                false => Err(failed(shard, format!("node {from} has no copy of it"))),
            };
        }
        // An even number is only there while one is about to replace another. One that is being repaired doesn't
        // count for a while, but it hasn't been replaced.
        let count = copies.len() + place.joining.len();
        let has_more = count.is_multiple_of(2);
        if is_there && !(has_more && (copies.len().is_multiple_of(2) || !counts)) {
            let detail = format!("node {to} has a copy of it already");
            return Err(failed(shard, detail));
        }
        // Without this, one that is left over from another move just goes.
        let is_replaced = counts || !has_more;
        if !is_there && is_replaced {
            self.ask_to_move(to, shard, MoveRequest::Copy)?;
        }
        // What this program was told may be out of date, so the leader checks that the new copy counts and that
        // enough are left. There can be more, if others move copies of this shard too or were interrupted.
        let instead = is_replaced.then_some(to);
        self.change(
            shard,
            Change::Leave {
                node: from,
                instead,
                left: (count - usize::from(has_more)) as u16,
            },
        )
    }

    /// Asks a node to do something with its files, and waits until it is done.
    fn ask_to_move(&self, node: u16, shard: ShardId, request: MoveRequest) -> Result<(), Error> {
        let to = self.cluster.node(node)?;
        match self.cluster.ask(to, shard, Request::Move(request))? {
            Response::Move(MoveResponse::Done) => Ok(()),
            Response::Move(MoveResponse::Failed(detail)) => Err(failed(shard, detail)),
            _ => Err(no_answer(node)),
        }
    }

    /// Asks the leader of a shard for a change until it is done. The leader may be another one each time.
    fn change(&mut self, shard: ShardId, change: Change) -> Result<(), Error> {
        let mut last_step = Instant::now();
        let mut problem = String::from("no node that can be reached leads it");
        while last_step.elapsed() < PATIENCE {
            let leader = self.shard(shard)?.node;
            let leader = leader.and_then(|n| self.cluster.node(n).ok());
            if let Some(leader) = leader
                && let Ok(Response::Changed(changed)) =
                    self.cluster.ask(leader, shard, Request::Change(change))
            {
                match changed.progress {
                    Progress::Done => return Ok(()),
                    Progress::Started => last_step = Instant::now(),
                    Progress::Behind(missing) => {
                        problem = format!("the copy still misses {missing} frames");
                    }
                    Progress::Waits(why) => problem = why,
                    Progress::Impossible(why) => return Err(failed(shard, why)),
                }
            }
            std::thread::sleep(PAUSE);
        }
        Err(failed(shard, problem))
    }
}

fn no_answer(node: u16) -> Error {
    Error::Cluster(format!("node {node} gave no answer"))
}

impl Cluster {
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
            let mut large = Vec::new();
            loop {
                let frame = wire::read_frame(&mut input, &mut large).await?;
                if let Frame::Response { response, .. } = frame {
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
