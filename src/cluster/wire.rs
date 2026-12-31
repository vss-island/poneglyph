//! The messages between nodes, and how they are sent: a length (4 bytes) and the message in the
//! format of `postcard`. All nodes must run the same [`VERSION`] of this.

use std::io;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::timeout;

use super::node_file::{LogEnd, Start};
use crate::numbers::{Epoch, ShardCount, Time};
use crate::question::{Answer, Question};
use crate::record::Copies;
use crate::replica::{Change, Members, Progress};
use crate::shard::{CommitResult, PeerMessage};
use crate::types::{ShardId, Transaction};

/// Must change with every change of the messages or of anything in them.
const VERSION: u32 = 63;
const MAGIC: [u8; 8] = *b"PONENODE";

/// The most bytes in one message. Only the result of a query can get near it.
const MAX_LEN: usize = 256 << 20;

/// A larger message is sent in parts of this size, so that urgent ones don't have to wait for all of it.
pub(super) const PART: usize = 256 << 10;
/// Added to the length of a part.
const IS_PART: u32 = 1 << 31;
/// Added to the length of the last part.
const IS_LAST: u32 = 1 << 30;

/// A node that sends nothing for this long is taken for dead. It sends a [`Frame::Ping`] every
/// [`PING`], so this is not about slow answers.
pub(super) const SILENCE: Duration = Duration::from_secs(5);
pub(super) const PING: Duration = Duration::from_secs(1);

/// Stands for a program that isn't a node, but tells the nodes what to do.
pub(super) const OPERATOR: u16 = 0;

/// The first message on a connection, from both sides.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Hello {
    pub database: u128,
    pub shard_count: ShardCount,
    pub node: u16,
    pub start: Start,
    /// The shards that only this node has, whether or not they run, and their epochs.
    pub shards: Vec<(ShardId, Epoch)>,
    /// Which nodes have the copies of which shards, as far as the node knows.
    pub copies: Vec<(ShardId, Members)>,
    /// The sender's wall clock.
    pub now: Time,
}

/// The second message, from both sides: whether the other one's [`Hello`] is fine, or why not.
pub(super) type Verdict = Result<(), Refusal>;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Refusal {
    /// The one that is refused is not the real node with its number, so it must stop.
    NotTheNode(String),
    Other(String),
}

impl Refusal {
    pub fn reason(&self) -> &str {
        match self {
            Self::NotTheNode(reason) | Self::Other(reason) => reason,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Frame {
    /// These shards run on the sender's node, with these epochs.
    Running(Vec<(ShardId, Epoch)>),
    /// Which nodes have the copies of these shards, as far as the sender knows.
    Members(Vec<(ShardId, Members)>),
    /// The sender has given these shards to the other node, which should take them.
    Given(Vec<(ShardId, Epoch)>),
    /// A shard of the sender's node has stopped.
    Stopped(ShardId),
    /// From one shard to another.
    Peer {
        from: ShardId,
        to: ShardId,
        at: Time,
        message: PeerMessage,
    },
    /// From one copy of a shard to another, in the format of the library `raft`.
    Copy {
        shard: ShardId,
        /// Whether it may overtake other messages.
        #[serde(skip)]
        is_urgent: bool,
        #[serde(with = "crate::at_once")]
        message: Vec<u8>,
    },
    Request {
        id: u64,
        shard: ShardId,
        request: Request,
    },
    Response {
        id: u64,
        response: Response,
    },
    /// Has the sender's wall clock.
    Ping(Time),
}

/// What a client on one node wants from a shard on another.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Request {
    Commit(Transaction),
    Read(Question),
    Clock,
    /// For a backup: where the log ends once it has every record up to this time.
    End(Time),
    /// For the leader of a shard with several copies: change which nodes have them, or who leads.
    Change(Change),
    /// Not for the shard itself, but for the node that has its files.
    Move(MoveRequest),
    /// Where all shards are. The shard doesn't matter.
    Places,
}

/// The steps of moving a shard. `src/cluster/moving.rs` explains them.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum MoveRequest {
    /// From the operator: get this shard from the node that has it.
    Take,
    /// From the operator: get one more copy of this shard, which has been shared.
    Copy,
    /// From the operator: let other nodes have copies of this shard too.
    Share,
    /// A part of the shard's log, from this byte on.
    Log(u64),
    /// Stop the shard, and give it to the node that asks.
    Give,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum MoveResponse {
    /// What the operator wanted is done.
    Done,
    /// Empty at the end of the log.
    Log {
        #[serde(with = "crate::at_once")]
        bytes: Vec<u8>,
        /// How long the whole log was at that moment.
        len: u64,
    },
    /// The new epoch, and where the log ends.
    Given(Epoch, LogEnd),
    Failed(String),
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Response {
    Commit(CommitResult),
    Read(Result<Answer, ReadError>),
    Clock(Time),
    End(LogEnd),
    Changed(Changed),
    Move(MoveResponse),
    Places(Vec<Whereabouts>),
    /// The shard has stopped, so the outcome is unknown.
    Lost,
}

/// The answer to [`Request::Change`].
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Changed {
    pub progress: Progress,
    /// That of the leader.
    pub term: Epoch,
    /// Who has the copies now.
    pub members: Members,
}

/// What a node knows about where a shard is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Whereabouts {
    pub node: Option<u16>,
    pub is_running: bool,
    /// Which nodes have the copies, if there can be several.
    pub copies: Option<Copies>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum ReadError {
    /// It had to wait for this shard, which has stopped.
    Stopped(ShardId),
    /// The shard couldn't read its files, or the result is too large.
    Failed(String),
}

fn invalid(message: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

/// Adds a message to `out`.
pub(super) fn encode<T: Serialize>(message: &T, out: &mut Vec<u8>) -> io::Result<()> {
    let start = out.len();
    out.extend([0; 4]);
    let result = postcard::to_io(message, &mut *out)
        .map(drop)
        .map_err(invalid);
    let len = out.len() - start - 4;
    if result.is_err() || len > MAX_LEN {
        out.truncate(start); // The messages before it are fine.
        result?;
        return Err(invalid("the message is too large"));
    }
    out[start..start + 4].copy_from_slice(&(len as u32).to_le_bytes());
    Ok(())
}

/// Encodes a frame. An answer that is too large is replaced by an error for the client.
pub(super) fn encode_frame(frame: &Frame, out: &mut Vec<u8>) -> io::Result<()> {
    match (encode(frame, out), frame) {
        (Err(_), Frame::Response { id, .. }) => {
            let message = format!("the result is larger than {} MiB", MAX_LEN >> 20);
            let response = Response::Read(Err(ReadError::Failed(message)));
            encode(&Frame::Response { id: *id, response }, out)
        }
        (result, _) => result,
    }
}

/// Cuts what [`encode_frame`] has added for one message into parts, each with its length in front.
pub(super) fn parts(encoded: &[u8]) -> impl Iterator<Item = ([u8; 4], &[u8])> {
    let mut parts = encoded[4..].chunks(PART).peekable();
    std::iter::from_fn(move || {
        let part = parts.next()?;
        let last = if parts.peek().is_none() { IS_LAST } else { 0 };
        let len = part.len() as u32 | IS_PART | last;
        Some((len.to_le_bytes(), part))
    })
}

/// Reads a message that isn't in parts. Fails if nothing arrives for [`SILENCE`].
pub(super) async fn read<T: DeserializeOwned>(
    input: &mut (impl AsyncRead + Unpin),
) -> io::Result<T> {
    let mut bytes = Vec::new();
    let len = read_len(input).await?;
    read_bytes(input, len, &mut bytes).await?;
    postcard::from_bytes(&bytes).map_err(invalid)
}

/// Reads the next message that is there as a whole, also if it was sent in parts. `large` has the parts that have arrived so
/// far of one that isn't, and must be the same for each call.
pub(super) async fn read_frame(
    input: &mut (impl AsyncRead + Unpin),
    large: &mut Vec<u8>,
) -> io::Result<Frame> {
    loop {
        let len = read_len(input).await?;
        if len & IS_PART == 0 {
            let mut bytes = Vec::new();
            read_bytes(input, len, &mut bytes).await?;
            return postcard::from_bytes(&bytes).map_err(invalid);
        }
        read_bytes(input, len & !(IS_PART | IS_LAST), large).await?;
        if len & IS_LAST != 0 {
            let frame = postcard::from_bytes(large).map_err(invalid);
            *large = Vec::new();
            return frame;
        }
    }
}

async fn read_len(input: &mut (impl AsyncRead + Unpin)) -> io::Result<u32> {
    let mut len = [0; 4];
    timeout(SILENCE, input.read_exact(&mut len)).await??;
    Ok(u32::from_le_bytes(len))
}

/// Adds so many bytes to `bytes`, which can't have more than [`MAX_LEN`] then.
async fn read_bytes(
    input: &mut (impl AsyncRead + Unpin),
    len: u32,
    bytes: &mut Vec<u8>,
) -> io::Result<()> {
    let end = bytes.len() + len as usize;
    if end > MAX_LEN {
        return Err(invalid("a message is too large"));
    }
    // Grows with what arrives.
    let mut input = input.take(len.into());
    while bytes.len() < end {
        bytes.reserve((end - bytes.len()).min(64 << 10));
        if timeout(SILENCE, input.read_buf(bytes)).await?? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(())
}

/// Makes sure that both sides speak the same version, and exchanges a [`Hello`].
pub(super) async fn greet(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    own: &Hello,
) -> io::Result<Hello> {
    let mut out = MAGIC.to_vec();
    out.extend(VERSION.to_le_bytes());
    encode(own, &mut out)?;
    stream.write_all(&out).await?;
    stream.flush().await?;
    let mut start = [0; 12];
    stream.read_exact(&mut start).await?;
    if start[..8] != MAGIC {
        return Err(invalid("it is not a Poneglyph node"));
    }
    if start[8..] != VERSION.to_le_bytes() {
        return Err(invalid("it runs another version of Poneglyph"));
    }
    read(stream).await
}

/// Tells the other side what this one thinks of its [`Hello`], and returns its answer to that of this
/// side.
pub(super) async fn exchange_verdicts(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    own: &Verdict,
) -> io::Result<Verdict> {
    let mut out = Vec::new();
    encode(own, &mut out)?;
    stream.write_all(&out).await?;
    stream.flush().await?;
    read(stream).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_result_that_is_too_large_becomes_an_error() {
        let text = |len| Response::Read(Err(ReadError::Failed("x".repeat(len))));
        let mut out = Vec::new();
        let response = text(MAX_LEN);
        encode_frame(&Frame::Response { id: 7, response }, &mut out).unwrap();
        let response = text(3);
        encode_frame(&Frame::Response { id: 8, response }, &mut out).unwrap();
        let mut input = &out[..];
        for (expected_id, expected) in [(7, "the result is larger than 256 MiB"), (8, "xxx")] {
            match read(&mut input).await.unwrap() {
                Frame::Response {
                    id,
                    response: Response::Read(Err(ReadError::Failed(message))),
                } => assert_eq!((id, message.as_str()), (expected_id, expected)),
                other => panic!("{other:?}"),
            }
        }
    }
}
