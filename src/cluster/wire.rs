//! The messages between nodes, and how they are sent: a length (4 bytes) and the message in the
//! format of `postcard`. All nodes must run the same [`VERSION`] of this.

use std::io;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::timeout;

use super::node_file::Start;
use crate::question::{Answer, Question};
use crate::shard::{CommitResult, PeerMessage};
use crate::types::{ShardId, Transaction};

/// Must change with every change of the messages or of anything in them.
const VERSION: u32 = 1;
const MAGIC: [u8; 8] = *b"PONENODE";

/// The most bytes in one message. Only the result of a query can get near it.
const MAX_LEN: usize = 256 << 20;

/// A node that sends nothing for this long is taken for dead. It sends a [`Frame::Ping`] every
/// [`PING`], so this is not about slow answers.
pub(super) const SILENCE: Duration = Duration::from_secs(5);
pub(super) const PING: Duration = Duration::from_secs(1);

/// The first message on a connection, from both sides.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Hello {
    pub database: u128,
    pub shard_count: u16,
    pub node: u16,
    pub start: Start,
    /// The shards that the node has, whether or not they run.
    pub shards: Vec<ShardId>,
    /// The sender's wall clock, in nanoseconds since the Unix epoch.
    pub now: u64,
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
    /// These shards run on the sender's node.
    Running(Vec<ShardId>),
    /// A shard of the sender's node has stopped.
    Stopped(ShardId),
    /// From one shard to another.
    Peer {
        from: ShardId,
        to: ShardId,
        at: u64,
        message: PeerMessage,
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
    /// Has the sender's wall clock, in nanoseconds since the Unix epoch.
    Ping(u64),
}

/// What a client on one node wants from a shard on another.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Request {
    Commit(Transaction),
    Read(Question),
    Clock,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Response {
    Commit(CommitResult),
    Read(Result<Answer, ReadError>),
    Clock(u64),
    /// The shard has stopped, so the outcome is unknown.
    Lost,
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

/// Reads a message. Fails if nothing arrives for [`SILENCE`].
pub(super) async fn read<T: DeserializeOwned>(
    input: &mut (impl AsyncRead + Unpin),
) -> io::Result<T> {
    let mut len = [0; 4];
    timeout(SILENCE, input.read_exact(&mut len)).await??;
    let len = u32::from_le_bytes(len) as usize;
    if len > MAX_LEN {
        return Err(invalid("a message is too large"));
    }
    // Grows with what arrives.
    let mut bytes = Vec::new();
    let mut input = input.take(len as u64);
    while bytes.len() < len {
        bytes.reserve((len - bytes.len()).min(64 << 10));
        if timeout(SILENCE, input.read_buf(&mut bytes)).await?? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    postcard::from_bytes(&bytes).map_err(invalid)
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
