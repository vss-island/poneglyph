//! The file `NODE` in the directory of a node: which node it is, which shards it has, and which other
//! nodes it has met. `docs/network-format.md` describes the format.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use serde::{Deserialize, Serialize};

use crate::log::LogPosition;
use crate::numbers::Epoch;
use crate::storage::sync_dir;
use crate::types::{Error, ShardId};

/// The file's name.
pub(crate) const NAME: &str = "NODE";

const MAGIC: [u8; 8] = *b"PONEGNOD";
const VERSION: u32 = 3;
/// Without copies.
const OLD_VERSION: u32 = 2;

/// One start of a node's program. The other nodes remember the last one that they have met.
///
/// So they notice when somebody creates a node again, or starts a copy of it. Its shards would not
/// know about payments that the others have, and the other way round.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Start {
    /// Made at random when the node was created.
    pub id: u128,
    /// How often the node has been started.
    pub count: u64,
    /// Made at random for this start, because a copy may count to the same number.
    pub run: u128,
}

impl Start {
    /// Why `node` can't be trusted if this is its start and `known` is the last one that was met.
    fn check(&self, node: u16, known: &Self) -> Result<(), String> {
        if self.id != known.id {
            return Err(format!(
                "node {node} was created a second time, without the data that it had before"
            ));
        }
        if self != known && self.count <= known.count {
            return Err(format!(
                "this is an old copy of node {node}, because another one has been started since"
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodeFile {
    pub node: u16,
    pub start: Start,
    pub shards: Vec<Holding>,
    /// The epochs with which other nodes got shards that used to be here. A node that has been away
    /// since before that may still offer an older copy.
    pub left: BTreeMap<ShardId, Epoch>,
    /// Set once another node has said that these are not the newest files of this node. They never get
    /// newer, but each start counts, so the others would accept them at some point.
    pub is_refused: bool,
    /// The other nodes that this one has met.
    pub known: BTreeMap<u16, Start>,
}

/// A shard whose log is in the same directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Holding {
    pub shard: ShardId,
    /// How often the shard has moved, plus one. The node with the highest number has the shard.
    pub epoch: Epoch,
    /// Set if the shard was given to another node, which has the shard from this epoch on. The files
    /// only stay until that node has them all.
    pub given: Option<Given>,
    /// The numbers of all nodes that got a copy when this one did, itself included. The file with its
    /// vote knows who has them now. Empty if only this node can have the shard, and then nothing here
    /// is about Raft. Otherwise the epoch doesn't count, because the log has the
    /// terms, and the shard is never given away.
    pub copies: Vec<u16>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Given {
    pub to: u16,
    pub end: LogEnd,
}

/// Says that a copy of a log is complete and right. Each frame has the checksum of the one before, so
/// the last one stands for all.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LogEnd {
    pub len: u64,
    pub last_crc: u32,
}

impl From<LogPosition> for LogEnd {
    fn from(position: LogPosition) -> Self {
        Self {
            len: position.offset,
            last_crc: position.last_crc,
        }
    }
}

fn path(dir: &Path) -> PathBuf {
    dir.join(NAME)
}

/// A number that nobody else has.
fn random() -> io::Result<u128> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(u128::from_le_bytes(bytes))
}

impl NodeFile {
    /// For a new node, which has not been started yet.
    pub fn new(node: u16, shards: Vec<(ShardId, Vec<u16>)>) -> io::Result<Self> {
        let start = Start {
            id: random()?,
            count: 0,
            run: random()?,
        };
        let shards = shards.into_iter().map(|(shard, copies)| Holding {
            shard,
            epoch: Epoch::FIRST,
            given: None,
            copies,
        });
        Ok(Self {
            node,
            start,
            shards: shards.collect(),
            left: BTreeMap::new(),
            is_refused: false,
            known: BTreeMap::new(),
        })
    }

    /// Counts one more start. The file has to be written before another node hears of it.
    pub fn count_start(&mut self) -> io::Result<()> {
        self.start.count += 1;
        self.start.run = random()?;
        Ok(())
    }

    /// Whether another node may be `node`.
    pub fn check(&self, node: u16, start: &Start) -> Result<(), String> {
        let known = self.known.get(&node);
        known.map_or(Ok(()), |known| start.check(node, known))
    }

    /// `None` if the directory belongs to a database on a single machine.
    pub fn read(dir: &Path) -> Result<Option<Self>, Error> {
        let path = path(dir);
        match fs::read(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            bytes => match Self::decode(&bytes?) {
                Ok(file) => Ok(Some(file)),
                Err(detail) => Err(Error::Corrupt {
                    path,
                    detail: detail.into(),
                }),
            },
        }
    }

    /// Replaces the file. After a crash, the old one or the new one is there.
    pub fn write(&self, dir: &Path) -> io::Result<()> {
        let tmp = dir.join("NODE.tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(&self.encode())?;
        file.sync_all()?;
        fs::rename(&tmp, path(dir))?;
        sync_dir(dir)
    }

    pub fn get(&self, shard: ShardId) -> Option<&Holding> {
        self.shards.iter().find(|h| h.shard == shard)
    }

    /// Forgets a shard, which another node has with a higher epoch.
    pub fn remove(&mut self, shard: ShardId, epoch: Epoch) {
        self.shards.retain(|h| h.shard != shard);
        self.left.insert(shard, epoch);
    }

    /// Whether a shard has already been here with this epoch or a later one, or still is.
    pub fn is_past(&self, shard: ShardId, epoch: Epoch) -> bool {
        self.left.get(&shard).is_some_and(|left| *left >= epoch)
            || self.get(shard).is_some_and(|h| h.epoch >= epoch)
    }

    /// The shards that run only on this node, and their epochs.
    pub fn running(&self) -> Vec<(ShardId, Epoch)> {
        let shards = self.shards.iter();
        let shards = shards.filter(|h| h.given.is_none() && h.copies.is_empty());
        shards.map(|h| (h.shard, h.epoch)).collect()
    }

    /// The shards that this node has a copy of, and [`Holding::copies`].
    pub fn copies(&self) -> Vec<(ShardId, Vec<u16>)> {
        let shards = self.shards.iter().filter(|h| !h.copies.is_empty());
        shards.map(|h| (h.shard, h.copies.clone())).collect()
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        out.extend(VERSION.to_le_bytes());
        out.extend(self.node.to_le_bytes());
        encode_start(&self.start, &mut out);
        out.extend((self.shards.len() as u16).to_le_bytes());
        for holding in &self.shards {
            let nobody = Given {
                to: 0,
                end: LogEnd {
                    len: 0,
                    last_crc: 0,
                },
            };
            let given = holding.given.unwrap_or(nobody);
            out.extend(holding.shard.0.to_le_bytes());
            out.extend(given.to.to_le_bytes());
            out.extend(given.end.last_crc.to_le_bytes());
            out.extend(given.end.len.to_le_bytes());
            out.extend(holding.epoch.to_le_bytes());
            out.extend((holding.copies.len() as u16).to_le_bytes());
            for node in &holding.copies {
                out.extend(node.to_le_bytes());
            }
        }
        out.push(self.is_refused.into());
        out.extend((self.left.len() as u16).to_le_bytes());
        for (shard, epoch) in &self.left {
            out.extend(shard.0.to_le_bytes());
            out.extend(epoch.to_le_bytes());
        }
        out.extend((self.known.len() as u16).to_le_bytes());
        for (node, start) in &self.known {
            out.extend(node.to_le_bytes());
            encode_start(start, &mut out);
        }
        out.extend(crc32fast::hash(&out).to_le_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self, &'static str> {
        let damaged = "the file is damaged";
        let (bytes, crc) = bytes.split_last_chunk().ok_or(damaged)?;
        if crc32fast::hash(bytes) != u32::from_le_bytes(*crc) {
            return Err(damaged);
        }
        let mut input = bytes;
        let magic: [u8; 8] = take(&mut input).ok_or(damaged)?;
        let version = take(&mut input).ok_or(damaged)?;
        let version = u32::from_le_bytes(version);
        if magic != MAGIC || ![OLD_VERSION, VERSION].contains(&version) {
            return Err("its format is not supported");
        }
        let file = Self::decode_content(&mut input, version);
        file.filter(|_| input.is_empty()).ok_or(damaged)
    }

    fn decode_content(input: &mut &[u8], version: u32) -> Option<Self> {
        let node = take_u16(input)?;
        let start = take_start(input)?;
        let shards = (0..take_u16(input)?).map(|_| take_holding(input, version));
        let shards = shards.collect::<Option<_>>()?;
        let is_refused = match version {
            OLD_VERSION => false,
            _ => match take(input)? {
                [0] => false,
                [1] => true,
                _ => return None,
            },
        };
        let left = (0..take_u16(input)?).map(|_| {
            Some((
                ShardId(take_u16(input)?),
                Epoch::from_le_bytes(take(input)?),
            ))
        });
        let left = left.collect::<Option<_>>()?;
        let known = (0..take_u16(input)?).map(|_| Some((take_u16(input)?, take_start(input)?)));
        let known = known.collect::<Option<_>>()?;
        Some(Self {
            node,
            start,
            shards,
            left,
            is_refused,
            known,
        })
    }
}

fn encode_start(start: &Start, out: &mut Vec<u8>) {
    out.extend(start.id.to_le_bytes());
    out.extend(start.count.to_le_bytes());
    out.extend(start.run.to_le_bytes());
}

fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    let (taken, rest) = input.split_first_chunk()?;
    *input = rest;
    Some(*taken)
}

fn take_u16(input: &mut &[u8]) -> Option<u16> {
    take(input).map(u16::from_le_bytes)
}

fn take_holding(input: &mut &[u8], version: u32) -> Option<Holding> {
    let shard = ShardId(take_u16(input)?);
    let to = take_u16(input)?;
    let last_crc = u32::from_le_bytes(take(input)?);
    let len = u64::from_le_bytes(take(input)?);
    let epoch = Epoch::from_le_bytes(take(input)?);
    let end = LogEnd { len, last_crc };
    let copies = match version {
        OLD_VERSION => 0,
        _ => take_u16(input)?,
    };
    let copies = (0..copies).map(|_| take_u16(input));
    Some(Holding {
        shard,
        epoch,
        given: (to != 0).then_some(Given { to, end }),
        copies: copies.collect::<Option<_>>()?,
    })
}

fn take_start(input: &mut &[u8]) -> Option<Start> {
    Some(Start {
        id: u128::from_le_bytes(take(input)?),
        count: u64::from_le_bytes(take(input)?),
        run: u128::from_le_bytes(take(input)?),
    })
}

/// The file of a running node, and what it says.
pub(crate) struct OwnFile {
    dir: PathBuf,
    content: Mutex<NodeFile>,
}

impl OwnFile {
    /// `content` must be what the file in `dir` has.
    pub fn new(dir: PathBuf, content: NodeFile) -> Self {
        let content = Mutex::new(content);
        Self { dir, content }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn read(&self) -> MutexGuard<'_, NodeFile> {
        self.content.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Changes the file, unless `change` fails or changes nothing. If this fails, nothing changes in
    /// memory, and what is on the disk only counts after a restart.
    pub fn change(&self, change: impl FnOnce(&mut NodeFile) -> io::Result<()>) -> io::Result<()> {
        let mut content = self.read();
        let mut new = content.clone();
        change(&mut new)?;
        if new != *content {
            new.write(&self.dir)?;
            *content = new;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_damaged_file_is_noticed() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(NodeFile::read(dir.path()).unwrap(), None);
        let mut file = NodeFile::new(
            3,
            vec![(ShardId(0), vec![1, 3, 4]), (ShardId(700), Vec::new())],
        )
        .unwrap();
        let other = NodeFile::new(4, Vec::new()).unwrap();
        file.known.insert(4, other.start);
        file.left.insert(ShardId(9), Epoch::new(1 << 33));
        file.shards[1].epoch = Epoch::new(5);
        file.shards[1].given = Some(Given {
            to: 2,
            end: LogEnd {
                len: 1 << 40,
                last_crc: 77,
            },
        });
        file.write(dir.path()).unwrap();
        assert_eq!(NodeFile::read(dir.path()).unwrap(), Some(file.clone()));
        let good = file.encode();
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 1;
            assert!(NodeFile::decode(&bad).is_err());
            assert!(NodeFile::decode(&good[..i]).is_err());
        }
    }

    #[test]
    fn a_file_from_before_there_were_copies_can_be_read() {
        let mut file = NodeFile::new(3, vec![(ShardId(5), Vec::new())]).unwrap();
        file.left.insert(ShardId(9), Epoch::new(7));
        let mut bytes = file.encode();
        // Behind the magic, version, number, start, count and the one shard are the number of its copies
        // and whether the node was refused.
        let new = 8 + 4 + 2 + 40 + 2 + 24;
        bytes.drain(new..new + 3);
        bytes[8] = 2;
        bytes.truncate(bytes.len() - 4);
        bytes.extend(crc32fast::hash(&bytes).to_le_bytes());
        assert_eq!(NodeFile::decode(&bytes), Ok(file));
    }

    #[test]
    fn only_the_newest_start_of_a_node_is_trusted() {
        let mut node = NodeFile::new(1, Vec::new()).unwrap();
        let mut other = NodeFile::new(2, Vec::new()).unwrap();
        node.count_start().unwrap();
        assert_eq!(other.check(1, &node.start), Ok(()));
        other.known.insert(1, node.start);
        // The connection broke.
        assert_eq!(other.check(1, &node.start), Ok(()));

        // Both were started once more, but only one of them was met.
        let (mut newer, mut copy) = (node.clone(), node.clone());
        newer.count_start().unwrap();
        copy.count_start().unwrap();
        assert_eq!(other.check(1, &newer.start), Ok(()));
        other.known.insert(1, newer.start);
        for old in [&node, &copy] {
            let error = other.check(1, &old.start).unwrap_err();
            assert!(error.contains("old copy of node 1"), "{error}");
        }

        let mut again = NodeFile::new(1, Vec::new()).unwrap();
        for _ in 0..5 {
            again.count_start().unwrap();
        }
        let error = other.check(1, &again.start).unwrap_err();
        assert!(error.contains("created a second time"), "{error}");
    }
}
