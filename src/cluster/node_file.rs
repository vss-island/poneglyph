//! The file `NODE` in the directory of a node: which node it is, which shards it has, and which other
//! nodes it has met. `docs/network-format.md` describes the format.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::storage::sync_dir;
use crate::types::{Error, ShardId};

/// The file's name.
pub(crate) const NAME: &str = "NODE";

const MAGIC: [u8; 8] = *b"PONEGNOD";
const VERSION: u32 = 1;

/// One start of a node's program. The other nodes remember the last one that they have met.
///
/// So they notice when somebody creates a node again, or starts a copy of it. Its shards would not
/// know about payments that the others have, and the other way round.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
    /// Every one of them must have a log in the same directory.
    pub shards: Vec<ShardId>,
    /// The other nodes that this one has met.
    pub known: BTreeMap<u16, Start>,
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
    pub fn new(node: u16, shards: Vec<ShardId>) -> io::Result<Self> {
        let start = Start {
            id: random()?,
            count: 0,
            run: random()?,
        };
        Ok(Self {
            node,
            start,
            shards,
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

    fn encode(&self) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        out.extend(VERSION.to_le_bytes());
        out.extend(self.node.to_le_bytes());
        encode_start(&self.start, &mut out);
        out.extend((self.shards.len() as u16).to_le_bytes());
        for shard in &self.shards {
            out.extend(shard.0.to_le_bytes());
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
        if magic != MAGIC || u32::from_le_bytes(version) != VERSION {
            return Err("its format is not supported");
        }
        let file = Self::decode_content(&mut input);
        file.filter(|_| input.is_empty()).ok_or(damaged)
    }

    fn decode_content(input: &mut &[u8]) -> Option<Self> {
        let node = take_u16(input)?;
        let start = take_start(input)?;
        let shards = (0..take_u16(input)?).map(|_| take_u16(input).map(ShardId));
        let shards = shards.collect::<Option<_>>()?;
        let known = (0..take_u16(input)?).map(|_| Some((take_u16(input)?, take_start(input)?)));
        let known = known.collect::<Option<_>>()?;
        Some(Self {
            node,
            start,
            shards,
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

fn take_start(input: &mut &[u8]) -> Option<Start> {
    Some(Start {
        id: u128::from_le_bytes(take(input)?),
        count: u64::from_le_bytes(take(input)?),
        run: u128::from_le_bytes(take(input)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_damaged_file_is_noticed() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(NodeFile::read(dir.path()).unwrap(), None);
        let mut file = NodeFile::new(3, vec![ShardId(0), ShardId(700)]).unwrap();
        let other = NodeFile::new(4, Vec::new()).unwrap();
        file.known.insert(4, other.start);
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
