//! The file `NODE` in the directory of a node: which node it is, and which shards it has.
//!
//! ```text
//! magic "PONEGNOD", version u32, node u16, number of shards u16, each shard u16, CRC-32 of all that
//! ```

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::storage::sync_dir;
use crate::types::{Error, ShardId};

/// The file's name.
pub(crate) const NAME: &str = "NODE";

const MAGIC: [u8; 8] = *b"PONEGNOD";
const VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodeFile {
    pub node: u16,
    /// Every one of them must have a log in the same directory.
    pub shards: Vec<ShardId>,
}

fn path(dir: &Path) -> PathBuf {
    dir.join(NAME)
}

impl NodeFile {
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
        out.extend((self.shards.len() as u16).to_le_bytes());
        for shard in &self.shards {
            out.extend(shard.0.to_le_bytes());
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
        let (magic, rest) = bytes.split_first_chunk().ok_or(damaged)?;
        let (version, rest) = rest.split_first_chunk().ok_or(damaged)?;
        if *magic != MAGIC || u32::from_le_bytes(*version) != VERSION {
            return Err("its format is not supported");
        }
        let (numbers, []) = rest.as_chunks() else {
            return Err(damaged);
        };
        let mut numbers = numbers.iter().map(|n| u16::from_le_bytes(*n));
        let (node, count) = (numbers.next(), numbers.next());
        let shards: Vec<_> = numbers.map(ShardId).collect();
        if count != Some(shards.len() as u16) {
            return Err(damaged);
        }
        let node = node.ok_or(damaged)?;
        Ok(Self { node, shards })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_damaged_file_is_noticed() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(NodeFile::read(dir.path()).unwrap(), None);
        let file = NodeFile {
            node: 3,
            shards: vec![ShardId(0), ShardId(700)],
        };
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
}
