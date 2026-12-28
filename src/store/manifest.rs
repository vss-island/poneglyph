//! The file that says which runs make up a store, and which part of the log is in them.

use crate::log::{LogIdentity, LogPosition};
use crate::numbers::{Lsn, ShardCount, Time};
use crate::storage::{Directory, StorageError};
use crate::types::ShardId;

pub(super) const NAME: &str = "MANIFEST";
pub(super) const TEMPORARY_NAME: &str = "MANIFEST.tmp";
const MAGIC: [u8; 8] = *b"PONEGIDX";
/// Must change with anything in the store's files, including the keys and values. A store of another
/// version is thrown away and made again from the log.
const VERSION: u32 = 4;

/// What a run is, apart from its content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RunEntry {
    pub number: u64,
    pub level: u8,
    pub len: u64,
}

/// Everything that the shard knew after a frame of its log. The entries are in the runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Checkpoint {
    pub position: LogPosition,
    /// What the shard keeps outside of the store, in its own format.
    pub extra: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Manifest {
    pub checkpoint: Checkpoint,
    /// Oldest first.
    pub runs: Vec<RunEntry>,
}

pub(super) enum Loaded {
    Found(Manifest),
    /// There is no store, or one that only another version can read.
    Unusable,
}

fn damaged(detail: &str) -> StorageError {
    StorageError::CorruptStore {
        file: NAME.into(),
        detail: detail.into(),
    }
}

impl Manifest {
    pub fn load(
        directory: &dyn Directory,
        identity: &LogIdentity,
        names: &[String],
    ) -> Result<Loaded, StorageError> {
        if !names.iter().any(|n| n == NAME) {
            return Ok(Loaded::Unusable);
        }
        let file = directory.open(NAME)?;
        let mut bytes = vec![0; file.len()? as usize];
        file.read_exact_at(0, &mut bytes)?;
        let content = bytes.split_last_chunk::<4>();
        let content = content.filter(|(c, crc)| crc32fast::hash(c) == u32::from_le_bytes(**crc));
        let (mut input, _) = content.ok_or_else(|| damaged("its checksum is wrong"))?;
        if take(&mut input) != Some(MAGIC) {
            return Err(damaged("it is not the manifest of a store"));
        }
        if take(&mut input) != Some(VERSION.to_le_bytes()) {
            return Ok(Loaded::Unusable);
        }
        let (owner, manifest) =
            Self::decode(input).ok_or_else(|| damaged("its content can't be read"))?;
        if owner != *identity {
            return Err(damaged("it belongs to another shard or database"));
        }
        Ok(Loaded::Found(manifest))
    }

    /// Replaces the manifest at one moment. The files of its runs must be on disk already.
    pub fn save(
        &self,
        directory: &dyn Directory,
        identity: &LogIdentity,
    ) -> Result<(), StorageError> {
        let mut file = directory.create(TEMPORARY_NAME)?;
        file.append(&self.encode(identity))?;
        file.sync()?;
        directory.sync()?;
        directory.rename(TEMPORARY_NAME, NAME)?;
        directory.sync()?;
        Ok(())
    }

    fn encode(&self, identity: &LogIdentity) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(MAGIC);
        out.extend(VERSION.to_le_bytes());
        out.extend(identity.database.to_le_bytes());
        out.extend(identity.shard.0.to_le_bytes());
        out.extend(identity.shard_count.get().to_le_bytes());
        let position = &self.checkpoint.position;
        for n in [
            position.offset,
            position.last_frame,
            position.next_lsn.get(),
            position.last_at.get(),
        ] {
            out.extend(n.to_le_bytes());
        }
        out.extend(position.last_crc.to_le_bytes());
        out.extend((self.runs.len() as u32).to_le_bytes());
        for run in &self.runs {
            out.extend(run.number.to_le_bytes());
            out.push(run.level);
            out.extend(run.len.to_le_bytes());
        }
        out.extend(&self.checkpoint.extra);
        let crc = crc32fast::hash(&out);
        out.extend(crc.to_le_bytes());
        out
    }

    fn decode(mut input: &[u8]) -> Option<(LogIdentity, Self)> {
        let input = &mut input;
        let identity = LogIdentity {
            database: u128::from_le_bytes(take(input)?),
            shard: ShardId(u16::from_le_bytes(take(input)?)),
            shard_count: ShardCount::new(u16::from_le_bytes(take(input)?))?,
        };
        let position = LogPosition {
            offset: u64::from_le_bytes(take(input)?),
            last_frame: u64::from_le_bytes(take(input)?),
            next_lsn: Lsn::from_le_bytes(take(input)?),
            last_at: Time::from_le_bytes(take(input)?),
            last_crc: u32::from_le_bytes(take(input)?),
        };
        let mut runs = Vec::new();
        for _ in 0..u32::from_le_bytes(take(input)?) {
            runs.push(RunEntry {
                number: u64::from_le_bytes(take(input)?),
                level: u8::from_le_bytes(take(input)?),
                len: u64::from_le_bytes(take(input)?),
            });
        }
        let checkpoint = Checkpoint {
            position,
            extra: input.to_vec(),
        };
        Some((identity, Self { checkpoint, runs }))
    }
}

fn take<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = input.split_first_chunk::<N>()?;
    *input = rest;
    Some(*head)
}
