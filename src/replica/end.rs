//! Notes how far the log of a copy goes, so that the copy notices if a part of it gets lost.
//!
//! A copy tells the others which frames it has, and they count on that. A log that is damaged at the end
//! looks like one that a crash has torn, and one that was cut short looks like an older one. This tells
//! them apart: the file is written after a frame is on disk and before the others hear of it.
//!
//! It isn't synced, because that would double the time that each frame takes. So it survives if only the
//! program is killed, but after a power loss it can be some seconds old. Then a damaged last frame counts
//! as torn, as it almost certainly is. `docs/log-format.md` describes the file.

use std::io;

use super::vote::file_name;
use crate::log::LogIdentity;
use crate::numbers::Epoch;
use crate::record::take;
use crate::storage::{Directory, StoredFile};

const MAGIC: [u8; 8] = *b"PONEGEND";
const LEN: usize = 54;

/// The end of a log. The later one of two is that which a copy must have to win an election against the
/// other, so the order of the fields matters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct End {
    /// The term of the last frame.
    pub term: Epoch,
    pub frames: u64,
}

pub(super) struct EndFile {
    file: StoredFile,
    identity: LogIdentity,
    end: End,
    /// The byte where the log ends.
    offset: u64,
}

impl EndFile {
    /// Makes the file if it isn't there. If it can't be read, it counts as if it said nothing, because a
    /// power loss can do that.
    pub fn open(directory: &dyn Directory, identity: LogIdentity) -> io::Result<Self> {
        let name = file_name(identity.shard, "end");
        let mut found = None;
        if directory.list()?.contains(&name) {
            let file = directory.open(&name)?;
            let mut bytes = [0; LEN];
            if file.len()? == LEN as u64 {
                file.read_exact_at(0, &mut bytes)?;
                found = decode(&bytes, &identity).map(|(end, offset)| (file, end, offset));
            }
        }
        if let Some((file, end, offset)) = found {
            return Ok(Self {
                file,
                identity,
                end,
                offset,
            });
        }
        let end = End::default();
        let mut file = directory.create(&name)?;
        file.append(&encode(end, 0, &identity))?;
        file.sync()?;
        directory.sync()?;
        Ok(Self {
            file,
            identity,
            end,
            offset: 0,
        })
    }

    pub fn end(&self) -> End {
        self.end
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn set(&mut self, end: End, offset: u64) -> io::Result<()> {
        if (self.end, self.offset) != (end, offset) {
            (self.end, self.offset) = (end, offset);
            self.file.rewrite(0, &encode(end, offset, &self.identity))?;
        }
        Ok(())
    }

    /// Returns once it is on disk.
    pub fn set_now(&mut self, end: End, offset: u64) -> io::Result<()> {
        self.set(end, offset)?;
        self.file.sync()
    }
}

fn encode(end: End, offset: u64, identity: &LogIdentity) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    out.extend(identity.database.to_le_bytes());
    out.extend(identity.shard.0.to_le_bytes());
    out.extend(end.term.to_le_bytes());
    out.extend(end.frames.to_le_bytes());
    out.extend(offset.to_le_bytes());
    out.extend(crc32fast::hash(&out).to_le_bytes());
    out
}

fn decode(bytes: &[u8], identity: &LogIdentity) -> Option<(End, u64)> {
    let mut input = bytes.get(MAGIC.len() + 18..)?;
    let end = End {
        term: Epoch::from_le_bytes(take(&mut input)?),
        frames: u64::from_le_bytes(take(&mut input)?),
    };
    let offset = u64::from_le_bytes(take(&mut input)?);
    (encode(end, offset, identity) == bytes).then_some((end, offset))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::numbers::ShardCount;
    use crate::sim::MemDirectory;
    use crate::types::ShardId;

    const ID: LogIdentity = LogIdentity {
        database: 42,
        shard: ShardId(7),
        shard_count: ShardCount::new(9).unwrap(),
    };

    #[test]
    fn a_damaged_file_says_nothing() {
        let directory = MemDirectory::default();
        let open = |directory: &MemDirectory| {
            let file = EndFile::open(directory, ID).unwrap();
            (file.end(), file.offset())
        };
        assert_eq!(open(&directory), (End::default(), 0));
        let end = End {
            term: Epoch::new(3),
            frames: 9,
        };
        let mut file = EndFile::open(&directory, ID).unwrap();
        file.set_now(end, 1000).unwrap();
        assert_eq!(open(&directory), (end, 1000));
        directory.lose_power_with(1);
        assert_eq!(open(&directory), (end, 1000), "it was synced");

        let name = file_name(ID.shard, "end");
        let files = directory.contents();
        for at in 0..LEN {
            let mut damaged = files.clone();
            damaged.get_mut(&name).unwrap()[at] ^= 1;
            let directory = MemDirectory::with_contents(damaged);
            assert_eq!(open(&directory), (End::default(), 0), "byte {at}");
            let mut file = EndFile::open(&directory, ID).unwrap();
            file.set(end, 2000).unwrap();
            assert_eq!(open(&directory), (end, 2000));
        }
        for len in 0..LEN {
            let mut damaged = files.clone();
            damaged.get_mut(&name).unwrap().truncate(len);
            let directory = MemDirectory::with_contents(damaged);
            assert_eq!(open(&directory), (End::default(), 0), "{len} bytes");
        }
    }
}
