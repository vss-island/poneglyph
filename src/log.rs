//! One shard's append-only log.
//!
//! Records are grouped into frames, and each frame is synced before the next one is written. So a
//! crash can only damage the last frame, and nobody has been told about that frame yet. Recovery
//! drops a damaged last frame and refuses to open a log that is damaged anywhere else.

use std::io;

use crate::numbers::{Lsn, ShardCount, Time};
use crate::record::{Entry, Record};
use crate::storage::{Storage, StorageError};
use crate::types::ShardId;

const FILE_MAGIC: [u8; 8] = *b"PONEGLYF";
const FORMAT_VERSION: u32 = 2;
pub(crate) const FILE_HEADER_LEN: usize = 36;

const FRAME_MAGIC: [u8; 4] = *b"PGFR";
const FRAME_HEADER_LEN: usize = 40;
/// Everything in the frame header before its checksum.
const CRC_AT: usize = 36;
/// Also the limit for one record, because a record can't be split between frames.
pub(crate) const MAX_PAYLOAD: usize = 1 << 20;

/// The first epoch of a shard. It gets a higher one whenever it goes to another node.
pub(crate) const FIRST_EPOCH: u64 = 1;

const UNKNOWN_RECORD: &str = "it holds a record that this version doesn't know. If the database has the \
    built-in accounts and transfers of older versions, only those can read it. Nothing in it was changed";

/// Written once at the start of the file, so a log can't be opened as another shard's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LogIdentity {
    pub database: u128,
    pub shard: ShardId,
    pub shard_count: ShardCount,
}

impl LogIdentity {
    pub fn encode(&self) -> [u8; FILE_HEADER_LEN] {
        let mut h = [0; FILE_HEADER_LEN];
        h[0..8].copy_from_slice(&FILE_MAGIC);
        h[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        h[12..28].copy_from_slice(&self.database.to_le_bytes());
        h[28..30].copy_from_slice(&self.shard.0.to_le_bytes());
        h[30..32].copy_from_slice(&self.shard_count.get().to_le_bytes());
        let crc = crc32fast::hash(&h[..32]);
        h[32..].copy_from_slice(&crc.to_le_bytes());
        h
    }

    pub fn decode(h: &[u8; FILE_HEADER_LEN]) -> Result<Self, String> {
        if h[..8] != FILE_MAGIC {
            return Err("this is not a Poneglyph file".into());
        }
        if u32_at(h, 32) != crc32fast::hash(&h[..32]) {
            return Err("the file header is damaged".into());
        }
        let version = u32_at(h, 8);
        if version != FORMAT_VERSION {
            return Err(format!("format version {version} is not supported"));
        }
        Ok(Self {
            database: u128::from_le_bytes(h[12..28].try_into().unwrap()),
            shard: ShardId(u16::from_le_bytes([h[28], h[29]])),
            shard_count: ShardCount::new(u16::from_le_bytes([h[30], h[31]]))
                .ok_or("it is for a database without shards")?,
        })
    }
}

struct FrameHeader {
    payload_len: usize,
    epoch: u64,
    reserved: u16,
    shard: ShardId,
    first_lsn: Lsn,
    count: u32,
    prev_crc: u32,
    crc: u32,
}

impl FrameHeader {
    fn parse(h: &[u8]) -> Option<Self> {
        let payload_len = u32_at(h, 4) as usize;
        (h[..4] == FRAME_MAGIC && payload_len <= MAX_PAYLOAD).then(|| Self {
            payload_len,
            epoch: u64_at(h, 8),
            reserved: u16::from_le_bytes([h[34], h[35]]),
            first_lsn: Lsn::new(u64_at(h, 16)),
            count: u32_at(h, 24),
            prev_crc: u32_at(h, 28),
            shard: ShardId(u16::from_le_bytes([h[32], h[33]])),
            crc: u32_at(h, CRC_AT),
        })
    }
}

/// A place between two frames of a log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LogPosition {
    /// The byte where the next frame starts.
    pub offset: u64,
    /// The byte where the last frame starts, or 0 before the first frame.
    pub last_frame: u64,
    pub next_lsn: Lsn,
    /// Checksum of the last frame, or of the file header. Each frame stores its predecessor's, which
    /// chains them.
    pub last_crc: u32,
    /// Timestamp of the last record, or 0 for an empty log.
    pub last_at: Time,
}

impl LogPosition {
    /// Before the first frame of a log whose file header has this checksum.
    fn beginning(header_crc: u32) -> Self {
        Self {
            offset: FILE_HEADER_LEN as u64,
            last_frame: 0,
            next_lsn: Lsn::FIRST,
            last_crc: header_crc,
            last_at: Time::ZERO,
        }
    }
}

/// The first damaged frame of a log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Damage {
    /// The byte where it starts.
    pub offset: u64,
    /// The last frame after it that is intact, if there is one.
    pub last: Option<IntactFrame>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IntactFrame {
    pub epoch: u64,
    /// The byte where it ends.
    pub end: u64,
    /// How many frames there are at most up to this one.
    pub number: u64,
}

/// Takes in the records of a log while it is being opened.
pub(crate) trait Replay {
    fn record(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError>;

    /// Called after each frame.
    fn end_frame(&mut self, _position: LogPosition) -> Result<(), StorageError> {
        Ok(())
    }
}

/// Only checks a log.
pub(crate) struct Ignore;

impl Replay for Ignore {
    fn record(&mut self, _: Lsn, _: &Entry) -> Result<(), StorageError> {
        Ok(())
    }
}

#[cfg(test)]
impl<F: FnMut(Lsn, &Entry)> Replay for F {
    fn record(&mut self, lsn: Lsn, entry: &Entry) -> Result<(), StorageError> {
        self(lsn, entry);
        Ok(())
    }
}

/// Follows a log from frame to frame, and makes sure that each one belongs there.
pub(crate) struct Chain {
    database: u128,
    shard: ShardId,
    /// Checksum of the file header, which the first frame follows.
    header_crc: u32,
    position: LogPosition,
    /// That of the last frame, or 0 if that isn't known.
    epoch: u64,
}

pub(crate) struct Log<S> {
    storage: S,
    chain: Chain,
    /// Goes into new frames.
    epoch: u64,
}

impl Chain {
    /// Begins after `start`, or else with the first frame of the log.
    pub fn new(identity: &LogIdentity, start: Option<LogPosition>) -> Self {
        let header_crc = u32_at(&identity.encode(), 32);
        Self {
            database: identity.database,
            shard: identity.shard,
            header_crc,
            position: start.unwrap_or(LogPosition::beginning(header_crc)),
            epoch: 0,
        }
    }

    fn beginning(&self) -> LogPosition {
        LogPosition::beginning(self.header_crc)
    }

    pub fn position(&self) -> LogPosition {
        self.position
    }

    /// Hands the records of the next frame to `replay`, and returns the length of the frame. `bytes` is
    /// what follows in the log. `None` means that it doesn't have the whole frame yet.
    pub fn read(
        &mut self,
        bytes: &[u8],
        replay: &mut impl Replay,
    ) -> Result<Option<usize>, StorageError> {
        if bytes.len() < FRAME_HEADER_LEN {
            return Ok(None);
        }
        let damaged = || {
            let offset = self.position.offset;
            StorageError::Corrupt(format!("the frame at byte {offset} is damaged"))
        };
        let header = FrameHeader::parse(bytes).ok_or_else(damaged)?;
        let Some(frame) = bytes.get(..FRAME_HEADER_LEN + header.payload_len) else {
            return Ok(None);
        };
        if self.frame_crc(frame) != header.crc {
            return Err(damaged());
        }
        self.replay_frame(&header, frame, replay)?;
        Ok(Some(frame.len()))
    }

    fn replay_frame(
        &mut self,
        header: &FrameHeader,
        frame: &[u8],
        replay: &mut impl Replay,
    ) -> Result<(), StorageError> {
        let offset = self.position.offset;
        let corrupt =
            |what: String| StorageError::Corrupt(format!("frame at byte {offset}: {what}"));
        if header.epoch < FIRST_EPOCH || header.reserved != 0 || header.count == 0 {
            return Err(corrupt("its header has unsupported values".into()));
        }
        if header.shard != self.shard {
            return Err(corrupt("it belongs to another shard".into()));
        }
        if header.epoch < self.epoch {
            return Err(corrupt("its epoch goes back".into()));
        }
        let mut position = self.position;
        if header.prev_crc != position.last_crc || header.first_lsn != position.next_lsn {
            return Err(corrupt("it does not follow the frame before it".into()));
        }
        let mut payload = &frame[FRAME_HEADER_LEN..];
        for _ in 0..header.count {
            let entry =
                Entry::decode(&mut payload).ok_or_else(|| corrupt(UNKNOWN_RECORD.into()))?;
            if entry.at <= position.last_at {
                return Err(corrupt("its timestamps go back".into()));
            }
            position.last_at = entry.at;
            let lsn = position.next_lsn;
            replay.record(lsn, &entry).map_err(|e| match e {
                StorageError::Corrupt(e) => corrupt(format!("record {lsn}: {e}")),
                e => e,
            })?;
            position.next_lsn = lsn.after(1);
        }
        if !payload.is_empty() {
            return Err(corrupt("it has extra bytes".into()));
        }
        self.position = LogPosition {
            offset: offset + frame.len() as u64,
            last_frame: offset,
            last_crc: header.crc,
            ..position
        };
        self.epoch = header.epoch;
        Ok(())
    }

    /// Covers the frame except for the checksum field itself, preceded by the database id.
    ///
    /// The id is random and never shown to clients. Without it, a client could hide a complete
    /// frame inside the fields of a row, and recovery would mistake it for real history.
    fn frame_crc(&self, frame: &[u8]) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&self.database.to_le_bytes());
        hasher.update(&frame[..CRC_AT]);
        hasher.update(&frame[FRAME_HEADER_LEN..]);
        hasher.finalize()
    }
}

impl<S: Storage> Log<S> {
    pub fn create(storage: &mut S, identity: &LogIdentity) -> io::Result<()> {
        storage.append(&identity.encode())?;
        storage.sync()
    }

    /// Hands every record after `start` to `replay` in order, and drops a torn last frame. Without
    /// `start`, that is the whole log. What comes before `start` is not checked, except for its last
    /// frame, which shows that the position belongs to this log.
    pub fn open(
        mut storage: S,
        expected: &LogIdentity,
        start: Option<LogPosition>,
        replay: &mut impl Replay,
    ) -> Result<Self, StorageError> {
        let len = storage.len()?;
        if len < FILE_HEADER_LEN as u64 {
            return Err(StorageError::Corrupt("the file header is missing".into()));
        }
        let mut header = [0; FILE_HEADER_LEN];
        storage.read_exact_at(0, &mut header)?;
        let identity = LogIdentity::decode(&header).map_err(StorageError::Corrupt)?;
        if identity != *expected {
            return Err(StorageError::Corrupt(format!(
                "the log belongs to {identity:?}, not {expected:?}"
            )));
        }

        // A killed process can leave changes that were never synced. Sync before relying on them, or
        // a later power loss could take back something this run has already reported.
        storage.sync()?;

        let beginning = Chain::new(&identity, None).position;
        let chain = Chain::new(&identity, start);
        let mut log = Self {
            storage,
            chain,
            epoch: FIRST_EPOCH,
        };
        let mut frame = Vec::new();
        if log.chain.position != beginning {
            let LogPosition {
                offset, last_frame, ..
            } = log.chain.position;
            let last = if offset <= len {
                log.read_frame(last_frame, offset, &mut frame)?
            } else {
                None
            };
            let last = last.filter(|header| header.crc == log.chain.position.last_crc);
            let last = last.ok_or_else(|| {
                StorageError::Corrupt(format!(
                    "it doesn't have the frame at byte {last_frame} that the store was made from"
                ))
            })?;
            log.chain.epoch = last.epoch;
        }
        while log.chain.position.offset < len {
            let offset = log.chain.position.offset;
            let Some(header) = log.read_frame(offset, len, &mut frame)? else {
                log.drop_torn_frame(offset, len)?;
                break;
            };
            if offset + frame.len() as u64 == len {
                // If writing this frame failed and the process was killed before it could cut the
                // frame off, the operating system may believe that there is nothing left to write.
                // This makes it write the frame again, which helps on XFS and Btrfs. ext4 may still
                // lose it (see `docs/log-format.md`).
                log.storage.rewrite(offset, &frame)?;
                log.storage.sync()?;
            }
            log.chain.replay_frame(&header, &frame, replay)?;
            replay.end_frame(log.chain.position)?;
        }
        log.epoch = log.chain.epoch.max(FIRST_EPOCH);
        Ok(log)
    }

    /// Sets the epoch of new frames. There must not be a later one in the log, because then another
    /// node has had the shard since.
    pub fn set_epoch(&mut self, epoch: u64) -> Result<(), StorageError> {
        if epoch < self.epoch {
            return Err(StorageError::Corrupt(format!(
                "it goes on to epoch {}, but this node has the shard with epoch {epoch}",
                self.epoch
            )));
        }
        self.epoch = epoch;
        Ok(())
    }

    /// Finds the first frame that isn't as it was written, or `None` if all are. Doesn't look at the records,
    /// so those of a newer version don't count as damage.
    pub fn find_damage(storage: S, identity: &LogIdentity) -> Result<Option<Damage>, StorageError> {
        let len = storage.len()?;
        let mut header = [0; FILE_HEADER_LEN];
        if len < FILE_HEADER_LEN as u64 {
            return Err(StorageError::Corrupt("the file header is missing".into()));
        }
        storage.read_exact_at(0, &mut header)?;
        if header != identity.encode() {
            let detail = "the file header is not that of this shard's log";
            return Err(StorageError::Corrupt(detail.into()));
        }
        let mut log = Self {
            storage,
            chain: Chain::new(identity, None),
            epoch: FIRST_EPOCH,
        };
        let (mut frame, mut frames) = (Vec::new(), 0);
        while log.chain.position.offset < len {
            let LogPosition {
                offset,
                next_lsn,
                last_crc,
                ..
            } = log.chain.position;
            let header = log.read_frame(offset, len, &mut frame)?;
            let header = header.filter(|h| {
                h.shard == identity.shard
                    && (h.first_lsn, h.prev_crc) == (next_lsn, last_crc)
                    && h.epoch >= log.chain.epoch
            });
            let Some(header) = header else {
                let last = log.last_intact_frame(offset, len)?;
                return Ok(Some(Damage {
                    offset,
                    // Each lost frame had at least one record.
                    last: last.map(|(header, end)| IntactFrame {
                        epoch: header.epoch,
                        end,
                        number: frames + 1 + header.first_lsn.get().saturating_sub(next_lsn.get()),
                    }),
                }));
            };
            frames += 1;
            log.chain.epoch = header.epoch;
            log.chain.position = LogPosition {
                offset: offset + frame.len() as u64,
                next_lsn: next_lsn.after(header.count as usize),
                last_crc: header.crc,
                ..log.chain.position
            };
        }
        Ok(None)
    }

    /// Looks for frames from a byte on, where one may start anywhere. Returns the last one, and where it
    /// ends.
    fn last_intact_frame(&self, from: u64, len: u64) -> io::Result<Option<(FrameHeader, u64)>> {
        let (mut last, mut frame, mut window) = (None, Vec::new(), Vec::new());
        let mut offset = from;
        while offset + (FRAME_HEADER_LEN as u64) <= len {
            if let Some(header) = self.read_frame(offset, len, &mut frame)?
                && header.shard == self.chain.shard
            {
                offset += frame.len() as u64;
                last = Some((header, offset));
                continue;
            }
            offset += 1;
            window.resize((len - offset).min(1 << 16) as usize, 0);
            self.storage.read_exact_at(offset, &mut window)?;
            let mut places = window.windows(FRAME_MAGIC.len());
            let next = places.position(|bytes| bytes == FRAME_MAGIC);
            // The last bytes may be the beginning of one.
            offset +=
                next.unwrap_or(window.len().saturating_sub(FRAME_MAGIC.len() - 1).max(1)) as u64;
        }
        Ok(last)
    }

    /// Reads the frame at `offset` into `frame`, or returns `None` if it is not intact.
    fn read_frame(
        &self,
        offset: u64,
        len: u64,
        frame: &mut Vec<u8>,
    ) -> io::Result<Option<FrameHeader>> {
        let available = len - offset;
        if available < FRAME_HEADER_LEN as u64 {
            return Ok(None);
        }
        frame.resize(FRAME_HEADER_LEN, 0);
        self.storage.read_exact_at(offset, frame)?;
        let Some(header) = FrameHeader::parse(frame) else {
            return Ok(None);
        };
        let total = FRAME_HEADER_LEN + header.payload_len;
        if available < total as u64 {
            return Ok(None);
        }
        frame.resize(total, 0);
        self.storage.read_exact_at(
            offset + FRAME_HEADER_LEN as u64,
            &mut frame[FRAME_HEADER_LEN..],
        )?;
        Ok((self.chain.frame_crc(frame) == header.crc).then_some(header))
    }

    /// Cuts off a damaged frame at `offset`, unless something after it shows that it was not the
    /// last one. In that case it had been synced, so cutting it would lose real history.
    fn drop_torn_frame(&mut self, offset: u64, len: u64) -> Result<(), StorageError> {
        let tail_len = len - offset;
        let corrupt = || StorageError::Corrupt(format!("the frame at byte {offset} is damaged"));
        if tail_len > (FRAME_HEADER_LEN + MAX_PAYLOAD) as u64 {
            return Err(corrupt());
        }
        let mut tail = vec![0; tail_len as usize];
        self.storage.read_exact_at(offset, &mut tail)?;
        for start in 1..tail.len() {
            let rest = &tail[start..];
            if rest.len() < FRAME_HEADER_LEN {
                break;
            }
            if let Some(header) = FrameHeader::parse(rest)
                && let Some(frame) = rest.get(..FRAME_HEADER_LEN + header.payload_len)
                && self.chain.frame_crc(frame) == header.crc
                && header.shard == self.chain.shard
                && header.first_lsn > self.chain.position.next_lsn
                && header.count > 0
            {
                return Err(corrupt());
            }
        }
        self.storage.truncate(offset)?;
        self.storage.sync()?;
        Ok(())
    }

    pub fn position(&self) -> LogPosition {
        self.chain.position
    }

    /// Goes on at the end of a log without reading it. `storage` gets only what is new.
    pub fn continue_at(
        storage: S,
        identity: &LogIdentity,
        position: LogPosition,
        epoch: u64,
    ) -> Self {
        let mut chain = Chain::new(identity, Some(position));
        chain.epoch = epoch;
        Self {
            storage,
            chain,
            epoch,
        }
    }

    pub fn storage_mut(&mut self) -> &mut S {
        &mut self.storage
    }

    /// The length and epoch of the frame that starts at this byte. Doesn't check the frame.
    pub fn frame_at(&self, offset: u64) -> Result<(u64, u64), StorageError> {
        let mut header = [0; FRAME_HEADER_LEN];
        self.storage.read_exact_at(offset, &mut header)?;
        let header = FrameHeader::parse(&header).ok_or_else(|| self.damaged(offset))?;
        let len = FRAME_HEADER_LEN + header.payload_len;
        Ok((len as u64, header.epoch))
    }

    /// The bytes of the frame that starts at this byte.
    pub fn frame(&self, offset: u64) -> Result<Vec<u8>, StorageError> {
        let mut frame = Vec::new();
        let header = self.read_frame(offset, self.chain.position.offset, &mut frame)?;
        header.ok_or_else(|| self.damaged(offset))?;
        Ok(frame)
    }

    fn damaged(&self, offset: u64) -> StorageError {
        StorageError::Corrupt(format!("the frame at byte {offset} is damaged"))
    }

    /// Adds a frame that another copy of this log has, if it belongs here.
    pub fn append_frame(
        &mut self,
        frame: &[u8],
        replay: &mut impl Replay,
    ) -> Result<(), StorageError> {
        let end = self.chain.position.offset;
        if self.chain.read(frame, replay)? != Some(frame.len()) {
            return Err(StorageError::Corrupt("a new frame isn't whole".into()));
        }
        self.epoch = self.chain.epoch;
        Ok(self.write(end, frame)?)
    }

    /// The frame that begins the time of a leader. All copies make the same one.
    pub fn leader_frame(&self, epoch: u64) -> Vec<u8> {
        let at = self.chain.position.last_at.next();
        let record = Record::Leader;
        self.encode_frame(&[Entry { at, record }], epoch).0
    }

    /// Cuts off everything after the frame that starts at `last_frame`, or all frames.
    pub fn cut(&mut self, last_frame: Option<u64>) -> Result<(), StorageError> {
        let mut chain = Chain {
            position: self.chain.beginning(),
            epoch: 0,
            ..self.chain
        };
        if let Some(offset) = last_frame {
            let frame = self.frame(offset)?;
            let header = FrameHeader::parse(&frame).expect("it was checked");
            chain.position = LogPosition {
                offset,
                next_lsn: header.first_lsn,
                last_crc: header.prev_crc,
                ..chain.position
            };
            chain.replay_frame(&header, &frame, &mut Ignore)?;
        }
        self.storage.truncate(chain.position.offset)?;
        self.storage.sync()?;
        self.epoch = chain.epoch.max(FIRST_EPOCH);
        self.chain = chain;
        Ok(())
    }

    /// Writes the records and returns once they are on disk.
    ///
    /// After an error the log must not be used again: the operating system may have dropped the
    /// data, so a second sync that succeeds would prove nothing. That is also true for the next
    /// process that opens the log, so the frame is cut off. Nobody was told about its records.
    pub fn append(&mut self, entries: &[Entry]) -> io::Result<()> {
        let mut rest = entries;
        while !rest.is_empty() {
            let (frame, count) = self.encode_frame(rest, self.epoch);
            let chunk;
            (chunk, rest) = rest.split_at(count);
            self.write(self.chain.position.offset, &frame)?;
            let LogPosition {
                offset, next_lsn, ..
            } = self.chain.position;
            self.chain.position = LogPosition {
                offset: offset + frame.len() as u64,
                last_frame: offset,
                next_lsn: next_lsn.after(chunk.len()),
                last_crc: u32_at(&frame, CRC_AT),
                last_at: chunk.last().expect("it is not empty").at,
            };
            self.chain.epoch = self.epoch;
        }
        Ok(())
    }

    /// Writes a frame at `end`, which is the end of the log.
    fn write(&mut self, end: u64, frame: &[u8]) -> io::Result<()> {
        let written = self.storage.append(frame);
        written.and_then(|()| self.storage.sync()).inspect_err(|_| {
            // If this fails too, there is nothing left to try. The first error says more.
            let _ = self.storage.truncate(end);
        })
    }

    /// Puts as many entries as fit into one frame, and returns how many these are.
    fn encode_frame(&self, entries: &[Entry], epoch: u64) -> (Vec<u8>, usize) {
        let mut frame = vec![0; FRAME_HEADER_LEN];
        let mut count = 0;
        for entry in entries {
            let before = frame.len();
            entry.encode(&mut frame);
            if frame.len() - FRAME_HEADER_LEN > MAX_PAYLOAD {
                frame.truncate(before);
                break;
            }
            count += 1;
        }
        assert!(count > 0, "a record is larger than a frame");
        let payload_len = (frame.len() - FRAME_HEADER_LEN) as u32;
        frame[0..4].copy_from_slice(&FRAME_MAGIC);
        frame[4..8].copy_from_slice(&payload_len.to_le_bytes());
        frame[8..16].copy_from_slice(&epoch.to_le_bytes());
        frame[16..24].copy_from_slice(&self.chain.position.next_lsn.to_le_bytes());
        frame[24..28].copy_from_slice(&(count as u32).to_le_bytes());
        frame[28..32].copy_from_slice(&self.chain.position.last_crc.to_le_bytes());
        // Names the owner of the frame, so that shards can share one log later.
        frame[32..34].copy_from_slice(&self.chain.shard.0.to_le_bytes());
        let crc = self.chain.frame_crc(&frame);
        frame[CRC_AT..FRAME_HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
        (frame, count)
    }
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::numbers::{AttemptNumber, RowPlace, TableNumber};
    use crate::record::LoggedWrite;
    use crate::sim::MemDisk;
    use crate::types::RowKey;

    const ID: LogIdentity = LogIdentity {
        database: 42,
        shard: ShardId(1),
        shard_count: ShardCount::new(4).unwrap(),
    };

    fn ignore(_: Lsn, _: &Entry) {}

    fn entry(n: u64) -> Entry {
        Entry {
            at: Time::new(n),
            record: Record::Aborted {
                hold: AttemptNumber::new(n),
            },
        }
    }

    fn insert_row(value: impl Into<Arc<[u8]>>) -> LoggedWrite {
        let key = RowKey {
            table: TableNumber::new(0),
            place: RowPlace::new(0),
            key: [1].into(),
        };
        let value = value.into();
        LoggedWrite::InsertRow { key, value }
    }

    fn open(bytes: Vec<u8>) -> Result<(Vec<Entry>, MemDisk), StorageError> {
        let disk = MemDisk::with_bytes(bytes);
        let mut seen = Vec::new();
        Log::open(disk.clone(), &ID, None, &mut |_, r: &Entry| {
            seen.push(r.clone());
        })?;
        Ok((seen, disk))
    }

    /// Three frames of one record each, and the offset where each frame ends.
    fn sample() -> (Vec<u8>, Vec<usize>) {
        let mut disk = MemDisk::default();
        Log::create(&mut disk, &ID).unwrap();
        let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
        let mut ends = vec![disk.bytes().len()];
        for hold in 1..=3 {
            log.append(&[entry(hold)]).unwrap();
            ends.push(disk.bytes().len());
        }
        (disk.bytes(), ends)
    }

    #[test]
    fn a_log_cut_at_any_byte_keeps_every_complete_frame() {
        let (bytes, ends) = sample();
        for cut in ends[0]..=bytes.len() {
            let complete = ends.iter().filter(|e| **e <= cut).count() - 1;
            let (seen, disk) = open(bytes[..cut].to_vec()).unwrap();
            assert_eq!(seen.len(), complete, "cut at {cut}");
            assert_eq!(disk.bytes().len(), ends[complete]);
        }
    }

    #[test]
    fn appending_works_after_a_torn_frame_is_dropped() {
        let (bytes, _) = sample();
        let disk = MemDisk::with_bytes(bytes[..bytes.len() - 1].to_vec());
        let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
        log.append(&[entry(77)]).unwrap();
        let (seen, _) = open(disk.bytes()).unwrap();
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[2], entry(77));
    }

    #[test]
    fn a_change_to_any_byte_of_synced_history_is_refused() {
        let (bytes, ends) = sample();
        for at in 0..ends[2] {
            let mut edited = bytes.clone();
            edited[at] ^= 0x10;
            let result = open(edited);
            assert!(matches!(result, Err(StorageError::Corrupt(_))), "byte {at}");
        }
    }

    #[test]
    fn damage_is_found_where_it_begins() {
        let (bytes, ends) = sample();
        let find = |bytes: &[u8]| Log::find_damage(MemDisk::with_bytes(bytes.to_vec()), &ID);
        assert_eq!(find(&bytes).unwrap(), None);
        for at in 0..bytes.len() {
            let mut edited = bytes.clone();
            edited[at] ^= 0x10;
            let Some(frame) = ends.iter().rposition(|end| *end <= at) else {
                assert!(matches!(find(&edited), Err(StorageError::Corrupt(_))));
                continue;
            };
            let damage = find(&edited).unwrap().unwrap();
            let last = IntactFrame {
                epoch: FIRST_EPOCH,
                end: ends[3] as u64,
                number: 3,
            };
            assert_eq!(damage.offset, ends[frame] as u64, "byte {at}");
            assert_eq!(damage.last, (frame < 2).then_some(last), "byte {at}");
        }
        // Only the end is missing.
        for cut in ends[2] + 1..bytes.len() {
            let damage = find(&bytes[..cut]).unwrap().unwrap();
            assert_eq!((damage.offset, damage.last), (ends[2] as u64, None));
        }
        // All frames are intact, but one is missing.
        let mut shorter = bytes.clone();
        shorter.drain(ends[1]..ends[2]);
        let damage = find(&shorter).unwrap().unwrap();
        assert_eq!(damage.offset, ends[1] as u64);
        assert_eq!(damage.last.unwrap().number, 3);
    }

    #[test]
    fn removing_a_frame_from_the_middle_is_refused() {
        let (mut bytes, ends) = sample();
        bytes.drain(ends[1]..ends[2]);
        assert!(matches!(open(bytes), Err(StorageError::Corrupt(_))));
    }

    #[test]
    fn another_shards_log_is_refused() {
        let (bytes, _) = sample();
        let other = LogIdentity {
            shard: ShardId(2),
            ..ID
        };
        let result = Log::open(MemDisk::with_bytes(bytes), &other, None, &mut ignore);
        assert!(matches!(result, Err(StorageError::Corrupt(_))));
    }

    #[test]
    fn large_batches_are_split_into_frames() {
        let write = insert_row([7; 45]);
        let entry = |at, writes| Entry {
            at,
            record: Record::Applied {
                writes: vec![write.clone(); writes],
            },
        };
        // Many small records, then some that need most of a frame each.
        let entries: Vec<_> = (1..=20_000)
            .map(|at| entry(Time::new(at), 1))
            .chain((20_001..=20_003).map(|at| entry(Time::new(at), 10_000)))
            .collect();
        let mut disk = MemDisk::default();
        Log::create(&mut disk, &ID).unwrap();
        let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
        log.append(&entries).unwrap();
        assert!(open(disk.bytes()).unwrap().0 == entries);
    }

    /// Rewrites a header field of the last frame and fixes its checksum.
    fn with_last_header(at: usize, value: &[u8]) -> Vec<u8> {
        let (mut bytes, ends) = sample();
        let start = ends[2];
        bytes[start + at..start + at + value.len()].copy_from_slice(value);
        let log = Log::open(MemDisk::with_bytes(sample().0), &ID, None, &mut ignore).unwrap();
        let crc = log.chain.frame_crc(&bytes[start..]);
        bytes[start + CRC_AT..start + FRAME_HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
        bytes
    }

    /// Older versions had accounts and transfers, which were writes of type 1 and 2.
    #[test]
    fn a_log_with_transfers_is_refused_with_the_reason() {
        let entry = |writes| Entry {
            at: Time::new(1),
            record: Record::Applied { writes },
        };
        let mut before_writes = Vec::new();
        entry(Vec::new()).encode(&mut before_writes);
        let mut disk = MemDisk::default();
        Log::create(&mut disk, &ID).unwrap();
        let start = disk.bytes().len();
        let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
        log.append(&[entry(vec![insert_row([7; 64])])]).unwrap();
        for kind in [1, 2] {
            let mut bytes = disk.bytes();
            bytes[start + FRAME_HEADER_LEN + before_writes.len()] = kind;
            let crc = log.chain.frame_crc(&bytes[start..]);
            bytes[start + CRC_AT..start + FRAME_HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
            let error = open(bytes).err().unwrap().to_string();
            assert!(error.contains("accounts and transfers"), "{error}");
        }
    }

    /// An intact frame from a future version must be refused, not cut off as torn.
    #[test]
    fn unsupported_header_values_are_refused() {
        assert!(open(with_last_header(8, &FIRST_EPOCH.to_le_bytes())).is_ok());
        for bytes in [
            with_last_header(8, &0u64.to_le_bytes()),
            with_last_header(24, &0u32.to_le_bytes()),
            with_last_header(34, &1u16.to_le_bytes()),
        ] {
            assert!(matches!(open(bytes), Err(StorageError::Corrupt(_))));
        }
    }

    #[test]
    fn a_log_for_no_shards_is_refused() {
        let mut header = ID.encode();
        header[30..32].fill(0);
        let crc = crc32fast::hash(&header[..32]);
        header[32..].copy_from_slice(&crc.to_le_bytes());
        let error = LogIdentity::decode(&header).unwrap_err();
        assert!(error.contains("without shards"), "{error}");
    }

    #[test]
    fn epochs_never_go_back() {
        let disk = MemDisk::default();
        Log::create(&mut disk.clone(), &ID).unwrap();
        let mut positions = Vec::new();
        for epoch in [1, 1, 3] {
            // Opened from different places, because the store has the first frames later.
            let start = positions.last().copied();
            let mut log = Log::open(disk.clone(), &ID, start, &mut ignore).unwrap();
            log.set_epoch(epoch).unwrap();
            log.append(&[entry(1 + positions.len() as u64)]).unwrap();
            positions.push(log.position());
        }
        for start in [None, Some(positions[1]), Some(positions[2])] {
            let mut log = Log::open(disk.clone(), &ID, start, &mut ignore).unwrap();
            assert!(log.set_epoch(2).is_err());
            // Without a new one, it goes on with the last.
            assert_eq!(log.epoch, 3);
        }

        // A frame of an older epoch behind the others. `Log` doesn't write one.
        let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
        log.epoch = 2;
        log.append(&[entry(9)]).unwrap();
        for start in [None, Some(positions[2])] {
            let bytes = MemDisk::with_bytes(disk.bytes());
            let result = Log::open(bytes, &ID, start, &mut ignore);
            assert!(matches!(result, Err(StorageError::Corrupt(_))));
        }
    }

    /// A client chooses what is in a row, which can be a whole frame.
    #[test]
    fn a_frame_hidden_in_a_row_is_not_mistaken_for_history() {
        let mut payload = Vec::new();
        entry(1).encode(&mut payload);
        for payload in [Vec::new(), payload] {
            let mut fake = vec![0; FRAME_HEADER_LEN];
            fake[0..4].copy_from_slice(&FRAME_MAGIC);
            fake[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
            fake[8..16].copy_from_slice(&FIRST_EPOCH.to_le_bytes());
            fake[16..24].copy_from_slice(&1_000u64.to_le_bytes());
            fake[24..28].copy_from_slice(&u32::from(!payload.is_empty()).to_le_bytes());
            fake[32..34].copy_from_slice(&ID.shard.0.to_le_bytes());
            fake.extend(&payload);
            // The best a client can do, because it doesn't know the database id.
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&fake[..CRC_AT]);
            hasher.update(&fake[FRAME_HEADER_LEN..]);
            fake[CRC_AT..FRAME_HEADER_LEN].copy_from_slice(&hasher.finalize().to_le_bytes());
            let (bytes, _) = sample();
            let disk = MemDisk::with_bytes(bytes);
            let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
            let record = Record::Applied {
                writes: vec![insert_row(&*fake)],
            };
            log.append(&[
                Entry {
                    at: Time::new(9),
                    record,
                },
                entry(10),
            ])
            .unwrap();
            let mut torn = disk.bytes();
            assert!(torn.windows(fake.len()).any(|w| w == fake));
            torn.pop();
            assert_eq!(open(torn).unwrap().0.len(), 3);
        }
    }
}
