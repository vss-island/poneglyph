//! One shard's append-only log.
//!
//! Records are grouped into frames, and each frame is synced before the next one is written. So a
//! crash can only damage the last frame, and nobody has been told about that frame yet. Recovery
//! drops a damaged last frame and refuses to open a log that is damaged anywhere else.

use std::io;

use crate::numbers::{Epoch, Lsn, ShardCount, Time};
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
/// The limit for one record, because a record can't be split between frames. While a shard writes one of this size, others
/// wait for it, and so do the heartbeats to its copies.
pub(crate) const MAX_PAYLOAD: usize = if cfg!(test) { 1 << 20 } else { 32 << 20 };
/// How long a frame with several records gets at most.
pub(crate) const USUAL_PAYLOAD: usize = if cfg!(test) { 64 << 10 } else { 1 << 20 };

/// Follows the records in a frame that is longer than [`USUAL_PAYLOAD`]. Older versions take such a frame for a torn one, and
/// would cut it off if so many zeros were at its end that what is before them could be a frame that they know.
const LARGE_END: u8 = 1;

const MAX_FRAME: u64 = (FRAME_HEADER_LEN + MAX_PAYLOAD) as u64;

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
    epoch: Epoch,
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
            epoch: Epoch::new(u64_at(h, 8)),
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
    pub epoch: Epoch,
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
    epoch: Epoch,
}

pub(crate) struct Log<S> {
    storage: S,
    chain: Chain,
    /// Goes into new frames.
    epoch: Epoch,
    /// `None` if the file ends with the log.
    room: Option<Room>,
}

/// Space at the end of a log's file, see [`Log::reserve_ahead`].
struct Room {
    /// Where it ends.
    end: u64,
    /// How much is reserved at once.
    step: u64,
}

/// How much space a log reserves at most at once.
pub(crate) const RESERVE: u64 = 1 << 20;

impl Chain {
    /// Begins after `start`, or else with the first frame of the log.
    pub fn new(identity: &LogIdentity, start: Option<LogPosition>) -> Self {
        let header_crc = u32_at(&identity.encode(), 32);
        Self {
            database: identity.database,
            shard: identity.shard,
            header_crc,
            position: start.unwrap_or(LogPosition::beginning(header_crc)),
            epoch: Epoch::ZERO,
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
        if header.epoch < Epoch::FIRST || header.reserved != 0 || header.count == 0 {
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
        let is_large = header.payload_len > USUAL_PAYLOAD;
        let end: &[u8] = if is_large { &[LARGE_END] } else { &[] };
        if payload != end {
            return Err(corrupt(
                "it has other bytes at its end than it should".into(),
            ));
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
        let mut hasher = self.begin_crc(frame);
        hasher.update(&frame[FRAME_HEADER_LEN..]);
        hasher.finalize()
    }

    /// The header of the frame of this shard that starts at this byte, if there is one and it is intact.
    ///
    /// The rows of a client can have many places that look like a header, and each can claim to have a lot behind it. So
    /// this doesn't go through all of that each time. `sums` must be the same for all places in `bytes`.
    fn intact_frame<'a>(
        &self,
        bytes: &'a [u8],
        start: usize,
        sums: &mut Option<Sums<'a>>,
    ) -> Option<FrameHeader> {
        let rest = &bytes[start..];
        if rest.len() < FRAME_HEADER_LEN {
            return None;
        }
        let header = FrameHeader::parse(rest).filter(|header| header.shard == self.shard)?;
        let frame = rest.get(..FRAME_HEADER_LEN + header.payload_len)?;
        let sums = sums.get_or_insert_with(|| Sums::new(bytes));
        let mut hasher = self.begin_crc(frame);
        hasher.combine(&sums.of(start + FRAME_HEADER_LEN..start + frame.len()));
        (hasher.finalize() == header.crc).then_some(header)
    }

    /// What comes before the payload.
    fn begin_crc(&self, frame: &[u8]) -> crc32fast::Hasher {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&self.database.to_le_bytes());
        hasher.update(&frame[..CRC_AT]);
        hasher
    }
}

/// Gives the checksum of any part of some bytes without going through all of it.
struct Sums<'a> {
    bytes: &'a [u8],
    /// The checksums of what comes before every [`Sums::STEP`]th byte.
    before: Vec<u32>,
}

impl<'a> Sums<'a> {
    const STEP: usize = 1 << 10;

    fn new(bytes: &'a [u8]) -> Self {
        let mut hasher = crc32fast::Hasher::new();
        let before = bytes.chunks(Self::STEP).map(|chunk| {
            let before = hasher.clone().finalize();
            hasher.update(chunk);
            before
        });
        let before = before.collect();
        Self { bytes, before }
    }

    /// That of everything before a byte.
    fn before(&self, end: usize) -> u32 {
        let step = end.saturating_sub(1) / Self::STEP;
        let start = step * Self::STEP;
        let mut hasher = crc32fast::Hasher::new_with_initial(self.before[step]);
        hasher.update(&self.bytes[start..end]);
        hasher.finalize()
    }

    fn of(&self, part: std::ops::Range<usize>) -> crc32fast::Hasher {
        let len = part.len() as u64;
        // The checksum of two parts together is that of the first, moved by the length of the second, XOR that of the
        // second.
        let mut moved = crc32fast::Hasher::new_with_initial(self.before(part.start));
        moved.combine(&crc32fast::Hasher::new_with_initial_len(0, len));
        let sum = self.before(part.end) ^ moved.finalize();
        crc32fast::Hasher::new_with_initial_len(sum, len)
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
            epoch: Epoch::FIRST,
            room: None,
        };
        let end = log.end_of_data(len)?;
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
                log.drop_torn_frame(offset, end, len)?;
                break;
            };
            if offset + frame.len() as u64 >= end {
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
        log.epoch = log.chain.epoch.max(Epoch::FIRST);
        Ok(log)
    }

    /// Sets the epoch of new frames. There must not be a later one in the log, because then another
    /// node has had the shard since.
    pub fn set_epoch(&mut self, epoch: Epoch) -> Result<(), StorageError> {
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
            epoch: Epoch::FIRST,
            room: None,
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
        let (mut last, mut offset) = (None, from);
        while offset + (FRAME_HEADER_LEN as u64) <= len {
            // Every frame that begins in the first half is there as a whole.
            let mut bytes = vec![0; (len - offset).min(2 * MAX_FRAME) as usize];
            self.storage.read_exact_at(offset, &mut bytes)?;
            let is_rest = offset + bytes.len() as u64 == len;
            let until = if is_rest {
                bytes.len()
            } else {
                MAX_FRAME as usize
            };
            let mut sums = None;
            let mut at = 0;
            while at < until {
                if let Some(header) = self.chain.intact_frame(&bytes, at, &mut sums) {
                    at += FRAME_HEADER_LEN + header.payload_len;
                    last = Some((header, offset + at as u64));
                    continue;
                }
                at += 1;
                let mut places = bytes[at..].windows(FRAME_MAGIC.len());
                let next = places.position(|bytes| bytes == FRAME_MAGIC);
                at = match next {
                    Some(next) => at + next,
                    None if is_rest => return Ok(last),
                    // The last bytes may be the beginning of one.
                    None => bytes.len() - (FRAME_MAGIC.len() - 1),
                };
            }
            offset += at as u64;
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

    /// Where the zeros at the end begin. The last frame can end with some of them.
    fn end_of_data(&self, len: u64) -> io::Result<u64> {
        let (mut end, mut bytes) = (len, Vec::new());
        while end > 0 {
            let start = end.saturating_sub(1 << 16);
            bytes.resize((end - start) as usize, 0);
            self.storage.read_exact_at(start, &mut bytes)?;
            if let Some(last) = bytes.iter().rposition(|b| *b != 0) {
                return Ok(start + last as u64 + 1);
            }
            end = start;
        }
        Ok(end)
    }

    /// Cuts off reserved space at `offset`, or a damaged frame, unless something after it shows that it was not the
    /// last one. In that case it had been synced, so cutting it would lose real history. `end` is where the zeros at the
    /// end of the file begin.
    fn drop_torn_frame(&mut self, offset: u64, end: u64, len: u64) -> Result<(), StorageError> {
        let corrupt = || StorageError::Corrupt(format!("the frame at byte {offset} is damaged"));
        if end.saturating_sub(offset) > MAX_FRAME || len - end.max(offset) > RESERVE + MAX_FRAME {
            return Err(corrupt());
        }
        let mut tail = vec![0; (len - offset) as usize];
        self.storage.read_exact_at(offset, &mut tail)?;
        let mut sums = None;
        for start in 1..tail.len() {
            if let Some(header) = self.chain.intact_frame(&tail, start, &mut sums)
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
        epoch: Epoch,
    ) -> Self {
        let mut chain = Chain::new(identity, Some(position));
        chain.epoch = epoch;
        Self {
            storage,
            chain,
            epoch,
            room: None,
        }
    }

    pub fn storage_mut(&mut self) -> &mut S {
        &mut self.storage
    }

    /// The length and epoch of the frame that starts at this byte. Doesn't check the frame.
    pub fn frame_at(&self, offset: u64) -> Result<(u64, Epoch), StorageError> {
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
    pub fn leader_frame(&self, epoch: Epoch) -> Vec<u8> {
        let at = self.chain.position.last_at.next();
        let record = Record::Leader;
        self.encode_frame(&[Entry { at, record }], epoch).0
    }

    /// Cuts off everything after the frame that starts at `last_frame`, or all frames.
    pub fn cut(&mut self, last_frame: Option<u64>) -> Result<(), StorageError> {
        let mut chain = Chain {
            position: self.chain.beginning(),
            epoch: Epoch::ZERO,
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
        if let Some(room) = &mut self.room {
            room.end = chain.position.offset;
        }
        self.epoch = chain.epoch.max(Epoch::FIRST);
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
            self.go_past(&frame, chunk);
        }
        Ok(())
    }

    /// Goes to the end of a new frame with these entries.
    fn go_past(&mut self, frame: &[u8], entries: &[Entry]) {
        let LogPosition {
            offset, next_lsn, ..
        } = self.chain.position;
        self.chain.position = LogPosition {
            offset: offset + frame.len() as u64,
            last_frame: offset,
            next_lsn: next_lsn.after(entries.len()),
            last_crc: u32_at(frame, CRC_AT),
            last_at: entries.last().expect("it is not empty").at,
        };
        self.chain.epoch = self.epoch;
    }

    /// Returns the bytes of the frames for these records, and where they belong. The log goes on after them, but the caller
    /// has to add them with [`Self::write_frames`], after they are on disk somewhere else.
    pub fn new_frames(&mut self, entries: &[Entry]) -> (u64, Vec<u8>) {
        let offset = self.chain.position.offset;
        let (mut frames, mut rest) = (Vec::new(), entries);
        while !rest.is_empty() {
            let (frame, count) = self.encode_frame(rest, self.epoch);
            let chunk;
            (chunk, rest) = rest.split_at(count);
            self.go_past(&frame, chunk);
            frames.extend(frame);
        }
        (offset, frames)
    }

    /// Adds what [`Self::new_frames`] has returned, without a sync.
    pub fn write_frames(&mut self, offset: u64, frames: &[u8]) -> io::Result<()> {
        self.add(offset, frames)
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.storage.sync()
    }

    /// From now on, makes the file longer than the log, with zeros at the end, by this many bytes at once. That can't be
    /// more than [`RESERVE`]. As long as the file doesn't grow, a sync has to write only the frame, and not the new length
    /// of the file too. That takes about half the time.
    ///
    /// Whoever reads the file meanwhile has to know where the log ends.
    pub fn reserve_ahead(&mut self, step: u64) {
        assert!(step <= RESERVE, "it would look like damage");
        let end = self.chain.position.offset;
        self.room = Some(Room { end, step });
    }

    /// Gives the reserved space back. It does no harm if that fails.
    pub fn release(&mut self) {
        if self.room.take().is_some() {
            let _ = self.storage.truncate(self.chain.position.offset);
        }
    }

    /// Makes room for a frame at `end`, and for some more. If the disk is too full for that, the file ends
    /// with the log from now on.
    fn make_room(&mut self, end: u64, frame: usize) -> io::Result<()> {
        let frame_end = end + frame as u64;
        let Some(room) = self.room.as_mut().filter(|room| room.end < frame_end) else {
            return Ok(());
        };
        let more = frame_end - room.end + room.step;
        match self.storage.reserve(more) {
            Ok(()) => room.end += more,
            Err(e) if !is_full(&e) => return Err(e),
            Err(_) => {
                self.room = None;
                self.storage.truncate(end)?;
            }
        }
        Ok(())
    }

    /// Writes a frame at `end`, which is the end of the log.
    fn write(&mut self, end: u64, frame: &[u8]) -> io::Result<()> {
        let written = self.add(end, frame);
        written.and_then(|()| self.storage.sync()).inspect_err(|_| {
            // If this fails too, there is nothing left to try. The first error says more.
            let _ = self.storage.truncate(end);
        })
    }

    /// The same without a sync.
    fn add(&mut self, end: u64, frame: &[u8]) -> io::Result<()> {
        self.make_room(end, frame.len())?;
        match self.room {
            Some(_) => self.storage.rewrite(end, frame),
            None => self.storage.append(frame),
        }
    }

    /// Puts as many entries as fit into one frame, and returns how many these are.
    fn encode_frame(&self, entries: &[Entry], epoch: Epoch) -> (Vec<u8>, usize) {
        let mut frame = vec![0; FRAME_HEADER_LEN];
        let mut count = 0;
        for entry in entries {
            let before = frame.len();
            entry.encode(&mut frame);
            let limit = if count == 0 {
                MAX_PAYLOAD - 1 // For `LARGE_END`.
            } else {
                USUAL_PAYLOAD
            };
            if frame.len() - FRAME_HEADER_LEN > limit {
                frame.truncate(before);
                break;
            }
            count += 1;
        }
        assert!(count > 0, "a record is larger than a frame");
        if frame.len() - FRAME_HEADER_LEN > USUAL_PAYLOAD {
            frame.push(LARGE_END);
        }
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

/// Whether something shorter may still fit.
fn is_full(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded | io::ErrorKind::FileTooLarge
    )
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

    /// The same as [`sample`], but with space after the last frame.
    fn sample_with_room(room: u64) -> (Vec<u8>, Vec<usize>) {
        let (bytes, ends) = sample();
        let mut disk = MemDisk::default();
        Log::create(&mut disk, &ID).unwrap();
        let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
        log.reserve_ahead(room);
        for hold in 1..=3 {
            log.append(&[entry(hold)]).unwrap();
        }
        let long = disk.bytes();
        assert_eq!(long[..bytes.len()], bytes);
        assert!(long.len() > bytes.len() && long[bytes.len()..].iter().all(|b| *b == 0));
        log.release();
        assert_eq!(disk.bytes(), bytes);
        (long, ends)
    }

    #[test]
    fn reserved_space_is_not_history_and_not_damage() {
        let (bytes, ends) = sample_with_room(200);
        let end = ends[3];
        let (seen, disk) = open(bytes.clone()).unwrap();
        assert_eq!((seen.len(), disk.bytes().len()), (3, end));
        // Any part of the last frame can be missing.
        for from in ends[2]..end {
            for to in [from + 1, end] {
                let mut torn = bytes.clone();
                torn[from..to].fill(0);
                let is_whole = torn == bytes;
                let (seen, disk) = open(torn).unwrap();
                let complete = 2 + usize::from(is_whole);
                assert_eq!((seen.len(), disk.bytes().len()), (complete, ends[complete]));
            }
        }
        // But not of one before.
        let mut damaged = bytes.clone();
        damaged[ends[1]..ends[2]].fill(0);
        assert!(open(damaged).is_err());
        // Nobody reserves that much.
        for (more, is_ok) in [(RESERVE as usize, true), (3 << 20, false)] {
            let mut long = bytes[..end].to_vec();
            long.resize(end + more, 0);
            assert_eq!(open(long).is_ok(), is_ok, "{more}");
        }
    }

    /// A record that is larger than a usual frame gets one of its own.
    #[test]
    fn large_records_are_alone_in_a_frame() {
        let mut disk = MemDisk::default();
        Log::create(&mut disk, &ID).unwrap();
        let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
        let writes = vec![insert_row(vec![7; 3 * USUAL_PAYLOAD])];
        let (at, record) = (Time::new(3), Record::Applied { writes });
        let large = Entry { at, record };
        let entries = [entry(1), entry(2), large, entry(4), entry(5)];
        log.append(&entries).unwrap();
        let (mut frames, mut at) = (Vec::new(), FILE_HEADER_LEN);
        let bytes = disk.bytes();
        while at < bytes.len() {
            let header = FrameHeader::parse(&bytes[at..]).unwrap();
            frames.push(header.count);
            at += FRAME_HEADER_LEN + header.payload_len;
        }
        assert_eq!((frames, at), (vec![2, 1, 2], bytes.len()));
        assert_eq!(open(bytes).unwrap().0, entries);
    }

    #[test]
    fn checksums_of_parts_are_right() {
        let bytes: Vec<u8> = (0..5_000_u32).map(|n| ((n * n) >> 3) as u8).collect();
        let sums = Sums::new(&bytes);
        let places = [0, 1, 7, 1_023, 1_024, 1_025, 2_048, 3_333, 4_999, 5_000];
        for start in places {
            for end in places.into_iter().filter(|end| *end >= start) {
                let sum = sums.of(start..end).finalize();
                assert_eq!(sum, crc32fast::hash(&bytes[start..end]), "{start}..{end}");
            }
        }
    }

    /// This many bytes of what looks like the headers of large frames.
    fn false_headers(len: usize) -> Vec<u8> {
        let mut header = [0; FRAME_HEADER_LEN];
        header[..4].copy_from_slice(&FRAME_MAGIC);
        header[4..8].copy_from_slice(&(MAX_PAYLOAD as u32 / 2).to_le_bytes());
        header[16..24].copy_from_slice(&1_000_u64.to_le_bytes());
        header[24..28].copy_from_slice(&1_u32.to_le_bytes());
        header[32..34].copy_from_slice(&ID.shard.0.to_le_bytes());
        header[36..].copy_from_slice(&[1; 4]);
        header.into_iter().cycle().take(len).collect()
    }

    /// A torn frame full of false headers must not take long.
    #[test]
    fn a_torn_frame_with_many_false_headers_opens_quickly() {
        let (bytes, ends) = sample();
        let end = ends[3];
        let mut torn = bytes[..end].to_vec();
        torn.push(0);
        torn.extend(false_headers(FRAME_HEADER_LEN + MAX_PAYLOAD - 1));
        let started = std::time::Instant::now();
        let (seen, disk) = open(torn).unwrap();
        assert_eq!((seen.len(), disk.bytes().len()), (3, end));
        let took = started.elapsed();
        assert!(took.as_secs() < 10, "{took:?}");
    }

    /// The same for a damaged log that is longer than what the search looks at in one go.
    #[test]
    fn the_last_frame_is_found_behind_many_false_headers() {
        let (bytes, ends) = sample();
        let (first, last) = (ends[2], ends[3]);
        for more in [0, 1, 2, 3, 4, 39, 40, 41, MAX_FRAME as usize] {
            let mut damaged = bytes[..first].to_vec();
            damaged.push(0);
            damaged.extend(false_headers(MAX_FRAME as usize));
            damaged.resize(first + 2 * MAX_FRAME as usize - more, 0);
            damaged.extend(&bytes[first..last]);
            let end = damaged.len() as u64;
            damaged.extend([7; 3]);
            let started = std::time::Instant::now();
            let damage = Log::find_damage(MemDisk::with_bytes(damaged), &ID).unwrap();
            let damage = damage.unwrap();
            assert_eq!(damage.offset, first as u64);
            assert_eq!(damage.last.map(|frame| frame.end), Some(end), "{more}");
            let took = started.elapsed();
            assert!(took.as_secs() < 10, "{took:?}");
        }
    }

    /// Older versions cut off what is no longer than [`USUAL_PAYLOAD`] without the zeros at its end.
    #[test]
    fn a_large_frame_does_not_look_torn_to_older_versions() {
        for len in [USUAL_PAYLOAD - 100, USUAL_PAYLOAD, 3 * USUAL_PAYLOAD] {
            for more in 0..100 {
                let mut disk = MemDisk::default();
                Log::create(&mut disk, &ID).unwrap();
                let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
                let writes = vec![insert_row(vec![0; len + more])];
                let (at, record) = (Time::new(3), Record::Applied { writes });
                let entries = [Entry { at, record }];
                log.append(&entries).unwrap();
                let bytes = disk.bytes();
                let data = log.end_of_data(bytes.len() as u64).unwrap() as usize;
                let header = FrameHeader::parse(&bytes[FILE_HEADER_LEN..]).unwrap();
                if header.payload_len > USUAL_PAYLOAD {
                    assert!(data - FILE_HEADER_LEN > FRAME_HEADER_LEN + USUAL_PAYLOAD);
                }
                assert_eq!(open(bytes).unwrap().0, entries);
            }
        }
    }

    #[test]
    fn a_frame_that_ends_with_zeros_is_whole() {
        for room in [0, 100] {
            let mut disk = MemDisk::default();
            Log::create(&mut disk, &ID).unwrap();
            let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
            if room > 0 {
                log.reserve_ahead(room);
            }
            let writes = vec![insert_row([0; 50])];
            let record = Record::Applied { writes };
            let at = Time::new(1);
            log.append(&[Entry { at, record }]).unwrap();
            let end = log.position().offset as usize;
            assert_eq!(disk.bytes()[end - 50..end], [0; 50]);
            let (seen, disk) = open(disk.bytes()).unwrap();
            assert_eq!((seen.len(), disk.bytes().len()), (1, end));
        }
    }

    /// A disk without space for anything more than the log.
    struct Full(MemDisk, io::ErrorKind);

    impl Storage for Full {
        fn len(&self) -> io::Result<u64> {
            self.0.len()
        }
        fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
            self.0.read_exact_at(offset, buf)
        }
        fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
            self.0.append(bytes)
        }
        fn rewrite(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
            self.0.rewrite(offset, bytes)
        }
        fn reserve(&mut self, _: u64) -> io::Result<()> {
            self.0.reserve(7)?;
            Err(self.1.into())
        }
        fn sync(&mut self) -> io::Result<()> {
            self.0.sync()
        }
        fn truncate(&mut self, len: u64) -> io::Result<()> {
            self.0.truncate(len)
        }
    }

    #[test]
    fn a_disk_can_be_too_full_for_more_than_the_log() {
        let (bytes, _) = sample();
        for (kind, is_ok) in [
            (io::ErrorKind::StorageFull, true),
            (io::ErrorKind::FileTooLarge, true),
            (io::ErrorKind::Other, false),
        ] {
            let mut disk = MemDisk::default();
            Log::create(&mut disk, &ID).unwrap();
            let full = Full(disk.clone(), kind);
            let mut log = Log::open(full, &ID, None, &mut ignore).unwrap();
            log.reserve_ahead(100);
            assert_eq!(log.append(&[entry(1)]).is_ok(), is_ok);
            if is_ok {
                log.append(&[entry(2)]).unwrap();
                log.append(&[entry(3)]).unwrap();
                assert_eq!(disk.bytes(), bytes);
            } else {
                assert_eq!(disk.bytes().len(), FILE_HEADER_LEN);
            }
        }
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
                epoch: Epoch::FIRST,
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
        assert!(open(with_last_header(8, &Epoch::FIRST.to_le_bytes())).is_ok());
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
        for epoch in [1, 1, 3].map(Epoch::new) {
            // Opened from different places, because the store has the first frames later.
            let start = positions.last().copied();
            let mut log = Log::open(disk.clone(), &ID, start, &mut ignore).unwrap();
            log.set_epoch(epoch).unwrap();
            log.append(&[entry(1 + positions.len() as u64)]).unwrap();
            positions.push(log.position());
        }
        for start in [None, Some(positions[1]), Some(positions[2])] {
            let mut log = Log::open(disk.clone(), &ID, start, &mut ignore).unwrap();
            assert!(log.set_epoch(Epoch::new(2)).is_err());
            // Without a new one, it goes on with the last.
            assert_eq!(log.epoch, Epoch::new(3));
        }

        // A frame of an older epoch behind the others. `Log` doesn't write one.
        let mut log = Log::open(disk.clone(), &ID, None, &mut ignore).unwrap();
        log.epoch = Epoch::new(2);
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
            fake[8..16].copy_from_slice(&Epoch::FIRST.to_le_bytes());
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
