//! One file for the last changes of all shards of a node, so that a transaction across them needs only one sync.
//!
//! The logs of the shards stay what counts. But a thread that has all shards of a transaction to itself (see
//! `src/together.rs`) writes what belongs into their logs to the journal first, as one bundle, and syncs that. Only then
//! does it add the same bytes to the logs, without a sync. After a crash, [`Journal::open`] writes them there again. A
//! bundle is there as a whole or not at all, and so is the transaction.
//!
//! When the file is full, all logs that it has something for are synced, and it begins again. Then its first bundle is
//! cleared, before anything else happens. The others don't have to be: the bundles are numbered, and those from before have
//! another generation.
//!
//! Writing the same bytes into a log again does no harm while the log does nothing but grow. So whoever closes a log, after
//! which it can be moved, replaced or cut, has to call [`Journal::release`].
//!
//! If somebody can't add a bundle to all of its logs, the journal is the only place that has it. So nobody may use the
//! journal any more then, because it would begin again at some point.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::io;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard};

use crate::storage::{StorageError, StoredFile};
use crate::types::ShardId;

/// `PONEJRNL`, the version, the number of the database, and how often the journal was opened.
const HEADER_LEN: usize = 36;
const MAGIC: [u8; 8] = *b"PONEJRNL";
const VERSION: u32 = 1;
/// The bundles begin at a block of their own.
const START: u64 = if cfg!(test) { 64 } else { 4096 };
/// After this many bytes it begins again. A bundle that is larger than that still fits.
const SIZE: u64 = if cfg!(test) { 4 << 10 } else { 4 << 20 };

const BUNDLE_MAGIC: [u8; 4] = *b"PGJB";
/// The magic, the checksum of everything after it, the length of the rest, the generation and the number.
const BUNDLE_HEADER_LEN: usize = 28;
/// Instead of a place in a log: everything before this is in the log, which can have changed since.
const RELEASED: u64 = u64::MAX;

/// Opens the log of a shard once more. A failure of the disk is told to each opened file once, so it can't be the one that
/// the shard has.
type OpenLog = Box<dyn Fn(ShardId) -> io::Result<StoredFile> + Send + Sync>;

/// Bytes that belong into the log of a shard.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Piece {
    pub shard: ShardId,
    pub offset: u64,
    pub bytes: Vec<u8>,
}

pub(crate) struct Journal {
    queue: Mutex<Queue>,
    /// Somebody has written bundles.
    written: Condvar,
    /// Whoever writes a bundle keeps this until its bytes are in the logs, too.
    in_use: RwLock<()>,
    /// The logs that may need a sync.
    logs: Mutex<BTreeMap<ShardId, StoredFile>>,
    open_log: OpenLog,
}

struct Queue {
    /// `None` while somebody writes.
    file: Option<StoredFile>,
    /// How long the file is.
    len: u64,
    /// Where the next bundle goes.
    end: u64,
    /// Never one that there was before, because the file still has old bundles. The first half counts how often the journal
    /// was opened.
    generation: u64,
    /// The number of the next bundle within its generation.
    number: u32,
    /// Bundles that nobody writes yet, and where they go.
    waiting: Vec<u8>,
    waiting_at: u64,
    /// How many bundles there were, and how many of them are on disk.
    count: u64,
    synced: u64,
    /// After this, nobody can know what is in the file.
    failure: Option<String>,
}

/// As long as this is there, the journal keeps what was written. After [`Self::done`] it can begin again. If this is dropped
/// without that, the journal fails, because nobody else has the bytes.
#[must_use = "the bytes have to be written to the logs"]
pub(crate) struct Kept<'a> {
    journal: &'a Journal,
    is_done: bool,
    _in_use: RwLockReadGuard<'a, ()>,
}

impl Kept<'_> {
    /// Must be called once all bytes are in the logs. They don't have to be synced there.
    pub fn done(mut self) {
        self.is_done = true;
    }
}

impl Drop for Kept<'_> {
    /// The journal can't begin again before this has returned.
    fn drop(&mut self) {
        if !self.is_done {
            let failure = &mut self.journal.queue().failure;
            failure.get_or_insert_with(|| "a log doesn't have what the journal has".into());
        }
    }
}

impl Journal {
    /// Opens the journal of a database, or makes it if the file is empty. Writes what is in it into the logs, which must
    /// not be open yet.
    pub fn open(
        mut file: StoredFile,
        database: u128,
        open_log: impl Fn(ShardId) -> io::Result<StoredFile> + Send + Sync + 'static,
    ) -> Result<Self, StorageError> {
        let mut len = file.len()?;
        let mut header = [0; HEADER_LEN];
        header[..8].copy_from_slice(&MAGIC);
        header[8..12].copy_from_slice(&VERSION.to_le_bytes());
        header[12..28].copy_from_slice(&database.to_le_bytes());
        let mut found = [0; HEADER_LEN];
        if len >= START {
            file.read_exact_at(0, &mut found)?;
        }
        let mut opened = u64::from_le_bytes(found[28..].try_into().unwrap());
        // A crash while it was made leaves zeros. Nothing was written to it then.
        if found != [0; HEADER_LEN] {
            if found[..28] != header[..28] {
                let what = match found[..8] == MAGIC && found[8..12] != header[8..12] {
                    true => "the journal is of a version that this program doesn't know",
                    false => "the journal belongs to another database",
                };
                return Err(StorageError::Corrupt(what.into()));
            }
            // A process that died can have left bundles without a sync. If the power failed while only some of the logs
            // have their part, nothing would bring the rest.
            file.sync()?;
            redo(read(&file, len)?, &open_log)?;
        }
        if len < SIZE {
            // Blocks that were written before take less time to sync than those that were only reserved.
            file.append(&vec![0; (SIZE - len) as usize])?;
            len = SIZE;
        }
        // The logs can be cut from now on, so what was in it must not come back.
        file.rewrite(START, &[0; BUNDLE_HEADER_LEN])?;
        file.sync()?;
        opened += 1;
        header[28..].copy_from_slice(&opened.to_le_bytes());
        file.rewrite(0, &header)?;
        file.sync()?;
        Ok(Self {
            queue: Mutex::new(Queue {
                file: Some(file),
                len,
                end: START,
                generation: opened << 32,
                number: 0,
                waiting: Vec::new(),
                waiting_at: START,
                count: 0,
                synced: 0,
                failure: None,
            }),
            written: Condvar::new(),
            in_use: RwLock::default(),
            logs: Mutex::default(),
            open_log: Box::new(open_log),
        })
    }

    /// Returns once all these bytes are on disk. Whoever gets the result has to write them to the logs, and then call
    /// [`Kept::done`].
    ///
    /// After an error nobody can know whether they are, so all of these shards must stop.
    pub fn write(&self, pieces: &[Piece]) -> Result<Kept<'_>, StorageError> {
        loop {
            let in_use = self.keep();
            {
                let mut logs = self.logs.lock().unwrap_or_else(PoisonError::into_inner);
                for piece in pieces {
                    if let Entry::Vacant(entry) = logs.entry(piece.shard) {
                        entry.insert((self.open_log)(piece.shard)?);
                    }
                }
            }
            if self.add(pieces)? {
                return Ok(Kept {
                    journal: self,
                    is_done: false,
                    _in_use: in_use,
                });
            }
            drop(in_use);
            self.begin_again()?;
        }
    }

    /// Must be called after the log of a shard was synced for the last time, and before anybody does something else with
    /// it than to add to its end.
    pub fn release(&self, shard: ShardId) -> Result<(), StorageError> {
        let mut logs = self.logs.lock().unwrap_or_else(PoisonError::into_inner);
        let was_there = logs.remove(&shard).is_some();
        drop(logs);
        // An earlier attempt can have failed after it had removed the log.
        self.queue().check()?;
        if was_there {
            let mark = Piece {
                shard,
                offset: RELEASED,
                bytes: Vec::new(),
            };
            loop {
                let in_use = self.keep();
                if self.add(std::slice::from_ref(&mark))? {
                    break;
                }
                drop(in_use);
                self.begin_again()?;
            }
        }
        Ok(())
    }

    /// Until this is dropped, the journal doesn't begin again.
    fn keep(&self) -> RwLockReadGuard<'_, ()> {
        self.in_use.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns `false` if there is no room.
    fn add(&self, pieces: &[Piece]) -> Result<bool, StorageError> {
        let mut queue = self.queue();
        let bundle = encode(pieces, queue.generation, queue.number);
        if queue.end > START && queue.end + bundle.len() as u64 > SIZE {
            return Ok(false);
        }
        if queue.waiting.is_empty() {
            queue.waiting_at = queue.end;
        }
        queue.end += bundle.len() as u64;
        queue.number += 1;
        queue.waiting.extend(bundle);
        queue.count += 1;
        let own = queue.count;
        // The first one writes, and the next one of those who came meanwhile writes for all of them.
        loop {
            queue.check()?;
            if queue.synced >= own {
                return Ok(true);
            }
            let Some(mut file) = queue.file.take() else {
                let woken = self.written.wait(queue);
                queue = woken.unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            let bytes = std::mem::take(&mut queue.waiting);
            let (at, count, len) = (queue.waiting_at, queue.count, queue.len);
            drop(queue);
            let end = at + bytes.len() as u64;
            let room = match end > len {
                true => file.reserve(end - len),
                false => Ok(()),
            };
            let result = room
                .and_then(|()| file.rewrite(at, &bytes))
                .and_then(|()| file.sync());
            queue = self.queue();
            queue.file = Some(file);
            match result {
                Ok(()) => {
                    queue.synced = count;
                    queue.len = len.max(end);
                }
                Err(e) => queue.failure = Some(e.to_string()),
            }
            self.written.notify_all();
        }
    }

    /// Syncs the logs, after which the journal doesn't need what it has any more.
    fn begin_again(&self) -> Result<(), StorageError> {
        // Now nobody has bytes that aren't in the logs yet.
        let _all = self.in_use.write().unwrap_or_else(PoisonError::into_inner);
        {
            let queue = self.queue();
            queue.check()?;
            if queue.end == START {
                return Ok(()); // Somebody else was faster.
            }
        }
        let mut logs = self.logs.lock().unwrap_or_else(PoisonError::into_inner);
        let synced = logs.values_mut().try_for_each(|log| log.sync());
        logs.clear();
        let mut queue = self.queue();
        // From now on, nobody marks the logs that the old bundles are about when they are released. And while the next bundle is
        // written, a crash can leave some of its blocks and an old bundle in front of them.
        let cleared = synced.and_then(|()| {
            let file = queue.file.as_mut().expect("nobody writes now");
            file.rewrite(START, &[0; BUNDLE_HEADER_LEN])?;
            file.sync()
        });
        if let Err(e) = cleared {
            queue.failure = Some(e.to_string());
            return Err(e.into());
        }
        queue.generation += 1;
        queue.number = 0;
        queue.end = START;
        Ok(())
    }
}

impl Queue {
    fn check(&self) -> Result<(), StorageError> {
        match &self.failure {
            Some(e) => Err(io::Error::other(format!("the journal has failed: {e}")).into()),
            None => Ok(()),
        }
    }
}

fn encode(pieces: &[Piece], generation: u64, number: u32) -> Vec<u8> {
    let mut bundle = vec![0; BUNDLE_HEADER_LEN];
    for piece in pieces {
        bundle.extend(piece.shard.0.to_le_bytes());
        bundle.extend(piece.offset.to_le_bytes());
        bundle.extend((piece.bytes.len() as u32).to_le_bytes());
        bundle.extend(&piece.bytes);
    }
    let len = bundle.len() - BUNDLE_HEADER_LEN;
    bundle[..4].copy_from_slice(&BUNDLE_MAGIC);
    bundle[8..16].copy_from_slice(&(len as u64).to_le_bytes());
    bundle[16..24].copy_from_slice(&generation.to_le_bytes());
    bundle[24..28].copy_from_slice(&number.to_le_bytes());
    let crc = crc32fast::hash(&bundle[8..]);
    bundle[4..8].copy_from_slice(&crc.to_le_bytes());
    bundle
}

/// Reads the bundles of the generation that the file begins with.
fn read(file: &StoredFile, len: u64) -> Result<Vec<Piece>, StorageError> {
    let mut pieces = Vec::new();
    let mut first = None;
    let mut bytes = vec![0; (len - START) as usize];
    file.read_exact_at(START, &mut bytes)?;
    let mut rest = &bytes[..];
    let mut number = 0;
    while let Some((header, after)) = rest.split_at_checked(BUNDLE_HEADER_LEN) {
        let u64_at = |at: usize| u64::from_le_bytes(header[at..at + 8].try_into().unwrap());
        let u32_at = |at: usize| u32::from_le_bytes(header[at..at + 4].try_into().unwrap());
        let body = usize::try_from(u64_at(8)).ok();
        let Some((body, after)) = body.and_then(|len| after.split_at_checked(len)) else {
            break;
        };
        let crc = crc32fast::hash(&rest[8..BUNDLE_HEADER_LEN + body.len()]);
        let generation = u64_at(16);
        if header[..4] != BUNDLE_MAGIC
            || u32_at(4) != crc
            || u32_at(24) != number
            || *first.get_or_insert(generation) != generation
        {
            break;
        }
        decode(body, &mut pieces).ok_or_else(|| {
            StorageError::Corrupt("the journal has a bundle without sense".into())
        })?;
        number += 1;
        rest = after;
    }
    Ok(pieces)
}

fn decode(mut body: &[u8], pieces: &mut Vec<Piece>) -> Option<()> {
    while !body.is_empty() {
        let (shard, rest) = body.split_first_chunk()?;
        let (offset, rest) = rest.split_first_chunk()?;
        let (len, rest) = rest.split_first_chunk()?;
        let (bytes, rest) = rest.split_at_checked(u32::from_le_bytes(*len) as usize)?;
        pieces.push(Piece {
            shard: ShardId(u16::from_le_bytes(*shard)),
            offset: u64::from_le_bytes(*offset),
            bytes: bytes.to_vec(),
        });
        body = rest;
    }
    Some(())
}

/// Writes everything into the logs that they may not have.
fn redo(
    pieces: Vec<Piece>,
    open_log: impl Fn(ShardId) -> io::Result<StoredFile>,
) -> Result<(), StorageError> {
    let mut by_shard = BTreeMap::<ShardId, Vec<Piece>>::new();
    for piece in pieces {
        let list = by_shard.entry(piece.shard).or_default();
        match piece.offset {
            RELEASED => list.clear(),
            _ => list.push(piece),
        }
    }
    for (shard, pieces) in by_shard
        .into_iter()
        .filter(|(_, pieces)| !pieces.is_empty())
    {
        let mut log = match open_log(shard) {
            // Whoever opens the shard says so, if it should be there.
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            other => other?,
        };
        let mut len = log.len()?;
        for Piece { offset, bytes, .. } in pieces {
            let end = offset + bytes.len() as u64;
            if offset > len {
                return Err(StorageError::Corrupt(format!(
                    "the journal has something for byte {offset} of the log of shard {}, which ends before that",
                    shard.0
                )));
            }
            if end > len {
                log.reserve(end - len)?;
                len = end;
            }
            log.rewrite(offset, &bytes)?;
        }
        log.sync()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::sim::MemDisk;
    use crate::storage::Storage;

    const DATABASE: u128 = 7;

    /// Logs with these lengths.
    fn logs(count: usize) -> Vec<MemDisk> {
        (0..count).map(|_| MemDisk::default()).collect()
    }

    fn open(file: &MemDisk, logs: &[MemDisk]) -> Result<Journal, StorageError> {
        let logs = logs.to_vec();
        let open_log = move |shard: ShardId| match logs.get(usize::from(shard.0)) {
            Some(log) => Ok(Box::new(log.clone()) as _),
            None => Err(io::ErrorKind::NotFound.into()),
        };
        Journal::open(Box::new(file.clone()), DATABASE, open_log)
    }

    fn piece(shard: u16, offset: u64, bytes: &[u8]) -> Piece {
        Piece {
            shard: ShardId(shard),
            offset,
            bytes: bytes.to_vec(),
        }
    }

    #[test]
    fn what_did_not_get_to_the_logs_is_written_there() {
        let (file, logs) = (MemDisk::default(), logs(2));
        let journal = open(&file, &logs).unwrap();
        journal
            .write(&[piece(0, 0, b"one"), piece(1, 0, b"two")])
            .unwrap()
            .done();
        let missing = [piece(0, 3, b"three"), piece(9, 5, b"has left")];
        assert!(journal.write(&missing).is_err());
        drop(journal);
        let journal = open(&file, &logs).unwrap();
        assert_eq!(logs[0].bytes(), b"one");
        assert_eq!(logs[1].bytes(), b"two");
        journal.write(&[piece(0, 3, b"four")]).unwrap().done();
        journal.write(&[piece(1, 1, b"x")]).unwrap().done();
        // From now on, others can do what they want with the log.
        journal.release(ShardId(0)).unwrap();
        logs[0].cut(1);
        let mut log = logs[0].clone();
        log.append(b"ther").unwrap();
        drop(journal);
        drop(open(&file, &logs).unwrap());
        assert_eq!(logs[0].bytes(), b"other");
        assert_eq!(logs[1].bytes(), b"txo");
        // Now the journal is empty.
        logs[1].cut(0);
        drop(open(&file, &logs).unwrap());
        assert_eq!(logs[1].bytes(), b"");
    }

    #[test]
    fn a_journal_that_does_not_fit_is_refused() {
        let (file, logs) = (MemDisk::default(), logs(1));
        let journal = open(&file, &logs).unwrap();
        journal.write(&[piece(0, 4, b"late")]).unwrap().done();
        drop(journal);
        let reason = |file: &MemDisk| match open(file, &logs) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("it was taken"),
        };
        assert!(reason(&file).contains("which ends before that"));
        for (at, expected) in [(8, "a version"), (0, "another"), (15, "another")] {
            let mut bytes = file.bytes();
            bytes[at] ^= 1;
            let changed = MemDisk::with_bytes(bytes);
            assert!(reason(&changed).contains(expected), "{at}");
        }
    }

    /// Bundles from before have the same places as the new ones, and even the same numbers.
    #[test]
    fn old_bundles_do_not_come_back() {
        let (file, logs) = (MemDisk::default(), logs(1));
        for round in 0..5 {
            let journal = open(&file, &logs).unwrap();
            for n in 0..3 {
                let text = format!("{round}{n}");
                journal
                    .write(&[piece(0, n * 2, text.as_bytes())])
                    .unwrap()
                    .done();
            }
            drop(journal);
            // The first one is gone, as if it had never been written.
            let mut bytes = file.bytes();
            bytes[START as usize + 4] ^= 1;
            file.clone().rewrite(0, &bytes).unwrap();
            let journal = open(&file, &logs).unwrap();
            assert_eq!(logs[0].bytes(), b"");
            journal.write(&[piece(0, 0, b"ab")]).unwrap().done();
            drop(journal);
            drop(open(&file, &logs).unwrap());
            assert_eq!(logs[0].bytes(), b"ab");
            logs[0].cut(0);
        }
    }

    /// A bundle for shard 0 with these bytes, which it has at this place.
    fn add(journal: &Journal, log: &MemDisk, bytes: &[u8]) {
        let at = log.bytes().len() as u64;
        let kept = journal.write(&[piece(0, at, bytes)]).unwrap();
        log.clone().append(bytes).unwrap();
        kept.done();
    }

    /// When the journal has begun again, it doesn't know any more which logs the old bundles are about.
    #[test]
    fn what_was_there_before_it_began_again_does_not_come_back() {
        let (file, logs) = (MemDisk::default(), logs(2));
        let journal = open(&file, &logs).unwrap();
        add(&journal, &logs[0], b"old");
        journal.begin_again().unwrap();
        journal.release(ShardId(0)).unwrap();
        // Now another node had the shard, and it comes back.
        logs[0].cut(0);
        logs[0].clone().append(b"another").unwrap();
        // The crash comes before anything else is in the journal.
        drop(journal);
        drop(open(&file, &logs).unwrap());
        assert_eq!(logs[0].bytes(), b"another");
    }

    /// A log can't be written, for example because the disk is full. Then the journal must not begin again.
    #[test]
    fn what_a_log_does_not_have_stays_in_the_journal() {
        let (file, logs) = (MemDisk::default(), logs(2));
        let journal = open(&file, &logs).unwrap();
        add(&journal, &logs[0], b"before");
        drop(journal.write(&[piece(0, 6, b"!"), piece(1, 0, b"lost")]));
        for _ in 0..SIZE {
            let result = journal.write(&[piece(0, 7, b"others go on")]);
            assert!(result.is_err());
        }
        assert!(journal.begin_again().is_err());
        // It doesn't help to try again.
        for _ in 0..2 {
            assert!(journal.release(ShardId(0)).is_err());
        }
        drop(journal);
        drop(open(&file, &logs).unwrap());
        assert_eq!(logs[0].bytes(), b"before!");
        assert_eq!(logs[1].bytes(), b"lost");
    }

    /// Several threads write at once, each to a log of its own and to one that they share, and stop at any time.
    #[test]
    fn many_can_write_at_once() {
        const THREADS: u64 = 4;
        let (file, logs) = (MemDisk::default(), logs(THREADS as usize + 1));
        for round in 0..20_u64 {
            let journal = Arc::new(open(&file, &logs).unwrap());
            let shared = Mutex::new(logs[0].bytes().len() as u64);
            let written = AtomicU64::new(0);
            std::thread::scope(|scope| {
                for thread in 1..=THREADS {
                    let (journal, shared, logs, written) = (&journal, &shared, &logs, &written);
                    scope.spawn(move || {
                        let mut own = logs[thread as usize].clone();
                        for n in 0..50 {
                            // One of them is larger than the whole file.
                            let len = match n == round && thread == 1 {
                                true => 2 * SIZE as usize,
                                false => (n * 7 % 60) as usize + 1,
                            };
                            let bytes = vec![(round * 31 + n) as u8; len];
                            let at = own.len().unwrap();
                            let mut end = shared.lock().unwrap();
                            let mut pieces = vec![piece(thread as u16, at, &bytes)];
                            // With this one, they take turns.
                            if n % 3 == 0 {
                                pieces.push(piece(0, *end, &bytes));
                                *end += len as u64;
                                let kept = journal.write(&pieces).unwrap();
                                logs[0].clone().append(&bytes).unwrap();
                                own.append(&bytes).unwrap();
                                kept.done();
                            } else {
                                drop(end);
                                let kept = journal.write(&pieces).unwrap();
                                own.append(&bytes).unwrap();
                                kept.done();
                            }
                            written.fetch_add(1, Ordering::Relaxed);
                        }
                    });
                }
            });
            assert_eq!(written.into_inner(), THREADS * 50);
            drop(journal);
            let expected: Vec<_> = logs.iter().map(MemDisk::bytes).collect();
            // Now the power fails, and whatever nobody has synced is gone.
            for (n, log) in logs.iter().enumerate() {
                log.lose_power_with(round * 10 + n as u64);
            }
            drop(open(&file, &logs).unwrap());
            for (log, expected) in logs.iter().zip(expected) {
                assert!(log.bytes() == expected, "round {round}");
            }
        }
    }
}
