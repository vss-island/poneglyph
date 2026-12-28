//! A shard's data on disk: sorted entries that can be looked up without reading the log.
//!
//! This is a log-structured merge tree. New entries go to a table in memory. When that is full, it
//! is frozen together with the position in the log that it reaches, and written to a file, called a
//! run. Runs never change. From time to time a few neighbouring ones are merged into a bigger one.
//!
//! The store has no log of its own. Its manifest is replaced as a whole, so after a crash the store
//! is exactly what it was at some frame of the shard's log, and the frames after that are replayed.
//! If the store is lost, all of it can be made again from the log.
//!
//! There are no threads. [`Store::work`] does a small part of the writing and merging, and the shard
//! calls it between requests.

mod manifest;
mod memtable;
mod run;
mod scan;

use std::sync::Arc;

use crate::log::LogIdentity;
use crate::storage::{Directory, StorageError};
use manifest::{Loaded, Manifest, RunEntry};
use memtable::Memtable;
use run::{Run, RunWriter};
use scan::Origin;

pub(crate) use manifest::Checkpoint;
pub(crate) use run::FilterKey;
pub(crate) use scan::{Direction, Keys, Scan};

/// How many runs of about the same size are merged into one.
const FANOUT: usize = 4;
/// With this many runs in one level, merging has fallen behind and new entries have to wait.
const MAX_RUNS_PER_LEVEL: usize = 3 * FANOUT;
/// Bytes that one step of work writes, roughly.
const STEP: usize = 256 << 10;
/// Bytes to write for every byte that comes in. Each entry is written once for every level that it
/// passes through, so this is enough for about as many levels.
const WORK_PER_BYTE: usize = 8;

pub(crate) struct Store {
    directory: Box<dyn Directory>,
    identity: LogIdentity,
    filter_key: FilterKey,
    /// The table in memory is full at this size.
    limit: usize,
    table: Memtable,
    /// A full table that is being written.
    frozen: Option<Frozen>,
    /// Oldest first. Levels never go up from one run to the next.
    runs: Vec<LeveledRun>,
    /// What the runs contain.
    checkpoint: Option<Checkpoint>,
    next_number: u64,
    flush: Option<Flush>,
    /// At most one for each level, lowest level first.
    merges: Vec<Merge>,
    /// Bytes that still have to be written for the entries that came in.
    owed: usize,
}

struct Frozen {
    table: Memtable,
    checkpoint: Checkpoint,
}

#[derive(Clone)]
struct LeveledRun {
    level: u8,
    run: Arc<Run>,
}

struct Flush {
    writer: RunWriter,
    last_key: Vec<u8>,
}

struct Merge {
    level: u8,
    inputs: Vec<u64>,
    scan: Scan<'static>,
    writer: RunWriter,
    /// Nothing older is left that a deleted key would have to hide.
    drop_deleted: bool,
}

impl Store {
    /// Opens the store in `directory`, or starts an empty one. The log has to be replayed from the
    /// checkpoint, or from its beginning if there is none.
    pub fn open(
        directory: Box<dyn Directory>,
        identity: LogIdentity,
        limit: usize,
        filter_key: FilterKey,
    ) -> Result<(Self, Option<Checkpoint>), StorageError> {
        let names = directory.list()?;
        let manifest = match Manifest::load(&*directory, &identity, &names)? {
            Loaded::Found(manifest) => Some(manifest),
            Loaded::Unusable => None,
        };
        // A killed process can leave a manifest whose new name was never synced. Sync before removing
        // what only the manifest before it needs, or a power loss could bring that one back.
        directory.sync()?;
        let entries = manifest.as_ref().map_or(&[][..], |m| &m.runs);
        // A crash can leave files that are not in the manifest yet, or not any more.
        for name in &names {
            let known = |r: &RunEntry| run::file_name(r.number) == *name;
            let old_manifest = name == manifest::NAME && manifest.is_none();
            let old_run = name.ends_with(".run") && !entries.iter().any(known);
            if old_manifest || old_run || name == manifest::TEMPORARY_NAME {
                directory.remove(name)?;
            }
        }
        let mut runs = Vec::new();
        for entry in entries {
            let run = Run::open(&*directory, identity, entry.number, entry.len)?;
            runs.push(LeveledRun {
                level: entry.level,
                run: Arc::new(run),
            });
        }
        let checkpoint = manifest.map(|m| m.checkpoint);
        let store = Self {
            directory,
            identity,
            filter_key,
            limit,
            table: Memtable::default(),
            frozen: None,
            next_number: 1 + runs.iter().map(|r| r.run.number).max().unwrap_or(0),
            runs,
            checkpoint: checkpoint.clone(),
            flush: None,
            merges: Vec::new(),
            owed: 0,
        };
        Ok((store, checkpoint))
    }

    /// Writes an entry. Returns whether it replaced one of those that came in last.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> bool {
        self.change(key, Some(value))
    }

    /// Removes an entry, whether or not it exists.
    pub fn delete(&mut self, key: &[u8]) {
        self.change(key, None);
    }

    fn change(&mut self, key: &[u8], value: Option<&[u8]>) -> bool {
        self.owed += WORK_PER_BYTE * (key.len() + value.map_or(0, <[u8]>::len));
        self.table.put(key, value)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        for table in self.tables() {
            if let Some(value) = table.get(key) {
                return Ok(value.map(<[u8]>::to_vec));
            }
        }
        let filter_key = (self.filter_key)(key);
        for LeveledRun { run, .. } in self.runs.iter().rev() {
            if filter_key.is_some_and(|k| !run.may_contain(k)) {
                continue;
            }
            let cursor = run::Cursor::at_or_after(Arc::clone(run), key)?;
            if cursor.is_valid() && cursor.entry().0 == key {
                return Ok(cursor.entry().1.map(<[u8]>::to_vec));
            }
        }
        Ok(None)
    }

    /// Newest first.
    fn tables(&self) -> impl Iterator<Item = &Memtable> {
        std::iter::once(&self.table).chain(self.frozen.as_ref().map(|f| &f.table))
    }

    /// All origins that can have entries with this filter key, newest first.
    fn origins(&self, filter_key: Option<&[u8]>) -> impl DoubleEndedIterator<Item = Origin<'_>> {
        let runs = self.runs.iter().rev().filter(move |r| {
            let run = &r.run;
            filter_key.is_none_or(|k| run.may_contain(k))
        });
        let runs = runs.map(|r| Origin::Run(Arc::clone(&r.run)));
        let frozen = self.frozen.as_ref().map(|f| &f.table);
        std::iter::once(&self.table)
            .chain(frozen)
            .map(Origin::Memory)
            .chain(runs)
    }

    /// Reads a range of keys. Deleted keys appear without a value.
    pub fn scan(&self, keys: Keys) -> Result<Scan<'_>, StorageError> {
        self.scan_in(keys, Direction::Ascending)
    }

    /// The same in either direction.
    pub fn scan_in(&self, keys: Keys, direction: Direction) -> Result<Scan<'_>, StorageError> {
        Scan::merged(self.origins(None).collect(), keys, direction)
    }

    /// Reads a range in which keys were only ever added at the end. Then later runs have later keys,
    /// and a scan that stops early doesn't have to look at all of them. All keys of the range must
    /// have this filter key.
    pub fn scan_appended(&self, keys: Keys, direction: Direction, filter_key: &[u8]) -> Scan<'_> {
        let mut origins: Vec<_> = self.origins(Some(filter_key)).collect();
        if direction == Direction::Ascending {
            origins.reverse();
        }
        Scan::chained(origins, keys, direction)
    }

    /// Whether the shard should [freeze](Self::freeze) the store soon.
    pub fn is_full(&self) -> bool {
        self.table.size() >= self.limit
    }

    /// Makes everything that came in so far ready to be written. It has to be exactly what the log
    /// has up to its position, and that part of the log has to be on disk.
    pub fn freeze(&mut self, checkpoint: Checkpoint) -> Result<(), StorageError> {
        while self.frozen.is_some() {
            self.step()?;
        }
        self.frozen = Some(Frozen {
            table: std::mem::take(&mut self.table),
            checkpoint,
        });
        Ok(())
    }

    /// Whether there is something to write or merge.
    pub fn has_work(&self) -> bool {
        self.frozen.is_some() || !self.merges.is_empty() || self.next_merge().is_some()
    }

    /// Does the work that goes with the entries that came in since the last call.
    pub fn keep_up(&mut self) -> Result<(), StorageError> {
        while self.has_work() && (self.owed >= STEP || self.is_behind()) {
            self.owed = self.owed.saturating_sub(STEP);
            self.step()?;
        }
        if !self.has_work() {
            self.owed = 0;
        }
        Ok(())
    }

    fn is_behind(&self) -> bool {
        let runs = &self.runs;
        runs.windows(MAX_RUNS_PER_LEVEL)
            .any(|w| w[0].level == w[MAX_RUNS_PER_LEVEL - 1].level)
    }

    /// Does one small piece of work, if there is any. What is quickly done goes first, because that
    /// is what keeps the number of runs small.
    pub fn step(&mut self) -> Result<(), StorageError> {
        if self.frozen.is_some() {
            return self.step_flush();
        }
        if let Some((level, inputs)) = self.next_merge() {
            self.start_merge(level, inputs)?;
        }
        if self.merges.is_empty() {
            return Ok(());
        }
        self.step_merge()
    }

    fn step_flush(&mut self) -> Result<(), StorageError> {
        let frozen = self.frozen.as_ref().expect("there is a frozen table");
        let mut flush = match self.flush.take() {
            Some(flush) => flush,
            None => {
                let number = self.next_number;
                self.next_number += 1;
                Flush {
                    writer: RunWriter::new(
                        &*self.directory,
                        self.identity,
                        number,
                        frozen.table.len(),
                        self.filter_key,
                    )?,
                    last_key: Vec::new(),
                }
            }
        };
        let start = std::ops::Bound::Excluded(&*flush.last_key);
        let mut written = 0;
        let mut last = None;
        for (key, slot) in frozen.table.range((start, std::ops::Bound::Unbounded)) {
            written += flush.writer.add(key.bytes(), frozen.table.value(*slot))?;
            last = Some(key.bytes());
            if written >= STEP {
                break;
            }
        }
        if let (Some(key), true) = (last, written >= STEP) {
            flush.last_key = key.to_vec();
            self.flush = Some(flush);
            return Ok(());
        }
        let checkpoint = frozen.checkpoint.clone();
        let new = self.finish_run(flush.writer)?;
        let new = new.map(|run| LeveledRun { level: 0, run });
        let runs = self.runs.iter().cloned().chain(new).collect();
        self.install(runs, checkpoint)?;
        self.frozen = None;
        Ok(())
    }

    /// Returns `None` if the run would be empty, and removes its file.
    fn finish_run(&self, writer: RunWriter) -> Result<Option<Arc<Run>>, StorageError> {
        if writer.is_empty() {
            self.directory.remove(&run::file_name(writer.number))?;
            return Ok(None);
        }
        Ok(Some(Arc::new(writer.finish()?)))
    }

    /// The oldest runs of the lowest level that has enough of them and no merge yet.
    fn next_merge(&self) -> Option<(u8, Vec<Arc<Run>>)> {
        let mut end = self.runs.len();
        while end > 0 {
            let level = self.runs[end - 1].level;
            let start = self.runs.partition_point(|r| r.level > level);
            if end - start >= FANOUT && self.merges.iter().all(|m| m.level != level) {
                let inputs = &self.runs[start..start + FANOUT];
                return Some((level, inputs.iter().map(|r| Arc::clone(&r.run)).collect()));
            }
            end = start;
        }
        None
    }

    fn start_merge(&mut self, level: u8, inputs: Vec<Arc<Run>>) -> Result<(), StorageError> {
        let filter_keys = inputs.iter().map(|r| r.filter_keys).sum::<u64>();
        let writer = RunWriter::new(
            &*self.directory,
            self.identity,
            self.next_number,
            filter_keys as usize,
            self.filter_key,
        )?;
        self.next_number += 1;
        let numbers: Vec<_> = inputs.iter().map(|r| r.number).collect();
        let origins = inputs.into_iter().rev().map(Origin::Run).collect();
        let everything = Keys {
            start: Vec::new(),
            end: vec![u8::MAX],
        };
        self.merges.push(Merge {
            level,
            drop_deleted: self.runs[0].run.number == numbers[0],
            inputs: numbers,
            scan: Scan::merged(origins, everything, Direction::Ascending)?,
            writer,
        });
        self.merges.sort_by_key(|m| m.level);
        Ok(())
    }

    fn step_merge(&mut self) -> Result<(), StorageError> {
        let merge = &mut self.merges[0];
        let mut done = 0;
        while done < STEP {
            if !merge.scan.next()? {
                return self.finish_merge();
            }
            let (key, value) = (merge.scan.key(), merge.scan.value());
            // Counts what was read, so that a merge that drops much is not slower.
            done += key.len() + value.map_or(0, <[u8]>::len);
            if value.is_some() || !merge.drop_deleted {
                merge.writer.add(key, value)?;
            }
        }
        Ok(())
    }

    fn finish_merge(&mut self) -> Result<(), StorageError> {
        let merge = self.merges.remove(0);
        let start = self
            .runs
            .iter()
            .position(|r| r.run.number == merge.inputs[0]);
        let start = start.expect("inputs stay until the merge ends");
        let mut runs = self.runs.clone();
        let output = self.finish_run(merge.writer)?.map(|run| {
            // If much was replaced, the result is no bigger than its inputs were and stays with them.
            let full = (self.limit as u64 / 4) << (2 * merge.level);
            let level = merge.level + u8::from(run.len > full);
            LeveledRun { level, run }
        });
        runs.splice(start..start + merge.inputs.len(), output);
        // Ends the scan, which has the old files open.
        drop(merge.scan);
        let checkpoint = self.checkpoint.clone().expect("there were runs");
        self.install(runs, checkpoint)?;
        for number in merge.inputs {
            self.directory.remove(&run::file_name(number))?;
        }
        Ok(())
    }

    /// Makes these the runs of the store, now and after a crash.
    fn install(
        &mut self,
        runs: Vec<LeveledRun>,
        checkpoint: Checkpoint,
    ) -> Result<(), StorageError> {
        let entries = runs.iter().map(|LeveledRun { level, run }| RunEntry {
            number: run.number,
            level: *level,
            len: run.len,
        });
        let manifest = Manifest {
            checkpoint,
            runs: entries.collect(),
        };
        manifest.save(&*self.directory, &self.identity)?;
        self.runs = runs;
        self.checkpoint = Some(manifest.checkpoint);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
